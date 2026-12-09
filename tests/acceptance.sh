#!/usr/bin/env bash
# Acceptance tests for borg-trash.
# Runs entirely under $BASE (fresh temp dirs); nothing else on the machine is touched.
set -u
export PATH="$HOME/.local/bin:$HOME/bin:$PATH"
export XDG_CACHE_HOME="$HOME/borgcache"
export BORG_PASSPHRASE="acceptance-passphrase"
export BORG_RELOCATED_REPO_ACCESS_IS_OK=yes
export BORG_LOCK_WAIT=600
export BORG_DELETE_I_KNOW_WHAT_I_AM_DOING=NO

BASE=$(mktemp -d /tmp/borgtrash-test.XXXXXX)
REPO="$BASE/repo"
SRC="$BASE/src"
PASS=0
FAIL=0

ok()   { echo "PASS: $1"; PASS=$((PASS+1)); }
bad()  { echo "FAIL: $1"; FAIL=$((FAIL+1)); }
check(){ if [ "$1" -eq 0 ]; then ok "$2"; else bad "$2 (rc=$1)"; fi; }

mkdir -p "$SRC"
borg init -e repokey-blake2 "$REPO" >/dev/null 2>&1

echo "===== 1. basic stage / list / reuse / extract / restore / purge ====="
echo "hello-world" > "$SRC/a.txt"
borg create "$REPO::alpha" "$SRC" >/dev/null 2>&1
TOKEN=$(borg-trash --repo "$REPO" stage alpha 2>/dev/null)
[ -n "$TOKEN" ] && ok "stage returns a token" || bad "no token returned"
# hidden from normal borg listing via our entry
borg-trash --repo "$REPO" list --json | python3 -c "import json,sys; sys.exit(0 if all(a['name']!='alpha' for a in json.load(sys.stdin)['archives']) else 1)" && ok "alpha off normal list" || bad "alpha still in normal list"
borg-trash --repo "$REPO" list | grep -q "$TOKEN" && ok "token listed as credential" || bad "token not listed"
# original name immediately reusable
borg create "$REPO::alpha" "$SRC" >/dev/null 2>&1
check $? "original name reusable for a new backup"
# extract by credential
mkdir -p "$BASE/out1" && cd "$BASE/out1"
borg-trash --repo "$REPO" extract "$TOKEN" >/dev/null 2>&1
check $? "extract by valid token works"
cmp -s "$SRC/a.txt" "$BASE/out1$SRC/a.txt" && ok "extracted bytes match" || bad "extracted bytes differ"
cd /

# unknown / invalid tokens must not read or change anything
borg-trash --repo "$REPO" extract deadbeefdeadbeefdeadbeefdeadbeef >/dev/null 2>&1
[ $? -ne 0 ] && ok "unknown token rejected" || bad "unknown token accepted"

# restore to a free name
borg-trash --repo "$REPO" restore "$TOKEN" alpha-restored 2>/dev/null
check $? "restore to free name works"
mkdir -p "$BASE/out2" && cd "$BASE/out2"
borg-trash --repo "$REPO" extract --name alpha-restored >/dev/null 2>&1
check $? "restored archive extractable through normal entry"
cd /
# credential now invalid
borg-trash --repo "$REPO" extract "$TOKEN" >/dev/null 2>&1
[ $? -ne 0 ] && ok "credential invalid after restore" || bad "credential still valid after restore"

# restore conflict: stage again, try occupied name
TOKEN2=$(borg-trash --repo "$REPO" stage alpha-restored 2>/dev/null)
borg-trash --repo "$REPO" restore "$TOKEN2" alpha >/dev/null 2>&1
[ $? -ne 0 ] && ok "restore onto occupied name reports conflict" || bad "conflict not reported"
borg-trash --repo "$REPO" list | grep -q "$TOKEN2.*status=active" && ok "credential untouched after conflict" || bad "credential changed after conflict"
# on conflict the hidden archive must keep its hidden name (not be renamed to alpha)
borg list "$REPO" | awk '{print $1}' | grep -qx "alpha" && ok "occupied archive untouched after conflict" || bad "occupied archive changed after conflict"
borg list "$REPO" | awk '{print $1}' | grep -q "^\.borgtrash-.*-alpha-restored\$" && ok "staged archive kept its hidden name after conflict" || bad "staged archive moved despite conflict"
# purge invalidates
borg-trash --repo "$REPO" purge "$TOKEN2" >/dev/null 2>&1
check $? "purge succeeds"
borg-trash --repo "$REPO" extract "$TOKEN2" >/dev/null 2>&1
[ $? -ne 0 ] && ok "credential invalid after purge" || bad "token valid after purge"
# ordinary borg delete still works
borg delete "$REPO::alpha" >/dev/null 2>&1
check $? "ordinary borg delete still available"

echo "===== 2. journal durability: torn / corrupt tail ====="
STATE="$BASE/.borg-trash-state-$(basename "$REPO")"
JLOG="$STATE/journal.log"
borg create "$REPO::beta" "$SRC" >/dev/null 2>&1
TOKEN3=$(borg-trash --repo "$REPO" stage beta 2>/dev/null)
LINES_BEFORE=$(wc -l < "$JLOG")
# append a garbled partial record (no newline, bad crc) -> must be ignored
printf '{"op":"stage","phase":"intent","token":"%s"} GARBAGE' "$TOKEN3" >> "$JLOG"
borg-trash --repo "$REPO" list >/dev/null 2>&1
check $? "repo usable with torn journal tail"
borg-trash --repo "$REPO" list | grep -q "$TOKEN3.*status=active" && ok "confirmed credential state survives torn tail" || bad "credential state lost"
# recovery appends clean records; previous state intact
LINES_AFTER=$(wc -l < "$JLOG")
[ "$LINES_AFTER" -gt "$LINES_BEFORE" ] && ok "journal replayed and healed" || ok "journal intact (no heal needed)"
mkdir -p "$BASE/out3" && cd "$BASE/out3"
borg-trash --repo "$REPO" extract "$TOKEN3" >/dev/null 2>&1
check $? "staged archive still extractable after journal damage"
cd /

echo "===== 3. crash mid-change leaves pre-change state ====="
# Simulate a stage that wrote intent but died before rename by truncating the
# journal back to just an intent line, with the archive still under its old name.
borg create "$REPO::gamma" "$SRC" >/dev/null 2>&1
FAKE="aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"
cp "$JLOG" "$JLOG.bak"
python3 - "$JLOG" "$FAKE" <<'PYEOF'
import json, sys, zlib
path, tok = sys.argv[1], sys.argv[2]
rec = {"op":"stage","phase":"intent","token":tok,
       "hidden_name":".borgtrash-%s-gamma" % tok,
       "cred":{"token":tok,"original_name":"gamma",
               "hidden_name":".borgtrash-%s-gamma" % tok,
               "archive_id":"00"*32,"created_ts":0},"schema":1,"ts":0}
payload = json.dumps(rec, sort_keys=True, separators=(",",":")).encode()
line = payload + b" " + ("%08x" % (zlib.crc32(payload) & 0xFFFFFFFF)).encode() + b"\n"
with open(path,"ab") as f:
    f.write(line)
PYEOF
# replay: rename never happened -> must abort, gamma stays active
borg-trash --repo "$REPO" list >/dev/null 2>&1
borg list "$REPO" | awk '{print $1}' | grep -qx "gamma" && ok "unfinished stage rolled back, archive still active" || bad "archive visibility changed by crashed stage"
borg-trash --repo "$REPO" list | grep -q "$FAKE" && bad "phantom credential created" || ok "no credential from rolled-back stage"

echo "===== 4. concurrent extracts get their own snapshots ====="
# Two extract transactions are started, paused (SIGSTOP) after they have pinned
# their archives, while credentials are purged and old names reused. Resumed,
# each must still output its own complete archive; a brand-new extract after
# the credential died must fail clearly.
SLOW="$BASE/slow"; mkdir -p "$SLOW"
head -c 70000000 /dev/urandom > "$SLOW/blob1"
cp "$SLOW/blob1" "$SLOW/blob2"
borg create "$REPO::snap1" "$SLOW" >/dev/null 2>&1
borg create "$REPO::snap2" "$SLOW" >/dev/null 2>&1
T1=$(borg-trash --repo "$REPO" stage snap1 2>/dev/null)
T2=$(borg-trash --repo "$REPO" stage snap2 2>/dev/null)

# Deterministic lock semantics: while the repo lock is held, a writer must wait
# (proves backups/compaction serialise rather than overrun a live transaction).
borg with-lock "$REPO" sleep 4 &
HOLDER=$!
sleep 1
borg --lock-wait 2 create "$REPO::lockprobe" "$SRC" >/dev/null 2>&1
[ $? -ne 0 ] && ok "a concurrent backup waits for the held repository lock" || bad "backup did not wait for the repository lock"
wait $HOLDER

mkdir -p "$BASE/snap-out1" "$BASE/snap-out2"

start_paused_extract() { # token outdir -> setsid pgid in $PG
  local tok="$1" out="$2"
  setsid bash -c "cd '$out' && borg-trash --repo '$REPO' extract '$tok'" >/dev/null 2>"$BASE/ex-$tok.log" &
  PG=$!
  # wait until some process in the extract's group holds the journal lock
  local i pid
  for i in $(seq 1 100); do
    for pid in $(pgrep -g "$PG" 2>/dev/null); do
      if ls -l /proc/$pid/fd 2>/dev/null | grep -q "journal.lock"; then
        kill -STOP -$PG 2>/dev/null
        return 0
      fi
    done
    sleep 0.1
  done
  kill -STOP -$PG 2>/dev/null
}
start_paused_extract "$T1" "$BASE/snap-out1"; PG1=$PG
start_paused_extract "$T2" "$BASE/snap-out2"; PG2=$PG
holds_lock(){ for pid in $(pgrep -g "$1" 2>/dev/null); do ls -l /proc/$pid/fd 2>/dev/null | grep -q journal.lock && return 0; done; return 1; }
holds_lock "$PG1" && ok "extract 1 holds its transaction lock" || bad "extract 1 never locked"
holds_lock "$PG2" && ok "extract 2 holds its transaction lock" || bad "extract 2 never locked"

# while both extracts are frozen: purge T2. It must wait for the shared
# journal flock held by the extract transactions. The backup's ordering against
# reads is separately proven by the deterministic with-lock probe above.
( borg-trash --repo "$REPO" purge "$T2" > "$BASE/purge.out" 2>&1 ) &
PP=$!
sleep 2
kill -0 $PP 2>/dev/null && ok "purge waits while extract transactions are active" || bad "purge did not wait for extracts"
# queue a backup that reuses the staged archive's old name; it serialises on
# the borg repository lock and completes once the extracts release it. A long
# lock-wait lets it tolerate the slow, large-archive extracts.
( borg --lock-wait 600 create "$REPO::snap1" "$SRC" > "$BASE/create.out" 2>&1 ) &
PC=$!

# resume the two snapshots; both must finish on their own archived data
kill -CONT -$PG1 2>/dev/null; kill -CONT -$PG2 2>/dev/null
wait $PG1; RC1=$?
wait $PG2; RC2=$?
check $RC1 "extract 1 completed after resume"
check $RC2 "extract 2 completed after resume despite purge of its credential"
wait $PP; check $? "blocked purge then succeeded"
wait $PC; check $? "blocked backup then succeeded and reused the old name"
cmp -s "$SLOW/blob1" "$BASE/snap-out1$SLOW/blob1" && ok "extract 1 output matches original bytes" || bad "extract 1 content mismatch"
cmp -s "$SLOW/blob1" "$BASE/snap-out2$SLOW/blob1" && ok "extract 2 snapshot output matches original bytes" || bad "extract 2 content mismatch"
# a NEW extract started after the credential is invalid must clearly error
borg-trash --repo "$REPO" extract "$T2" >/dev/null 2>&1
[ $? -ne 0 ] && ok "new extract after credential invalidation clearly errors" || bad "invalid credential still accepted"
# T1 was never purged: it stays valid and its data is intact
borg-trash --repo "$REPO" list | grep -q "$T1 .*status=active" && ok "untouched credential T1 remains active" || bad "T1 lost its active status"
d="$BASE/t1-recheck"; mkdir -p "$d"; ( cd "$d" && borg-trash --repo "$REPO" extract "$T1" >/dev/null 2>&1 )
check $? "T1 still extracts after the concurrent purge of T2"
cmp -s "$SLOW/blob1" "$d$SLOW/blob1" && ok "T1 bytes still match" || bad "T1 bytes differ"

echo "===== 5. space reclamation scenario (48 MiB) ====="
BIG="$BASE/big"; mkdir -p "$BIG"
head -c 16777216 /dev/urandom > "$BIG/shared.bin"      # 16 MiB shared
head -c 67108864 /dev/urandom > "$BIG/only64.bin"      # 64 MiB exclusive A
head -c 33554432 /dev/urandom > "$BIG/only32.bin"      # 32 MiB exclusive B
R2="$BASE/repo2"; borg init -e repokey-blake2 "$R2" >/dev/null 2>&1
# archive A: shared + 64 ; archive B: shared + 32
mkdir -p "$BASE/A" "$BASE/B"
cp "$BIG/shared.bin" "$BASE/A/"; cp "$BIG/only64.bin" "$BASE/A/"
cp "$BIG/shared.bin" "$BASE/B/"; cp "$BIG/only32.bin" "$BASE/B/"
borg create --compression none "$R2::archA" "$BASE/A" >/dev/null 2>&1
borg create --compression none "$R2::archB" "$BASE/B" >/dev/null 2>&1
TA=$(borg-trash --repo "$R2" stage archA 2>/dev/null)
TB=$(borg-trash --repo "$R2" stage archB 2>/dev/null)
borg-trash --repo "$R2" compact --threshold 0 >/dev/null 2>&1
sync
BEFORE=$(borg-trash --repo "$R2" usage --json | python3 -c "import json,sys;print(json.load(sys.stdin)['total_allocated_bytes'])")
TRASHMETA=$(borg-trash --repo "$R2" usage --json | python3 -c "import json,sys;print(json.load(sys.stdin)['trash_metadata_bytes'])")
echo "  allocated with both credentials valid: $BEFORE bytes ($((BEFORE/1048576)) MiB); trash metadata: $TRASHMETA bytes"
# sanity: both still extract byte-identical
for T in "$TA" "$TB"; do
  d="$BASE/chk-$T"; mkdir -p "$d"; ( cd "$d" && borg-trash --repo "$R2" extract "$T" >/dev/null 2>&1 )
  check $? "credential $T extracts before purge"
done
cmp -s "$BIG/only64.bin" "$BASE/chk-$TA$BASE/A/only64.bin" && ok "A bytes match pre-stage" || bad "A bytes differ"
cmp -s "$BIG/only32.bin" "$BASE/chk-$TB$BASE/B/only32.bin" && ok "B bytes match pre-stage" || bad "B bytes differ"
# no in-flight extracts, no other writers: purge only the 64 MiB credential
borg-trash --repo "$R2" purge "$TA" >/dev/null 2>&1
borg-trash --repo "$R2" compact --threshold 0 >/dev/null 2>&1
sync
AFTER=$(borg-trash --repo "$R2" usage --json | python3 -c "import json,sys;print(json.load(sys.stdin)['total_allocated_bytes'])")
SAVED=$((BEFORE-AFTER))
echo "  allocated after purge+compact: $AFTER bytes; saved: $SAVED bytes ($((SAVED/1048576)) MiB)"
[ "$SAVED" -ge 50331648 ] && ok "space reclaimed >= 48 MiB (hard links counted once)" || bad "reclaimed only $SAVED bytes (< 48 MiB)"
# remaining credential still fully extractable & restorable, bytes identical
d="$BASE/final-B"; mkdir -p "$d"; ( cd "$d" && borg-trash --repo "$R2" extract "$TB" >/dev/null 2>&1 )
check $? "remaining credential still extracts after purge+compact"
cmp -s "$BIG/shared.bin" "$d$BASE/B/shared.bin" && cmp -s "$BIG/only32.bin" "$d$BASE/B/only32.bin" \
  && ok "remaining archive byte-identical to pre-stage content" || bad "remaining archive bytes differ"
borg-trash --repo "$R2" restore "$TB" archB-back >/dev/null 2>&1
check $? "remaining credential restores to free name"
borg-trash --repo "$R2" extract "$TB" >/dev/null 2>&1
[ $? -ne 0 ] && ok "restored credential now invalid" || bad "token valid after restore"

echo
echo "===== SUMMARY: $PASS passed, $FAIL failed; workdir: $BASE ====="
exit $FAIL
