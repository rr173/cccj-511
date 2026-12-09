#!/usr/bin/env bash
# Crash-recovery tests for borg-trash.
# Kills processes at specific points and verifies pre-change state is preserved
# and that a later compaction crash never undoes already confirmed changes.
set -u
export PATH="$HOME/.local/bin:$HOME/bin:$PATH"
export XDG_CACHE_HOME="$HOME/borgcache"
export BORG_PASSPHRASE="crash-passphrase"
export BORG_RELOCATED_REPO_ACCESS_IS_OK=yes
export BORG_LOCK_WAIT=120

BASE=$(mktemp -d /tmp/borgtrash-crash.XXXXXX)
REPO="$BASE/repo"; SRC="$BASE/src"
PASS=0; FAIL=0
ok(){ echo "PASS: $1"; PASS=$((PASS+1)); }
bad(){ echo "FAIL: $1"; FAIL=$((FAIL+1)); }
check(){ [ "$1" -eq 0 ] && ok "$2" || bad "$2 (rc=$1)"; }

mkdir -p "$SRC"; head -c 100000 /dev/urandom > "$SRC/file.bin"
borg init -e repokey-blake2 "$REPO" >/dev/null 2>&1

echo "===== C1. crash during stage: replay covers both recovery branches ====="
borg create "$REPO::c1" "$SRC" >/dev/null 2>&1
JLOG="$BASE/.borg-trash-state-$(basename "$REPO")/journal.log"
C1ID=$(borg list --json "$REPO" | python3 -c "import json,sys;print([a['id'] for a in json.load(sys.stdin)['archives'] if a['name']=='c1'][0])")

inject_stage_intent(){ # token [archive-id] -> writes a valid stage intent record
  local aid="${2:-$C1ID}"
  mkdir -p "$(dirname "$JLOG")"
  python3 - "$JLOG" "$1" "$aid" <<'PYEOF'
import json, os, sys, zlib
path, tok, aid = sys.argv[1:4]
hidden = ".borgtrash-%s-c1" % tok
rec = {"op":"stage","phase":"intent","token":tok,"hidden_name":hidden,
       "cred":{"token":tok,"original_name":"c1","hidden_name":hidden,
               "archive_id":aid,"created_ts":0},"schema":1,"ts":0}
payload = json.dumps(rec, sort_keys=True, separators=(",",":")).encode()
with open(path,"ab") as f:
    f.write(payload + b" " + ("%08x" % (zlib.crc32(payload) & 0xFFFFFFFF)).encode() + b"\n")
    f.flush(); os.fsync(f.fileno())
PYEOF
}

journal_has(){ # python predicate over journal records: $1 = python expr with 'r'
  python3 - "$JLOG" "$1" <<'PYEOF'
import json, sys
path, expr = sys.argv[1:3]
found = False
for raw in open(path, "rb"):
    if not raw.endswith(b"\n"):
        continue
    try:
        payload, _ = raw.rstrip(b"\n").rsplit(b" ", 1)
        r = json.loads(payload)
    except Exception:
        continue
    if eval(expr, {"r": r}):
        found = True
        break
sys.exit(0 if found else 1)
PYEOF
}

# Branch A: intent durable but the rename never ran -> replay must roll back.
TA="aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"
inject_stage_intent "$TA"
borg-trash --repo "$REPO" list >/dev/null 2>&1
borg list "$REPO" | awk '{print $1}' | grep -qx "c1" \
  && ok "branch A: archive stays active when rename never happened" \
  || bad "branch A: visibility changed despite no rename"
borg-trash --repo "$REPO" extract "$TA" >/dev/null 2>&1
[ $? -ne 0 ] && ok "branch A: no credential created by rolled-back stage" || bad "branch A: phantom credential"

# Branch B: rename happened but the commit record was lost -> replay must finish.
TB="bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb"
HIDDEN_B=".borgtrash-$TB-c1"
borg rename "$REPO::c1" "$HIDDEN_B" >/dev/null 2>&1
# the intent must carry the post-rename id (the instance that actually exists)
NEWID=$(borg list --json "$REPO" | python3 -c "import json,sys;print([a['id'] for a in json.load(sys.stdin)['archives'] if a['name']=='$HIDDEN_B'][0])")
inject_stage_intent "$TB" "$NEWID"
borg-trash --repo "$REPO" list >/dev/null 2>&1
borg-trash --repo "$REPO" list | grep -q "$TB .*status=active" \
  && ok "branch B: completed rename is recovered into a valid credential" \
  || bad "branch B: committed-looking stage not recovered"
mkdir -p "$BASE/c1out"; ( cd "$BASE/c1out" && borg-trash --repo "$REPO" extract "$TB" >/dev/null 2>&1 )
check $? "branch B: recovered credential extracts full content"
cmp -s "$SRC/file.bin" "$BASE/c1out$SRC/file.bin" && ok "branch B: recovered content byte-identical" || bad "branch B: content differs"
journal_has "r.get('op')=='stage' and r.get('phase')=='aborted' and r.get('token')=='aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa'" \
  && ok "branch A rollback recorded as aborted in journal" || bad "branch A abort not journaled"
journal_has "r.get('op')=='stage' and r.get('phase')=='committed' and r.get('token')=='bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb'" \
  && ok "branch B recovery recorded as committed in journal" || bad "branch B commit not journaled"
# restore the branch-B archive so later sections can keep using a clean state
borg-trash --repo "$REPO" restore "$TB" c1 >/dev/null 2>&1

echo "===== C2. crash during purge: delete half-done keeps data or fully removes ====="
borg create "$REPO::c2" "$SRC" >/dev/null 2>&1
T2=$(borg-trash --repo "$REPO" stage c2 2>/dev/null)
HIDDEN2=$(borg-trash --repo "$REPO" list --json | python3 -c "import json,sys;print([c['hidden_name'] for c in json.load(sys.stdin)['credentials'] if c['token']=='$T2'][0])")

# Rollback branch: a purge intent whose delete never ran must be aborted.
python3 - "$JLOG" "$T2" "$HIDDEN2" <<'PYEOF'
import json, os, sys, zlib
path, tok, hidden = sys.argv[1:4]
rec = {"op":"purge","phase":"intent","token":tok,"hidden_name":hidden,"schema":1,"ts":0}
payload = json.dumps(rec, sort_keys=True, separators=(",",":")).encode()
with open(path,"ab") as f:
    f.write(payload + b" " + ("%08x" % (zlib.crc32(payload) & 0xFFFFFFFF)).encode() + b"\n")
    f.flush(); os.fsync(f.fileno())
PYEOF
borg-trash --repo "$REPO" list >/dev/null 2>&1
borg-trash --repo "$REPO" list | grep -q "$T2 .*status=active" \
  && ok "purge intent without a delete is rolled back to active" || bad "rollback branch failed"
mkdir -p "$BASE/c2out"; ( cd "$BASE/c2out" && borg-trash --repo "$REPO" extract "$T2" >/dev/null 2>&1 )
check $? "rolled-back credential still extracts full content"
cmp -s "$SRC/file.bin" "$BASE/c2out$SRC/file.bin" && ok "rolled-back content byte-identical" || bad "rolled-back content differs"

# Kill branch: hard-kill a real purge; replay reconciles to one consistent state.
( borg-trash --repo "$REPO" purge "$T2" > "$BASE/c2.out" 2>&1 ) &
PP=$!
for i in $(seq 1 100); do
  grep -q '"op": "purge".*"phase": "intent"' "$JLOG" 2>/dev/null && break
  sleep 0.05
done
pkill -9 -P "$PP" 2>/dev/null; kill -9 "$PP" 2>/dev/null; wait "$PP" 2>/dev/null
OUT=$(borg-trash --repo "$REPO" list 2>&1)
if echo "$OUT" | grep -q "$T2 .*status=purged"; then
  ok "killed purge reconciled to purged (delete had completed)"
elif echo "$OUT" | grep -q "$T2 .*status=active"; then
  ok "killed purge rolled back to active (data preserved)"
  mkdir -p "$BASE/c2out2"; ( cd "$BASE/c2out2" && borg-trash --repo "$REPO" extract "$T2" >/dev/null 2>&1 )
  check $? "killed-then-active credential still extracts"
else
  bad "killed purge left an indeterminate credential state"
fi

echo "===== C3. confirmed changes survive a killed compaction ====="
borg create "$REPO::c3a" "$SRC" >/dev/null 2>&1
borg create "$REPO::c3b" "$SRC" >/dev/null 2>&1
T3=$(borg-trash --repo "$REPO" stage c3a 2>/dev/null)
# this credential state is fully confirmed; now kill a compaction
( borg compact "$REPO" > "$BASE/c3.out" 2>&1 ) &
CP=$!
sleep 0.15
pkill -9 -P "$CP" 2>/dev/null; kill -9 "$CP" 2>/dev/null; wait "$CP" 2>/dev/null
# repository must reopen and the confirmed credential must still be valid
borg-trash --repo "$REPO" list >/dev/null 2>&1
check $? "repo reopens after killed compaction"
borg-trash --repo "$REPO" list | grep -q "$T3 .*status=active" \
  && ok "confirmed credential survived killed compaction" \
  || bad "confirmed credential lost during compaction crash"
mkdir -p "$BASE/c3out"; ( cd "$BASE/c3out" && borg-trash --repo "$REPO" extract "$T3" >/dev/null 2>&1 )
check $? "credential data extractable after compaction crash"
cmp -s "$SRC/file.bin" "$BASE/c3out$SRC/file.bin" && ok "post-crash extract byte-identical" || bad "post-crash content differs"
# the other normal archive must be untouched
borg list "$REPO" | awk '{print $1}' | grep -qx "c3b" && ok "active archive c3b untouched" || bad "c3b affected by compaction crash"

echo "===== C4. normal operations resume after all crashes ====="
borg create "$REPO::c4" "$SRC" >/dev/null 2>&1
check $? "new backup works after crashes"
T4=$(borg-trash --repo "$REPO" stage c4 2>/dev/null)
borg-trash --repo "$REPO" restore "$T4" c4-back >/dev/null 2>&1
check $? "credential restore works after crashes"
borg-trash --repo "$REPO" compact --threshold 0 >/dev/null 2>&1
check $? "compaction works after crashes"
borg check "$REPO" >/dev/null 2>&1
check $? "borg check passes on recovered repository"

echo
echo "===== CRASH SUMMARY: $PASS passed, $FAIL failed; workdir: $BASE ====="
exit $FAIL
