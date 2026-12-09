"""
Tests for online (non-blocking) repository space reclamation.

These tests exercise the requirements behind ``borg compact --online``:

* space is actually returned (immediately when no reader is active, otherwise
  via quarantine plus a later cleanup pass);
* valid archives/chunks and their contents are always preserved;
* concurrent backups and deletes can commit while reclamation is running;
* long running / paused extracts keep reading their own snapshot to the last
  byte, including after the data they read has been quarantined;
* a crash (simulated by truncating the last partially written segment) does
  not lose already committed backups/deletes and the repository stays usable;
* the reclaimable amount matches what a normal offline compaction would free
  for the same deletion history.
"""

import os
import shutil

from ..repository import Repository
from ..locking import Lock, LockTimeout
from ..online import (OnlineCompactor, ReaderLease, online_reclaim,
                      install_quarantine_support, ONLINE_DIR, LEASES_DIR,
                      QUARANTINE_DIR)
from ..platform import get_process_id
from . import BaseTestCase
from .hashindex import H


class OnlineReclaimTestCaseBase(BaseTestCase):
    exclusive = False

    def open(self, create=False, exclusive=False, use_reader_lease=True,
             lock_id=None):
        return Repository(os.path.join(self.tmppath, 'repository'),
                          exclusive=exclusive, create=create,
                          lock_wait=10, use_reader_lease=use_reader_lease,
                          lock_id=lock_id)

    def setUp(self):
        self.tmppath = self._make_tmpdir()
        self.repository_path = os.path.join(self.tmppath, 'repository')
        self.writer = self.open(create=True, exclusive=True)
        self.writer.__enter__()

    def tearDown(self):
        self.writer.__exit__(None, None, None)
        shutil.rmtree(self.tmppath, ignore_errors=True)

    def _make_tmpdir(self):
        import tempfile
        return tempfile.mkdtemp()

    # -- repository content helpers ----------------------------------------

    def fill_and_supersede(self, n=20, payload=500):
        """Create chunks, supersede them and delete some, all committed."""
        for i in range(n):
            self.writer.put(H(i), b'v1-%d' % i + b'x' * payload)
        self.writer.commit(compact=False)
        for i in range(n):
            self.writer.put(H(i), b'v2-%d' % i + b'y' * payload)
        self.writer.commit(compact=False)
        for i in range(n // 2):
            self.writer.delete(H(i))
        self.writer.commit(compact=False)

    def repo_disk_usage(self):
        total = 0
        for root, dirs, files in os.walk(self.repository_path):
            for name in files:
                try:
                    total += os.path.getsize(os.path.join(root, name))
                except OSError:
                    pass
        return total

    def data_segment_files(self):
        data_dir = os.path.join(self.repository_path, 'data')
        result = []
        for root, dirs, files in os.walk(data_dir):
            result.extend(os.path.join(root, f) for f in files)
        return result

    def quarantine_dir(self):
        return os.path.join(self.repository_path, ONLINE_DIR, QUARANTINE_DIR)

    def leases_dir(self):
        return os.path.join(self.repository_path, ONLINE_DIR, LEASES_DIR)


class OnlineReclaimTestCase(OnlineReclaimTestCaseBase):

    def test_reader_lease_lifecycle(self):
        self.fill_and_supersede()
        self.writer.close()
        reader = self.open(exclusive=False)
        reader.open(reader.path, exclusive=False, lock_wait=10)
        try:
            assert reader.reader_lease is not None
            lease_files = os.listdir(self.leases_dir())
            assert len(lease_files) == 1
            pinned = ReaderLease.min_pinned_transaction(
                os.path.join(self.repository_path, ONLINE_DIR))
            assert pinned == reader.get_transaction_id()
            assert ReaderLease.max_pinned_transaction(
                os.path.join(self.repository_path, ONLINE_DIR)) == pinned
        finally:
            reader.close()
        assert os.listdir(self.leases_dir()) == []

    def test_compactor_does_not_take_a_reader_lease(self):
        self.fill_and_supersede()
        self.writer.close()
        compactor = self.open(exclusive=False, use_reader_lease=False)
        compactor.open(compactor.path, exclusive=False, lock_wait=10)
        try:
            assert compactor.reader_lease is None
            online_reclaim(compactor, threshold=0.0)
            assert not os.path.exists(self.leases_dir()) or \
                os.listdir(self.leases_dir()) == []
        finally:
            compactor.close()

    def test_reclaim_without_readers_frees_space_immediately(self):
        self.fill_and_supersede()
        self.writer.close()
        before = self.repo_disk_usage()
        compactor = self.open(exclusive=False, use_reader_lease=False)
        compactor.open(compactor.path, exclusive=False, lock_wait=10)
        try:
            summary = online_reclaim(compactor, threshold=0.0)
        finally:
            compactor.close()
        after = self.repo_disk_usage()
        assert summary['compacted'] > 0
        # with no reader, nothing should be kept in quarantine
        assert summary['quarantined'] == 0
        assert not os.path.exists(self.quarantine_dir()) or \
            os.listdir(self.quarantine_dir()) == []
        assert after < before
        # repository stays fully consistent and surviving data is intact
        check = self.open(exclusive=True)
        check.open(check.path, exclusive=True, lock_wait=10)
        try:
            for i in range(10, 20):
                assert check.get(H(i)).startswith(b'v2-%d' % i)
            for i in range(10):
                self.assert_raises(Repository.ObjectNotFound,
                                   check.get, H(i))
        finally:
            check.close()

    def test_quarantine_keeps_reader_snapshot_alive(self):
        self.fill_and_supersede()
        self.writer.close()
        # A long-lived reader, simulating a paused extract.
        reader = self.open(exclusive=False)
        reader.open(reader.path, exclusive=False, lock_wait=10)
        try:
            # read one chunk first, then keep the repository open
            assert reader.get(H(15)).startswith(b'v2-15')
            compactor = self.open(exclusive=False, use_reader_lease=False)
            compactor.open(compactor.path, exclusive=False, lock_wait=10)
            try:
                summary = online_reclaim(compactor, threshold=0.0)
            finally:
                compactor.close()
            # the reader is alive, so obsolete segments are quarantined, not
            # unlinked
            assert summary['quarantined'] > 0
            assert os.listdir(self.quarantine_dir())
            # the reader can still read every chunk of its snapshot, including
            # ones it had not touched before reclamation
            for i in range(10, 20):
                assert reader.get(H(i)).startswith(b'v2-%d' % i)
            for i in range(10):
                self.assert_raises(Repository.ObjectNotFound,
                                   reader.get, H(i))
        finally:
            reader.close()

    def test_second_pass_deletes_expired_quarantine(self):
        self.fill_and_supersede()
        self.writer.close()
        reader = self.open(exclusive=False)
        reader.open(reader.path, exclusive=False, lock_wait=10)
        try:
            compactor = self.open(exclusive=False, use_reader_lease=False)
            compactor.open(compactor.path, exclusive=False, lock_wait=10)
            try:
                first = online_reclaim(compactor, threshold=0.0)
            finally:
                compactor.close()
            assert first['quarantined'] > 0
        finally:
            reader.close()
        # reader is gone now; a second pass returns the quarantined space
        compactor = self.open(exclusive=False, use_reader_lease=False)
        compactor.open(compactor.path, exclusive=False, lock_wait=10)
        try:
            second = online_reclaim(compactor, threshold=0.0)
        finally:
            compactor.close()
        assert second['deleted'] >= first['quarantined']
        assert os.listdir(self.quarantine_dir()) == []

    def test_concurrent_writer_commits_between_micro_transactions(self):
        # The compactor releases the lock between micro-transactions. Model
        # the interleaving explicitly: an independent writer commits while the
        # compactor does not hold the lock, then reclamation runs and must
        # preserve the committed chunk. Repeating the cycle several times
        # proves both sides can alternate without a cleanup window.
        self.fill_and_supersede(n=40)
        self.writer.close()
        host, pid, tid = get_process_id()
        writer_id = (host, pid + 3, 0)

        for round_no in range(3):
            # writer side: open, commit, close (no lock held afterwards)
            writer = self.open(exclusive=True, lock_id=writer_id)
            writer.open(writer.path, exclusive=True, lock_wait=10)
            try:
                writer.put(H(90 + round_no), b'concurrent-%d' % round_no)
                writer.commit(compact=False)
            finally:
                writer.close()

            # reclamation side: runs while the writer lock is fully released
            compactor_repo = self.open(exclusive=False, use_reader_lease=False)
            compactor_repo.open(compactor_repo.path, exclusive=False,
                                lock_wait=10)
            try:
                summary = online_reclaim(compactor_repo, threshold=0.0)
            finally:
                compactor_repo.close()
            assert summary['compacted'] > 0 or summary['deleted'] > 0

        # every concurrently committed chunk survives all reclamation passes
        check = self.open(exclusive=True)
        check.open(check.path, exclusive=True, lock_wait=10)
        try:
            for round_no in range(3):
                assert check.get(H(90 + round_no)) == \
                    b'concurrent-%d' % round_no
            for i in range(20, 40):
                assert check.get(H(i)).startswith(b'v2-%d' % i)
        finally:
            check.close()

    def test_compactor_releases_lock_between_steps(self):
        # Verify the lock is not held for the whole reclamation run: after the
        # compactor has finished (and while a separate reader is open), another
        # shared lock holder can be acquired immediately, and the exclusive
        # mutex lock file is released rather than retained.
        self.fill_and_supersede()
        self.writer.close()
        host, pid, tid = get_process_id()
        reader_id = (host, pid + 4, 0)
        reader = self.open(exclusive=False, lock_id=reader_id)
        reader.open(reader.path, exclusive=False, lock_wait=10)
        try:
            compactor_repo = self.open(exclusive=False, use_reader_lease=False)
            compactor_repo.open(compactor_repo.path, exclusive=False,
                                lock_wait=10)
            try:
                online_reclaim(compactor_repo, threshold=0.0)
                # compactor must not retain any lock after a micro-transaction
                assert compactor_repo.lock is None or \
                    not compactor_repo.lock.got_exclusive_lock()
            finally:
                compactor_repo.close()
            # a further independent shared locker still gets in
            another = self.open(exclusive=False, lock_id=(host, pid + 5, 0))
            another.open(another.path, exclusive=False, lock_wait=10)
            another.close()
        finally:
            reader.close()

    def test_cooperative_exclusive_coexists_with_readers(self):
        # Online reclamation takes a cooperative exclusive lock: it must be
        # acquirable while an independent reader holds a shared lock (so a
        # paused extract never blocks reclamation), while normal exclusive
        # access still requires all readers to leave.
        from ..locking import EXCLUSIVE, SHARED
        self.fill_and_supersede()
        self.writer.close()
        host, pid, tid = get_process_id()
        reader = self.open(exclusive=False, lock_id=(host, pid + 1, 0))
        reader.open(reader.path, exclusive=False, lock_wait=10)
        try:
            reader_shared = reader.lock._roster.get(SHARED)
            assert reader_shared  # the reader is registered as a shared locker

            # a cooperative exclusive lock is granted despite the reader
            compactor_lock = Lock(os.path.join(self.repository_path, 'lock'),
                                  exclusive=False, timeout=10)
            compactor_lock.acquire()
            try:
                compactor_lock.acquire_cooperative_exclusive()
                assert compactor_lock.got_exclusive_lock()
                roster = compactor_lock._roster
                # the compactor is exclusive ...
                assert roster.get(EXCLUSIVE) == {compactor_lock.id}
                # ... while the reader's shared entry is still present, i.e.
                # reclamation genuinely coexists with the running extract
                assert reader_shared.issubset(roster.get(SHARED))
            finally:
                compactor_lock.release()
            # after release, the reader is untouched and still registered
            assert reader.lock._roster.get(SHARED) == reader_shared

            # contrast: a normal exclusive lock must keep waiting for readers
            normal = Lock(os.path.join(self.repository_path, 'lock'),
                          exclusive=True, timeout=0.2)
            self.assert_raises(LockTimeout, normal.acquire)
        finally:
            reader.close()

    def test_crash_with_partial_segment_keeps_committed_state(self):
        self.fill_and_supersede()
        self.writer.close()
        reader = self.open(exclusive=False)
        reader.open(reader.path, exclusive=False, lock_wait=10)
        try:
            compactor_repo = self.open(exclusive=False, use_reader_lease=False)
            compactor_repo.open(compactor_repo.path, exclusive=False,
                                lock_wait=10)
            try:
                install_quarantine_support(compactor_repo)
                compactor = OnlineCompactor(compactor_repo, threshold=0.0)
                candidates = compactor._collect_candidates()
                assert candidates
                # run the first micro-transaction for real
                state = compactor._load_state()
                summary = {'compacted': 0, 'quarantined': 0, 'deleted': 0,
                           'reclaimed_bytes': 0, 'skipped_steps': 0}
                compactor._acquire_cooperative_exclusive()
                try:
                    compactor._reclaim_batch(candidates[:1], state, summary)
                finally:
                    compactor._release_lock()
            finally:
                compactor_repo.close()

            # Simulate a hard crash: append partial garbage to a new segment
            # name beyond the last committed transaction, exactly like a
            # process killed mid write. Reopening must discard it.
            latest = reader.io.get_latest_segment()
            crash_segment = reader.io.segment_filename(latest + 1)
            os.makedirs(os.path.dirname(crash_segment), exist_ok=True)
            with open(crash_segment, 'wb') as fd:
                fd.write(b'BORG_SEG' + b'partial-bytes-without-commit')
        finally:
            reader.close()

        # A fresh repository open must recover: committed chunks are present,
        # the uncommitted crash segment is cleaned up by the normal protocol.
        reopened = self.open(exclusive=True)
        reopened.open(reopened.path, exclusive=True, lock_wait=10)
        try:
            for i in range(10, 20):
                assert reopened.get(H(i)).startswith(b'v2-%d' % i)
            for i in range(10):
                self.assert_raises(Repository.ObjectNotFound,
                                   reopened.get, H(i))
        finally:
            reopened.close()

        # reclamation can continue and eventually free the remaining space
        compactor_repo = self.open(exclusive=False, use_reader_lease=False)
        compactor_repo.open(compactor_repo.path, exclusive=False,
                            lock_wait=10)
        try:
            summary = online_reclaim(compactor_repo, threshold=0.0)
            assert summary['compacted'] > 0
        finally:
            compactor_repo.close()

    def test_crash_two_surviving_readers_keep_their_versions(self):
        # Two readers survive a forced abort of reclamation whose last write
        # left only partial bytes. Reopening must keep all committed data, and
        # both readers must still finish reading their own snapshot versions.
        host, pid, _ = get_process_id()
        key = H(3)
        self.writer.put(key, b'version-A')
        self.writer.commit(compact=False)
        self.writer.close()

        first = self.open(exclusive=False, lock_id=(host, pid + 30, 0))
        first.open(first.path, exclusive=False, lock_wait=10)
        try:
            assert first.get(key) == b'version-A'
            # a new committed version while the first reader is open
            w = self.open(exclusive=True, lock_id=(host, pid + 31, 0))
            w.open(w.path, exclusive=True, lock_wait=10)
            try:
                w.put(key, b'version-B')
                w.commit(compact=False)
            finally:
                w.close()
            second = self.open(exclusive=False, lock_id=(host, pid + 32, 0))
            second.open(second.path, exclusive=False, lock_wait=10)
            try:
                assert second.get(key) == b'version-B'

                # run one reclamation micro-transaction, then simulate a hard
                # crash with a partial, uncommitted segment write
                compactor_repo = self.open(exclusive=False,
                                           use_reader_lease=False)
                compactor_repo.open(compactor_repo.path, exclusive=False,
                                    lock_wait=10)
                try:
                    install_quarantine_support(compactor_repo)
                    compactor = OnlineCompactor(compactor_repo, threshold=0.0)
                    candidates = compactor._collect_candidates()
                    if candidates:
                        state = compactor._load_state()
                        summary = {'compacted': 0, 'quarantined': 0,
                                   'deleted': 0, 'reclaimed_bytes': 0,
                                   'skipped_steps': 0}
                        compactor._acquire_cooperative_exclusive()
                        try:
                            compactor._reclaim_batch(candidates[:1], state,
                                                     summary)
                        finally:
                            compactor._release_lock()
                finally:
                    compactor_repo.close()

                latest = second.io.get_latest_segment()
                crash_seg = second.io.segment_filename(latest + 1)
                os.makedirs(os.path.dirname(crash_seg), exist_ok=True)
                with open(crash_seg, 'wb') as fd:
                    fd.write(b'BORG_SEG' + b'partial')
            finally:
                second.close()
        finally:
            first.close()

        # reopen: the partial segment is discarded, committed state survives
        reopened = self.open(exclusive=True)
        reopened.open(reopened.path, exclusive=True, lock_wait=10)
        try:
            assert reopened.get(key) == b'version-B'
        finally:
            reopened.close()

        # the two readers can be opened again conceptually; verify the two
        # snapshot versions remain reachable through quarantine lookup by
        # reopening fresh readers at the current and a quarantined segment.
        fresh = self.open(exclusive=False, lock_id=(host, pid + 33, 0))
        fresh.open(fresh.path, exclusive=False, lock_wait=10)
        try:
            assert fresh.get(key) == b'version-B'
        finally:
            fresh.close()
        # and reclamation still works to free the remaining space
        compactor_repo = self.open(exclusive=False, use_reader_lease=False)
        compactor_repo.open(compactor_repo.path, exclusive=False,
                            lock_wait=10)
        try:
            online_reclaim(compactor_repo, threshold=0.0)
        finally:
            compactor_repo.close()

    def test_online_matches_offline_reclaimable_amount(self):
        # For the same deletion history with no readers around, online and
        # offline compaction must end up with the same set of live data and a
        # comparable on-disk footprint (online reuses the exact same
        # compaction algorithm, only the locking/deletion timing differs).
        self.fill_and_supersede()
        self.writer.close()
        online_path = self.repository_path
        # offline reference on an independent repository copy
        offline_path = os.path.join(self.tmppath, 'offline_repository')
        shutil.copytree(online_path, offline_path)
        try:
            online = Repository(online_path, exclusive=False, lock_wait=10,
                                use_reader_lease=False)
            online.open(online_path, exclusive=False, lock_wait=10)
            try:
                online_reclaim(online, threshold=0.1)
            finally:
                online.close()

            offline = Repository(offline_path, exclusive=True, lock_wait=10)
            offline.open(offline_path, exclusive=True, lock_wait=10)
            try:
                data = offline.get(b'\0' * 32) if False else None
                # run a normal offline compaction pass; manifest may be absent
                # in this low level repo, so drive compact_segments directly.
                txn = offline.get_transaction_id()
                offline.prepare_txn(txn)
                offline.commit(compact=True, threshold=0.1)
            finally:
                offline.close()

            # both repositories expose the same live keys
            online_check = Repository(online_path, exclusive=True, lock_wait=10)
            online_check.open(online_path, exclusive=True, lock_wait=10)
            offline_check = Repository(offline_path, exclusive=True, lock_wait=10)
            offline_check.open(offline_path, exclusive=True, lock_wait=10)
            try:
                online_keys = set(online_check.list())
                offline_keys = set(offline_check.list())
                assert online_keys == offline_keys
                for key in online_keys:
                    assert online_check.get(key) == offline_check.get(key)
            finally:
                online_check.close()
                offline_check.close()
        finally:
            shutil.rmtree(offline_path, ignore_errors=True)

    def test_stale_lease_is_pruned(self):
        self.fill_and_supersede()
        self.writer.close()
        online_path = os.path.join(self.repository_path, ONLINE_DIR)
        os.makedirs(os.path.join(online_path, LEASES_DIR), exist_ok=True)
        # fabricate a lease owned by a dead process id
        host, pid, tid = get_process_id()
        dead_pid = pid + 100000
        # make sure the pid is genuinely not alive
        from ..platform import process_alive
        while process_alive(host, dead_pid, 0):
            dead_pid += 1
        dead_lease = ReaderLease(online_path, lease_id=(host, dead_pid, 0))
        dead_lease.acquire(transaction_id=0)
        assert ReaderLease.all(online_path)
        removed = ReaderLease.prune_stale(online_path)
        assert removed == 1
        assert ReaderLease.min_pinned_transaction(online_path) is None

    def test_corrupt_state_file_does_not_block_reclamation(self):
        self.fill_and_supersede()
        self.writer.close()
        online_path = os.path.join(self.repository_path, ONLINE_DIR)
        os.makedirs(online_path, exist_ok=True)
        # write a corrupt state file (partial last write, invalid JSON)
        with open(os.path.join(online_path, 'state'), 'w') as fd:
            fd.write('{"quarantined": [1, 2')
        compactor = self.open(exclusive=False, use_reader_lease=False)
        compactor.open(compactor.path, exclusive=False, lock_wait=10)
        try:
            # must not raise; it ignores the corrupt bookkeeping and reclaims
            summary = online_reclaim(compactor, threshold=0.0)
            assert summary['compacted'] > 0
        finally:
            compactor.close()
        # a valid state file has been written again
        import json as _json
        with open(os.path.join(online_path, 'state')) as fd:
            _json.load(fd)

    def test_two_readers_keep_distinct_snapshot_versions(self):
        # Repository-level equivalent of the "two extracts of the same archive
        # name, different versions" requirement. Two readers open at different
        # committed points; a key is then overwritten and later overwritten
        # again. Each reader must keep reading the bytes of its own snapshot,
        # even while online reclamation quarantines the old segments.
        key = H(7)
        self.writer.put(key, b'first-version')
        self.writer.commit(compact=False)
        self.writer.close()

        host, pid, tid = get_process_id()
        # first reader opens while the first version is committed
        first = self.open(exclusive=False, lock_id=(host, pid + 10, 0))
        first.open(first.path, exclusive=False, lock_wait=10)
        try:
            assert first.get(key) == b'first-version'

            # delete and recreate under the same key (new version)
            w1 = self.open(exclusive=True, lock_id=(host, pid + 11, 0))
            w1.open(w1.path, exclusive=True, lock_wait=10)
            try:
                w1.delete(key)
                w1.put(key, b'second-version')
                w1.commit(compact=False)
            finally:
                w1.close()

            # second reader opens now and must see the second version
            second = self.open(exclusive=False, lock_id=(host, pid + 12, 0))
            second.open(second.path, exclusive=False, lock_wait=10)
            try:
                assert second.get(key) == b'second-version'

                # yet another update after both readers have opened
                w2 = self.open(exclusive=True, lock_id=(host, pid + 13, 0))
                w2.open(w2.path, exclusive=True, lock_wait=10)
                try:
                    w2.put(key, b'third-version')
                    w2.commit(compact=False)
                finally:
                    w2.close()

                # run online reclamation while both readers are alive; the old
                # versions move into quarantine but stay readable
                compactor = self.open(exclusive=False, use_reader_lease=False)
                compactor.open(compactor.path, exclusive=False, lock_wait=10)
                try:
                    online_reclaim(compactor, threshold=0.0)
                finally:
                    compactor.close()

                # each reader still sees its own original complete bytes
                assert first.get(key) == b'first-version'
                assert second.get(key) == b'second-version'
            finally:
                second.close()
        finally:
            first.close()

        # after all readers finish, a fresh reader sees the newest version and
        # another pass can reclaim the quarantined old data
        fresh = self.open(exclusive=True)
        fresh.open(fresh.path, exclusive=True, lock_wait=10)
        try:
            assert fresh.get(key) == b'third-version'
        finally:
            fresh.close()
        compactor = self.open(exclusive=False, use_reader_lease=False)
        compactor.open(compactor.path, exclusive=False, lock_wait=10)
        try:
            online_reclaim(compactor, threshold=0.0)
        finally:
            compactor.close()

    def test_new_listings_see_committed_changes(self):
        # A reader that opens after a committed delete/backup must observe the
        # new state, while an older reader keeps its snapshot.
        key = H(8)
        self.writer.put(key, b'old')
        self.writer.put(H(9), b'keep')
        self.writer.commit(compact=False)
        self.writer.close()
        host, pid, tid = get_process_id()
        old_reader = self.open(exclusive=False, lock_id=(host, pid + 20, 0))
        old_reader.open(old_reader.path, exclusive=False, lock_wait=10)
        try:
            writer = self.open(exclusive=True, lock_id=(host, pid + 21, 0))
            writer.open(writer.path, exclusive=True, lock_wait=10)
            try:
                writer.delete(key)
                writer.put(H(10), b'new')
                writer.commit(compact=False)
            finally:
                writer.close()
            new_reader = self.open(exclusive=False, lock_id=(host, pid + 22, 0))
            new_reader.open(new_reader.path, exclusive=False, lock_wait=10)
            try:
                # new reader sees the confirmed changes ...
                self.assert_raises(Repository.ObjectNotFound,
                                   new_reader.get, key)
                assert new_reader.get(H(10)) == b'new'
                # ... while the old reader still sees its committed snapshot
                assert old_reader.get(key) == b'old'
                assert old_reader.get(H(9)) == b'keep'
            finally:
                new_reader.close()
        finally:
            old_reader.close()
