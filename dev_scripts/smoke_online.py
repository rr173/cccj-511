"""Ad-hoc smoke test for online reclamation (kept outside the repo package)."""
import os
import shutil
import sys
import tempfile

sys.path.insert(0, '/workspace/src')
from borg.repository import Repository
from borg.online import online_reclaim, ReaderLease, ONLINE_DIR
from borg.locking import Lock
from borg.logger import setup_logging
setup_logging()


def repo_size(path):
    total = 0
    for root, dirs, files in os.walk(path):
        for f in files:
            try:
                total += os.path.getsize(os.path.join(root, f))
            except OSError:
                pass
    return total


def main():
    tmp = tempfile.mkdtemp(prefix='borg-online-')
    try:
        path = os.path.join(tmp, 'repo')
        # create + fill
        r = Repository(path, create=True, exclusive=True)
        r.__enter__()
        for i in range(20):
            r.put(bytes([i]) * 32, b'v1-%d' % i + b'x' * 500)
        r.commit(compact=False)
        for i in range(20):
            r.put(bytes([i]) * 32, b'v2-%d' % i + b'y' * 500)  # supersede
        r.commit(compact=False)
        for i in range(10):
            r.delete(bytes([i]) * 32)
        r.commit(compact=False)
        r.close()
        size_before = repo_size(path)
        print('size before online reclaim:', size_before)

        # a long-lived reader with a lease (simulates paused extract)
        reader = Repository(path, exclusive=False, lock_wait=10)
        reader.open(path, exclusive=False, lock_wait=10)
        lease = reader.reader_lease
        assert lease is not None, 'reader did not get a lease'
        pinned = ReaderLease.min_pinned_transaction(os.path.join(path, ONLINE_DIR))
        print('reader lease pinned txn:', pinned)
        # reader can read its snapshot
        val = reader.get(bytes([15]) * 32)
        assert val.startswith(b'v2-15'), val
        print('reader snapshot read OK:', val[:8])

        # online reclamation while the reader is alive
        compactor_repo = Repository(path, exclusive=False, lock_wait=10,
                                    use_reader_lease=False)
        compactor_repo.open(path, exclusive=False, lock_wait=10)
        assert compactor_repo.reader_lease is None
        summary = online_reclaim(compactor_repo, threshold=0.0)
        print('summary after pass 1:', summary)
        compactor_repo.close()

        # reader must still be able to read everything it could before
        for i in range(10, 20):
            val = reader.get(bytes([i]) * 32)
            assert val.startswith(b'v2-%d' % i), (i, val)
        print('reader still reads full snapshot after reclamation OK')

        quar = os.path.join(path, ONLINE_DIR, 'quarantine')
        quarantined = os.listdir(quar) if os.path.isdir(quar) else []
        print('quarantined segments:', sorted(int(x) for x in quarantined))
        assert quarantined, 'expected quarantined segments while reader is alive'
        size_during = repo_size(path)
        print('size while reader alive (quarantine kept):', size_during)

        # concurrent writer must succeed while reader holds shared lock
        writer = Repository(path, exclusive=True, lock_wait=10)
        writer.open(path, exclusive=True, lock_wait=10)
        writer.put(b'W' * 32, b'concurrent-write')
        writer.commit(compact=False)
        writer.close()
        print('concurrent writer committed OK')

        # reader finishes (extract output resumed and drained)
        reader.close()
        leases = os.listdir(os.path.join(path, ONLINE_DIR, 'leases'))
        print('leases after reader close:', leases)
        assert leases == []

        # second online pass: quarantine cleaned, space returned
        compactor_repo = Repository(path, exclusive=False, lock_wait=10,
                                    use_reader_lease=False)
        compactor_repo.open(path, exclusive=False, lock_wait=10)
        summary2 = online_reclaim(compactor_repo, threshold=0.0)
        print('summary after pass 2:', summary2)
        compactor_repo.close()
        remaining = os.listdir(quar) if os.path.isdir(quar) else []
        print('quarantine after pass 2:', remaining)
        assert remaining == []
        size_after = repo_size(path)
        print('size after pass 2:', size_after)
        assert summary2['deleted'] >= 1

        # final repo still fully valid
        check = Repository(path, exclusive=True, lock_wait=10)
        check.open(path, exclusive=True, lock_wait=10)
        assert check.get(b'W' * 32) == b'concurrent-write'
        for i in range(10, 20):
            assert check.get(bytes([i]) * 32).startswith(b'v2-%d' % i)
        for i in range(10):
            try:
                check.get(bytes([i]) * 32)
                raise AssertionError('deleted key resurrected: %d' % i)
            except Repository.ObjectNotFound:
                pass
        check.close()
        print('ALL SMOKE CHECKS PASSED')
    finally:
        shutil.rmtree(tmp, ignore_errors=True)


if __name__ == '__main__':
    main()
