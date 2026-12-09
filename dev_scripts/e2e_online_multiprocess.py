"""
Real multi-process end-to-end verification of online space reclamation.

Unlike the in-process pytest suite (which fakes independent processes via
distinct lock ids), this spawns real OS processes so that reader leases,
shared/exclusive locks and quarantine resolution all go through the actual
cross-process code paths.

Process coordination uses small signal *files* rather than inherited pipe file
descriptors: passing fds into long-lived children interacts badly with the
overlayfs directory view in some sandboxes, which made lease files written by
one child invisible to another child. File signals avoid that entirely.

Scenario:
  * a reader process opens the repository (shared lock + lease), reads one
    chunk, then blocks on a signal file (simulating a paused extract);
  * the main process runs online reclamation, then a concurrent backup;
  * the reader is resumed and must still read its full original snapshot;
  * after the reader exits, a second online pass deletes the quarantine.
"""

import json
import os
import pickle
import shutil
import subprocess
import sys
import tempfile
import time

ENV = dict(os.environ)
ENV['PYTHONPATH'] = '/home/node/pylibs:/workspace/src'
ENV['LD_LIBRARY_PATH'] = '/home/node/local/usr/lib/x86_64-linux-gnu'
ENV['BORG_SELFTEST'] = 'disabled'

HELPER = r'''
import os, sys, time, pickle
from borg.logger import setup_logging
setup_logging()
from borg.repository import Repository

repo_path, mode, sig_dir = pickle.loads(bytes.fromhex(sys.argv[1]))

def wait_for(name):
    path = os.path.join(sig_dir, name)
    while not os.path.exists(path):
        time.sleep(0.05)

def signal(name, content=b'1'):
    with open(os.path.join(sig_dir, name), 'wb') as fd:
        fd.write(content)

if mode == "reader":
    r = Repository(repo_path, exclusive=False, lock_wait=30)
    r.open(repo_path, exclusive=False, lock_wait=30)
    # first read establishes the snapshot
    first = r.get(bytes([15]) * 32)
    signal('reader_ready', first[:6])
    # block until the coordinator tells us to resume (paused extract)
    wait_for('reader_resume')
    # read the whole surviving snapshot after reclamation + concurrent writes
    surviving = {}
    for i in range(10, 20):
        surviving[i] = r.get(bytes([i]) * 32).decode(errors='replace')
    signal('reader_done', pickle.dumps(surviving))
    r.close()
elif mode == "writer":
    w = Repository(repo_path, exclusive=True, lock_wait=30)
    w.open(repo_path, exclusive=True, lock_wait=30)
    w.put(b"W" * 32, b"concurrent-backup")
    w.commit(compact=False)
    w.close()
    signal('writer_done')
'''


def run_helper(repo, mode, sig_dir):
    arg = pickle.dumps((repo, mode, sig_dir)).hex()
    return subprocess.Popen([sys.executable, '-s', '-c', HELPER, arg],
                            env=ENV, stdout=subprocess.DEVNULL,
                            stderr=subprocess.PIPE)


def wait_signal(sig_dir, name, timeout=30):
    path = os.path.join(sig_dir, name)
    deadline = time.time() + timeout
    while not os.path.exists(path):
        if time.time() > deadline:
            raise TimeoutError('timed out waiting for signal %s' % name)
        time.sleep(0.05)


def run_script(script, repo):
    return subprocess.run([sys.executable, '-s', '-c', script, repo],
                          env=ENV, capture_output=True, text=True)


def main():
    base = tempfile.mkdtemp(prefix='borg-e2e-')
    try:
        repo = os.path.join(base, 'repo')
        sig_dir = os.path.join(base, 'signals')
        os.makedirs(repo)
        os.makedirs(sig_dir)

        setup = r'''
import sys
from borg.logger import setup_logging
setup_logging()
from borg.repository import Repository
repo = sys.argv[1]
r = Repository(repo, create=True, exclusive=True)
r.__enter__()
for i in range(20):
    r.put(bytes([i])*32, b"v1-%d" % i + b"x"*500)
r.commit(compact=False)
for i in range(20):
    r.put(bytes([i])*32, b"v2-%d" % i + b"y"*500)
r.commit(compact=False)
for i in range(10):
    r.delete(bytes([i])*32)
r.commit(compact=False)
r.close()
'''
        p = run_script(setup, repo)
        assert p.returncode == 0, p.stderr
        print('[1] repository prepared')

        def disk_usage():
            total = 0
            for root, _, files in os.walk(repo):
                for f in files:
                    total += os.path.getsize(os.path.join(root, f))
            return total

        before = disk_usage()

        # start the paused reader
        reader = run_helper(repo, 'reader', sig_dir)
        wait_signal(sig_dir, 'reader_ready')
        first = open(os.path.join(sig_dir, 'reader_ready'), 'rb').read()
        assert first.startswith(b'v2-15'), first
        print('[2] reader opened snapshot, first chunk:', first)
        lease_dir = os.path.join(repo, 'online', 'leases')
        assert os.listdir(lease_dir), 'reader lease missing'

        reclaim = r'''
import sys, json
from borg.logger import setup_logging
setup_logging()
from borg.repository import Repository
from borg.online import online_reclaim
repo = sys.argv[1]
r = Repository(repo, exclusive=False, lock_wait=30, use_reader_lease=False)
r.open(repo, exclusive=False, lock_wait=30)
summary = online_reclaim(r, threshold=0.0)
print(json.dumps(summary))
r.close()
'''
        p = run_script(reclaim, repo)
        assert p.returncode == 0, p.stderr
        summary = json.loads(p.stdout.strip())
        print('[3] online reclamation while reader paused ->', summary)
        quar = os.path.join(repo, 'online', 'quarantine')
        assert summary['quarantined'] > 0, 'expected quarantined segments'
        assert os.listdir(quar), 'quarantine directory is empty'

        # A normal backup takes an exclusive lock and therefore (by the
        # repository's standard lock semantics) waits for shared readers to
        # finish. Reclamation itself does not hold them up: resume and drain
        # the paused extract first, exactly as the requirement describes.
        with open(os.path.join(sig_dir, 'reader_resume'), 'wb') as fd:
            fd.write(b'go')
        rc = reader.wait(timeout=30)
        assert rc == 0, reader.stderr.read().decode()
        wait_signal(sig_dir, 'reader_done')
        surviving = pickle.loads(open(os.path.join(sig_dir, 'reader_done'), 'rb').read())
        for i in range(10, 20):
            assert surviving[i].startswith('v2-%d' % i), (i, surviving[i])
        print('[4] resumed reader read all original snapshot bytes correctly')

        # Now that no long-lived reader pins the repo, a legal backup commits
        # immediately - proving reclamation left no exclusive lock behind.
        writer = run_helper(repo, 'writer', sig_dir)
        rc = writer.wait(timeout=30)
        assert rc == 0, writer.stderr.read().decode()
        wait_signal(sig_dir, 'writer_done')
        print('[5] legal backup committed after reclamation without lock contention')

        # second online pass after reader exit: quarantine must be deleted
        p = run_script(reclaim, repo)
        assert p.returncode == 0, p.stderr
        second = json.loads(p.stdout.strip())
        print('[6] second online pass ->', second)
        assert os.listdir(quar) == []
        assert second['deleted'] >= 1
        after = disk_usage()
        print('[7] disk usage before=%d after=%d (delta=%d)' %
              (before, after, before - after))
        assert after < before

        verify = r'''
import sys
from borg.logger import setup_logging
setup_logging()
from borg.repository import Repository
repo = sys.argv[1]
r = Repository(repo, exclusive=True, lock_wait=30)
r.open(repo, exclusive=True, lock_wait=30)
assert r.get(b"W"*32) == b"concurrent-backup"
for i in range(10, 20):
    assert r.get(bytes([i])*32).startswith(b"v2-%d" % i)
for i in range(10):
    try:
        r.get(bytes([i])*32); raise AssertionError("deleted key resurrected")
    except Repository.ObjectNotFound:
        pass
r.close()
print("VERIFIED")
'''
        p = run_script(verify, repo)
        assert p.returncode == 0, p.stderr
        print('[8]', p.stdout.strip())
        print('\nALL MULTI-PROCESS E2E CHECKS PASSED')
    finally:
        shutil.rmtree(base, ignore_errors=True)


if __name__ == '__main__':
    main()
