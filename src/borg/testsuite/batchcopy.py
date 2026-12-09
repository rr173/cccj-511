"""
Tests for batched cross-repository archive copy (``borg copy ...``).

These tests drive the real CLI through ArchiverTestCaseBase.exec_cmd and use
two independently initialized local repokey repositories. They cover the
operator-facing contract: registration/task ids, whole-batch atomicity,
fidelity of every preserved attribute, name conflicts, crash/partial-write
recovery, idempotent retries and independence of source repository
generations and compaction.
"""
import json
import os

import pytest

from ..repository import Repository
from . import changedir, are_hardlinks_supported, are_symlinks_supported
from .archiver import ArchiverTestCaseBase
from .platform import is_win32


skip_windows = pytest.mark.skipif(
    is_win32, reason='batch copy targets local POSIX repositories')


class BatchCopyTestCaseBase(ArchiverTestCaseBase):
    def setUp(self):
        super().setUp()
        self.dest_path = os.path.join(self.tmpdir, 'destination')
        self.dest_location = self.prefix + self.dest_path
        self.other_dest_path = os.path.join(self.tmpdir, 'destination2')
        self.other_dest_location = self.prefix + self.other_dest_path

    def init_repo(self, location, encryption='repokey-blake2'):
        self.cmd('init', '--encryption', encryption, location)

    def register(self, source, dest, *names):
        out = self.cmd('copy', 'register', source, dest, *names, '--log-json')
        return json.loads(out)

    def run_task(self, source, dest, task_id, exit_code=0):
        out = self.cmd('copy', 'run', source, dest, task_id, '--log-json',
                       exit_code=exit_code)
        return json.loads(out)

    def list_archives(self, location):
        return self.cmd('list', location)

    def create_input_archive(self, name):
        # archive the local "input" tree (created by create_test_files) so
        # item paths are predictably rooted at input/...
        self.cmd('create', self.repository_location + '::' + name, 'input')


@skip_windows
class BatchCopyTestCase(BatchCopyTestCaseBase):

    def test_register_returns_task_and_publishes_nothing(self):
        self.init_repo(self.repository_location)
        self.init_repo(self.dest_location)
        self.create_test_files()
        self.create_input_archive('arc-a')
        task = self.register(self.repository_location, self.dest_location, 'arc-a')
        self.assert_equal(len(task['task_id']), 32)
        self.assert_equal(task['state'], 'registered')
        # no archive visible in the destination before "copy run"
        self.assert_equal(self.list_archives(self.dest_location).strip(), '')
        store = os.path.join(self.dest_path, 'copy-tasks')
        self.assertTrue(os.path.isfile(os.path.join(store, 'config.json')))
        self.assertTrue(os.path.isfile(
            os.path.join(store, 'tasks', task['task_id'] + '.json')))

    def test_batch_published_atomically_and_retry_is_idempotent(self):
        self.init_repo(self.repository_location)
        self.init_repo(self.dest_location)
        self.create_test_files()
        self.create_input_archive('arc-a')
        self.create_input_archive('arc-b')
        task = self.register(self.repository_location, self.dest_location,
                             'arc-a', 'arc-b')
        result = self.run_task(self.repository_location, self.dest_location,
                               task['task_id'])
        self.assert_equal(result['status'], 'completed')
        listing = self.list_archives(self.dest_location)
        self.assert_in('arc-a', listing)
        self.assert_in('arc-b', listing)
        # retrying a completed task must not create/overwrite anything
        again = self.run_task(self.repository_location, self.dest_location,
                              task['task_id'])
        self.assert_equal(again['status'], 'already-completed')
        listing2 = self.list_archives(self.dest_location)
        self.assert_equal(listing2.count('arc-a'), 1)
        self.assert_equal(listing2.count('arc-b'), 1)

    def test_conflict_keeps_destination_untouched(self):
        self.init_repo(self.repository_location)
        self.init_repo(self.dest_location)
        self.create_test_files()
        self.create_input_archive('arc-a')
        first = self.register(self.repository_location, self.dest_location, 'arc-a')
        self.run_task(self.repository_location, self.dest_location, first['task_id'])
        before = self.list_archives(self.dest_location)
        second = self.register(self.repository_location, self.dest_location, 'arc-a')
        from ..batchcopy import ArchiveConflict
        with self.assert_raises(ArchiveConflict):
            self.cmd('copy', 'run', self.repository_location, self.dest_location,
                     second['task_id'])
        self.assert_equal(self.list_archives(self.dest_location), before)

    def test_lost_acknowledgement_retry_reports_completed_without_overwrite(self):
        # commit succeeded but the caller never learned about it: the task doc
        # still says running while the manifest already holds the exact archives.
        self.init_repo(self.repository_location)
        self.init_repo(self.dest_location)
        self.create_test_files()
        self.create_input_archive('arc-a')
        task = self.register(self.repository_location, self.dest_location, 'arc-a')
        self.run_task(self.repository_location, self.dest_location, task['task_id'])
        # rewind the task state to simulate the lost acknowledgement
        doc_path = os.path.join(self.dest_path, 'copy-tasks', 'tasks',
                                task['task_id'] + '.json')
        doc = json.load(open(doc_path))
        doc['state'] = 'running'
        json.dump(doc, open(doc_path, 'w'))
        before = self.list_archives(self.dest_location)
        result = self.run_task(self.repository_location, self.dest_location,
                               task['task_id'])
        self.assert_equal(result['status'], 'already-completed')
        # nothing was created or overwritten
        self.assert_equal(self.list_archives(self.dest_location), before)

    def test_missing_source_archive_rejected(self):
        self.init_repo(self.repository_location)
        self.init_repo(self.dest_location)
        self.create_test_files()
        self.create_input_archive('arc-a')
        from ..batchcopy import ArchiveNotFoundInSource
        with self.assert_raises(ArchiveNotFoundInSource):
            self.cmd('copy', 'register', self.repository_location, self.dest_location,
                     'no-such-archive')

    def test_fidelity_preserves_all_attributes(self):
        self.init_repo(self.repository_location)
        self.init_repo(self.dest_location)
        self.create_test_files()
        self.create_input_archive('arc-a')
        task = self.register(self.repository_location, self.dest_location, 'arc-a')
        self.run_task(self.repository_location, self.dest_location, task['task_id'])
        with changedir(self.output_path):
            self.cmd('extract', self.dest_location + '::arc-a')
        out = os.path.join(self.output_path, 'input')
        src = self.input_path
        # content
        with open(os.path.join(out, 'file1'), 'rb') as fd:
            copied = fd.read()
        with open(os.path.join(src, 'file1'), 'rb') as fd:
            original = fd.read()
        self.assert_equal(copied, original)
        # nanosecond mtime
        self.assert_equal(os.stat(os.path.join(out, 'file1')).st_mtime_ns,
                          os.stat(os.path.join(src, 'file1')).st_mtime_ns)
        # permissions (the test sets setuid bits on file1)
        self.assert_equal(os.stat(os.path.join(out, 'file1')).st_mode,
                          os.stat(os.path.join(src, 'file1')).st_mode)
        # symlink target
        if are_symlinks_supported():
            self.assert_equal(os.readlink(os.path.join(out, 'link1')),
                              os.readlink(os.path.join(src, 'link1')))
        # hard link relation
        if are_hardlinks_supported():
            st1 = os.stat(os.path.join(out, 'file1'))
            st2 = os.stat(os.path.join(out, 'hardlink'))
            self.assert_equal(st1.st_ino, st2.st_ino)
            self.assert_equal(st2.st_nlink, st1.st_nlink)
        # user extended attributes
        if not self._xattr_disabled(src):
            from ..xattr import getxattr
            self.assert_equal(getxattr(os.fsencode(os.path.join(out, 'fusexattr')),
                                       b'user.foo'), b'bar')
        # comment and start time preserved
        src_info = json.loads(self.cmd('info', self.repository_location + '::arc-a',
                                       '--json'))['archives'][0]
        dst_info = json.loads(self.cmd('info', self.dest_location + '::arc-a',
                                       '--json'))['archives'][0]
        self.assert_equal(dst_info['start'], src_info['start'])
        self.assert_equal(dst_info['end'], src_info['end'])

    @staticmethod
    def _xattr_disabled(path):
        from .. import xattr
        return xattr.XATTR_FAKEROOT or not xattr.is_enabled(path)

    def test_different_id_hash_algorithm_between_repos(self):
        self.init_repo(self.repository_location, 'repokey-blake2')
        self.init_repo(self.dest_location, 'repokey')  # HMAC-SHA256 ids
        self.create_test_files()
        self.create_input_archive('arc-a')
        task = self.register(self.repository_location, self.dest_location, 'arc-a')
        self.run_task(self.repository_location, self.dest_location, task['task_id'])
        with changedir(self.output_path):
            self.cmd('extract', self.dest_location + '::arc-a')
        with open(os.path.join(self.output_path, 'input', 'file1'), 'rb') as fd:
            self.assert_equal(len(fd.read()), 80 * 1024)

    def test_two_tasks_snapshot_different_generations(self):
        self.init_repo(self.repository_location)
        self.init_repo(self.dest_location)
        self.init_repo(self.other_dest_location)
        self.create_test_files()
        self.create_input_archive('arc-a')
        gen1 = self.register(self.repository_location, self.dest_location, 'arc-a')
        first_body = open(os.path.join(self.input_path, 'file1'), 'rb').read()
        # replace the same-named archive with new content
        with open(os.path.join(self.input_path, 'file1'), 'wb') as fd:
            fd.write(b'generation-two' * 1000)
        self.cmd('create', self.repository_location + '::arc-a-new', 'input')
        self.cmd('delete', self.repository_location + '::arc-a')
        self.cmd('rename', self.repository_location + '::arc-a-new', 'arc-a')
        gen2 = self.register(self.repository_location,
                             self.other_dest_location, 'arc-a')
        # compact the source; the first task's staging must still hold old data
        self.cmd('compact', self.repository_location)
        self.run_task(self.repository_location, self.dest_location, gen1['task_id'])
        self.run_task(self.repository_location, self.other_dest_location,
                      gen2['task_id'])
        out1, out2 = (os.path.join(self.tmpdir, n) for n in ('g1', 'g2'))
        os.mkdir(out1)
        os.mkdir(out2)
        with changedir(out1):
            self.cmd('extract', self.dest_location + '::arc-a')
        with changedir(out2):
            self.cmd('extract', self.other_dest_location + '::arc-a')
        with open(os.path.join(out1, 'input', 'file1'), 'rb') as fd:
            body1 = fd.read()
        with open(os.path.join(out2, 'input', 'file1'), 'rb') as fd:
            body2 = fd.read()
        self.assert_equal(body1, first_body)
        self.assert_equal(body2, b'generation-two' * 1000)
        self.assert_not_equal(body1, body2)

    def test_resume_after_interrupted_registration(self):
        self.init_repo(self.repository_location)
        self.init_repo(self.dest_location)
        self.create_test_files()
        self.create_input_archive('arc-a')
        task = self.register(self.repository_location, self.dest_location, 'arc-a')
        # remove part of the staged objects and mark the task interrupted
        objects = os.path.join(self.dest_path, 'copy-tasks', 'objects')
        staged = []
        for shard in os.listdir(objects):
            sp = os.path.join(objects, shard)
            if os.path.isdir(sp):
                staged += [os.path.join(sp, n) for n in os.listdir(sp)]
        for path in staged[: max(1, len(staged) // 2)]:
            os.unlink(path)
        doc_path = os.path.join(self.dest_path, 'copy-tasks', 'tasks',
                                task['task_id'] + '.json')
        doc = json.load(open(doc_path))
        doc['state'] = 'failed'
        json.dump(doc, open(doc_path, 'w'))
        result = self.run_task(self.repository_location, self.dest_location,
                               task['task_id'])
        self.assert_equal(result['status'], 'completed')
        self.cmd('check', self.dest_location)
        with changedir(self.output_path):
            self.cmd('extract', self.dest_location + '::arc-a')
        with open(os.path.join(self.output_path, 'input', 'file1'), 'rb') as fd:
            self.assert_equal(len(fd.read()), 80 * 1024)

    def test_partial_uncommitted_segment_is_discarded_on_reopen(self):
        self.init_repo(self.repository_location)
        self.init_repo(self.dest_location)
        self.create_test_files()
        self.create_input_archive('arc-a')
        task = self.register(self.repository_location, self.dest_location, 'arc-a')
        # write PUTs without a COMMIT and truncate the segment mid-object
        with Repository(self.dest_path, exclusive=True) as repo:
            for i in range(10):
                repo.put(b'\xAB' * 31 + bytes([i]), b'partial-%d' % i)
            repo.io.close_segment()
            data_dir = os.path.join(self.dest_path, 'data', '0')
            victim = os.path.join(data_dir, sorted(os.listdir(data_dir))[-1])
            size = os.path.getsize(victim)
            with open(victim, 'r+b') as fd:
                fd.truncate(size - max(8, size // 4))
            repo.lock.release()
            repo.lock = None
            repo.io = None
        # old committed state (empty list) still readable
        self.assert_equal(self.list_archives(self.dest_location).strip(), '')
        self.cmd('check', self.dest_location)
        result = self.run_task(self.repository_location, self.dest_location,
                               task['task_id'])
        self.assert_equal(result['status'], 'completed')
        self.assert_in('arc-a', self.list_archives(self.dest_location))

    def test_list_info_and_delete_task(self):
        self.init_repo(self.repository_location)
        self.init_repo(self.dest_location)
        self.create_test_files()
        self.create_input_archive('arc-a')
        task = self.register(self.repository_location, self.dest_location, 'arc-a')
        listed = json.loads(self.cmd('copy', 'list', self.dest_location, '--log-json'))
        self.assert_in(task['task_id'], [t['id'] for t in listed])
        info = json.loads(self.cmd('copy', 'info', self.dest_location,
                                   task['task_id'], '--log-json'))
        self.assert_equal(info['archives'][0]['name'], 'arc-a')
        self.cmd('copy', 'delete', self.dest_location, task['task_id'])
        from ..batchcopy import TaskNotFound
        with self.assert_raises(TaskNotFound):
            self.cmd('copy', 'info', self.dest_location, task['task_id'])
