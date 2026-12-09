"""
Tests for the resumable catalog commit log (borg.catalog).

These tests cover the requirements behind ``borg catalog``:

* every manifest-changing repository commit produces one immutable batch with
  the archive names and ids added/removed, in repository commit order;
* a same-name delete followed by a recreate records both the old-id removal
  and the new-id addition separately;
* storage-only transactions (segment compaction) produce no catalog frames;
* readers are snapshot isolated: the high-water mark is fixed at open and
  later commits stay invisible until a new reader is opened;
* resume positions page through the log without ever splitting a batch;
* a reader that closes and reopens at its last position continues exactly
  where it stopped;
* crash recovery discards frames of uncommitted transactions while keeping
  every frame of a committed one;
* catalog readers never pin repository data, so online reclamation can return
  the space of a deleted archive while slow catalog reads are still open.
"""

import json
import os
import shutil

from ..repository import Repository
from ..catalog import (
    Catalog, CatalogReader, BadCursor,
    latest_sequence, catalog_archives_at, CATALOG_DIR, FRAMES_DIR,
)
from ..online import online_reclaim
from ..platform import get_process_id
from . import BaseTestCase
from .hashindex import H


class CatalogTestCaseBase(BaseTestCase):
    exclusive = False

    def open(self, create=False, exclusive=False, lock_id=None,
             use_reader_lease=True):
        return Repository(os.path.join(self.tmppath, 'repository'),
                          exclusive=exclusive, create=create,
                          lock_wait=10, lock_id=lock_id,
                          use_reader_lease=use_reader_lease)

    def setUp(self):
        import tempfile
        self.tmppath = tempfile.mkdtemp()
        self.repository_path = os.path.join(self.tmppath, 'repository')
        self.writer = self.open(create=True, exclusive=True)
        self.writer.__enter__()

    def tearDown(self):
        self.writer.__exit__(None, None, None)
        shutil.rmtree(self.tmppath, ignore_errors=True)

    def frames(self):
        path = os.path.join(self.repository_path, CATALOG_DIR, FRAMES_DIR)
        return sorted(os.listdir(path)) if os.path.isdir(path) else []

    def catalog(self):
        return Catalog(self.writer)

    # -- low level helpers building manifest-like transactions -------------

    def manifest_commit(self, mapping):
        """
        Commit a transaction carrying a manifest-like archive mapping.

        ``mapping`` maps archive names (bytes) to archive ids (bytes). The
        repository object used is the same one a real Manifest.write() would
        stage through; we call the staging API directly so these tests do not
        need a crypto key.
        """
        old = self.writer.catalog.snapshot()
        self.writer.stage_catalog_commit(old, mapping)
        self.writer.commit(compact=False)

    def names_to_ids(self, frame):
        added = [(n.decode(), bin_hex(a)) for n, a in frame[b'added']]
        removed = [(n.decode(), bin_hex(a)) for n, a in frame[b'removed']]
        return added, removed


def bin_hex(b):
    from ..helpers.parseformat import bin_to_hex
    return bin_to_hex(b)


class CatalogLogTests(CatalogTestCaseBase):

    def test_empty_repository_has_no_frames_and_zero_position(self):
        assert self.frames() == []
        assert latest_sequence(self.repository_path) == 0

    def test_additions_are_recorded_in_commit_order(self):
        self.manifest_commit({b'a': b'\x01' * 32})
        self.manifest_commit({b'a': b'\x01' * 32, b'b': b'\x02' * 32})
        assert latest_sequence(self.repository_path) == 2
        reader = CatalogReader(self.repository_path)
        try:
            batches, cursor = reader.read_page()
        finally:
            reader.close()
        assert cursor == 2
        assert [b['sequence'] for b in batches] == [1, 2]
        assert batches[0]['added'] == [('a', bin_hex(b'\x01' * 32))]
        assert batches[0]['removed'] == []
        assert batches[1]['added'] == [('b', bin_hex(b'\x02' * 32))]

    def test_removal_is_recorded(self):
        self.manifest_commit({b'a': b'\x01' * 32, b'b': b'\x02' * 32})
        self.manifest_commit({b'b': b'\x02' * 32})
        reader = CatalogReader(self.repository_path)
        try:
            batches, _ = reader.read_page()
        finally:
            reader.close()
        assert batches[-1]['removed'] == [('a', bin_hex(b'\x01' * 32))]
        assert batches[-1]['added'] == []

    def test_same_name_delete_and_recreate_records_both_ids(self):
        self.manifest_commit({b'a': b'\x01' * 32})
        # same name, new id, in one single commit
        self.manifest_commit({b'a': b'\x09' * 32})
        reader = CatalogReader(self.repository_path)
        try:
            batches, _ = reader.read_page()
        finally:
            reader.close()
        last = batches[-1]
        assert last['removed'] == [('a', bin_hex(b'\x01' * 32))]
        assert last['added'] == [('a', bin_hex(b'\x09' * 32))]

    def test_unchanged_manifest_produces_no_frame(self):
        mapping = {b'a': b'\x01' * 32}
        self.manifest_commit(mapping)
        before = self.frames()
        # re-stage the identical mapping
        self.manifest_commit(dict(mapping))
        assert self.frames() == before

    def test_storage_only_commits_produce_no_frames(self):
        self.manifest_commit({b'a': b'\x01' * 32})
        before = self.frames()
        # plain chunk writes and a compaction commit without a manifest stage
        self.writer.put(H(1), b'payload')
        self.writer.commit(compact=True, threshold=0.0)
        assert self.frames() == before

    def test_pagination_never_splits_a_batch(self):
        for i in range(5):
            self.manifest_commit({b'a%02d' % i: bytes([i]) * 32})
        reader = CatalogReader(self.repository_path)
        try:
            page1, c1 = reader.read_page(max_batches=2)
            assert [b['sequence'] for b in page1] == [1, 2]
            page2, c2 = reader.read_page(max_batches=2)
            assert [b['sequence'] for b in page2] == [3, 4]
            page3, c3 = reader.read_page(max_batches=2)
            assert [b['sequence'] for b in page3] == [5]
            assert (c1, c2, c3) == (2, 4, 5)
            empty, c4 = reader.read_page(max_batches=2)
            assert empty == [] and c4 == 5
        finally:
            reader.close()

    def test_resume_at_position_continues_the_log(self):
        for i in range(4):
            self.manifest_commit({b'a%02d' % i: bytes([i]) * 32})
        first = CatalogReader(self.repository_path)
        try:
            page, cursor = first.read_page(max_batches=1)
        finally:
            first.close()
        assert page[0]['sequence'] == 1
        # a brand new reader opening at the returned position
        second = CatalogReader(self.repository_path, after_sequence=cursor)
        try:
            rest, final = second.read_page()
        finally:
            second.close()
        assert [b['sequence'] for b in rest] == [2, 3, 4]
        assert final == 4

    def test_cursor_beyond_newest_frame_is_rejected(self):
        self.manifest_commit({b'a': b'\x01' * 32})
        with self.assert_raises(BadCursor):
            CatalogReader(self.repository_path, after_sequence=99)

    def test_archives_at_matches_paged_view(self):
        self.manifest_commit({b'a': b'\x01' * 32, b'b': b'\x02' * 32})
        self.manifest_commit({b'a': b'\x09' * 32, b'b': b'\x02' * 32})
        at1 = catalog_archives_at(self.repository_path, 1)
        at2 = catalog_archives_at(self.repository_path, 2)
        assert at1 == {b'a': b'\x01' * 32, b'b': b'\x02' * 32}
        assert at2 == {b'a': b'\x09' * 32, b'b': b'\x02' * 32}
        assert catalog_archives_at(self.repository_path, 0) == {}


class CatalogSnapshotIsolationTests(CatalogTestCaseBase):

    def test_reader_high_water_is_fixed_at_open(self):
        self.manifest_commit({b'a': b'\x01' * 32})
        reader = CatalogReader(self.repository_path)
        try:
            assert reader.high_water == 1
            # commits landing after the reader opened must stay invisible
            self.manifest_commit({b'a': b'\x01' * 32, b'b': b'\x02' * 32})
            self.manifest_commit({b'a': b'\x01' * 32, b'b': b'\x02' * 32,
                                  b'c': b'\x03' * 32})
            batches, cursor = reader.read_page()
            assert [b['sequence'] for b in batches] == [1]
            assert cursor == 1 and reader.exhausted()
        finally:
            reader.close()
        # a later reader sees the newer commits
        later = CatalogReader(self.repository_path)
        try:
            batches, cursor = later.read_page()
            assert [b['sequence'] for b in batches] == [1, 2, 3]
            assert cursor == 3
        finally:
            later.close()

    def test_two_readers_opening_at_different_times_see_own_windows(self):
        self.manifest_commit({b'a': b'\x01' * 32})
        first = CatalogReader(self.repository_path)
        try:
            self.manifest_commit({b'b': b'\x02' * 32})
            second = CatalogReader(self.repository_path)
            try:
                assert first.high_water == 1 and second.high_water == 2
                self.manifest_commit({b'c': b'\x03' * 32})
                b1, _ = first.read_page()
                b2, _ = second.read_page()
                assert [b['sequence'] for b in b1] == [1]
                assert [b['sequence'] for b in b2] == [1, 2]
            finally:
                second.close()
        finally:
            first.close()

    def test_lease_pins_frames_but_not_repository_data(self):
        self.manifest_commit({b'a': b'\x01' * 32})
        reader = CatalogReader(self.repository_path)
        try:
            leases = os.listdir(os.path.join(
                self.repository_path, CATALOG_DIR, 'leases'))
            assert len(leases) == 1
            with open(os.path.join(self.repository_path, CATALOG_DIR,
                                   'leases', leases[0])) as fd:
                lease = json.load(fd)
            assert lease['max_sequence'] == 1
        finally:
            reader.close()
        # after close the lease is gone
        assert os.listdir(os.path.join(
            self.repository_path, CATALOG_DIR, 'leases')) == []


class CatalogCrashTests(CatalogTestCaseBase):

    def test_reconcile_removes_uncommitted_frames_only(self):
        # two properly committed transactions
        self.manifest_commit({b'a': b'\x01' * 32})
        self.manifest_commit({b'a': b'\x01' * 32, b'b': b'\x02' * 32})
        committed_txn = self.writer.get_transaction_id()
        # simulate a frame of a transaction that never got a durable commit:
        # its transaction id lies beyond the last committed segment
        catalog = self.catalog()
        catalog.begin_transaction()
        catalog.record_manifest_commit(
            {b'a': b'\x01' * 32, b'b': b'\x02' * 32},
            {b'a': b'\x01' * 32, b'b': b'\x02' * 32, b'c': b'\x03' * 32},
            committed_txn + 5)
        sequences_before = latest_sequence(self.repository_path)
        assert sequences_before == 3
        removed = catalog.reconcile(committed_txn)
        assert removed == 1
        assert latest_sequence(self.repository_path) == 2
        # the surviving frames and the rebuilt snapshot still describe the
        # committed history
        assert catalog_archives_at(self.repository_path, 2) == {
            b'a': b'\x01' * 32, b'b': b'\x02' * 32}

    def test_half_written_tmp_frame_is_discarded(self):
        self.manifest_commit({b'a': b'\x01' * 32})
        frames_dir = os.path.join(self.repository_path, CATALOG_DIR, FRAMES_DIR)
        with open(os.path.join(frames_dir, '00000000000000000002.tmp'), 'wb') as fd:
            fd.write(b'partial garbage')
        catalog = self.catalog()
        catalog.begin_transaction()  # cleans tmp files
        assert not any(n.endswith('.tmp') for n in os.listdir(frames_dir))
        assert latest_sequence(self.repository_path) == 1

    def test_rollback_discards_its_frames(self):
        self.manifest_commit({b'a': b'\x01' * 32})
        # begin a new transaction, stage a change, then abort it
        old = self.writer.catalog.snapshot()
        self.writer.stage_catalog_commit(old, {b'a': b'\x01' * 32,
                                               b'z': b'\x07' * 32})
        # the frame is written eagerly inside commit only; emulate abort via
        # the catalog API plus repository rollback semantics
        self.writer.catalog.record_manifest_commit(
            old, {b'a': b'\x01' * 32, b'z': b'\x07' * 32},
            (self.writer.get_transaction_id() or 0) + 1)
        assert latest_sequence(self.repository_path) == 2
        self.writer.rollback()
        assert latest_sequence(self.repository_path) == 1


class CatalogGcTests(CatalogTestCaseBase):

    def test_gc_keeps_frames_a_slow_reader_still_needs(self):
        for i in range(4):
            self.manifest_commit({b'a%02d' % i: bytes([i]) * 32})
        # a slow reader that has only paged past frame 1; the default lease id
        # belongs to this live process, so it survives prune_stale and genuinely
        # pins the frames the reader still needs
        slow = CatalogReader(self.repository_path)
        try:
            slow.read_page(max_batches=1)
            deleted = self.catalog().gc()
            # the slow reader's cursor is 1, so only frame 1 may go; frames
            # 2..4 must remain for it
            remaining = set()
            for name in self.frames():
                from ..catalog import _frame_seq
                remaining.add(_frame_seq(name))
            assert remaining == {2, 3, 4}
            assert deleted == 1
        finally:
            slow.close()

    def test_gc_without_leases_deletes_nothing(self):
        for i in range(3):
            self.manifest_commit({b'a%02d' % i: bytes([i]) * 32})
        assert self.catalog().gc() == 0
        assert len(self.frames()) == 3

    def test_gc_advances_snapshot_and_preserves_listing(self):
        self.manifest_commit({b'a': b'\x01' * 32})
        self.manifest_commit({b'a': b'\x01' * 32, b'b': b'\x02' * 32})
        self.manifest_commit({b'a': b'\x01' * 32, b'b': b'\x02' * 32,
                              b'c': b'\x03' * 32})
        # a genuinely alive reader parked at cursor 2 (it has paged past frames
        # 1 and 2). Its lease is owned by this live process (default lease id),
        # so prune_stale keeps it and gc can reclaim exactly the passed frames.
        reader = CatalogReader(self.repository_path)
        try:
            _b, cursor = reader.read_page(max_batches=2)
            assert cursor == 2
            assert self.catalog().gc() == 2
            remaining = set()
            from ..catalog import _frame_seq
            for name in self.frames():
                remaining.add(_frame_seq(name))
            assert remaining == {3}
            # the listing at the surviving position still includes all
            # archives, because the bootstrap snapshot was advanced to cursor 2
            assert catalog_archives_at(self.repository_path, 3) == {
                b'a': b'\x01' * 32, b'b': b'\x02' * 32, b'c': b'\x03' * 32}
            # resuming at the gc boundary still works
            cont = CatalogReader(self.repository_path, after_sequence=2)
            try:
                batches, next_cursor = cont.read_page()
            finally:
                cont.close()
            assert [b['sequence'] for b in batches] == [3]
            assert next_cursor == 3
        finally:
            reader.close()
        # a GC'd position is rejected cleanly rather than misreported
        with self.assert_raises(BadCursor):
            catalog_archives_at(self.repository_path, 1)


class CatalogOnlineReclaimTests(CatalogTestCaseBase):

    def test_online_reclaim_frees_deleted_data_while_catalog_reader_open(self):
        # chunk-level analogue of the deleted-archive scenario: put a big
        # exclusively referenced object, commit, then delete it. The catalog
        # keeps the directory record; online reclamation must still return the
        # bytes even while a catalog reader is holding a catalog lease.
        # 96 KiB keeps the test fast; the mechanics are identical to the
        # 96 MiB case because both are one exclusively referenced chunk.
        payload = os.urandom(96 * 1024)
        self.writer.put(H(7), payload)
        self.writer.commit(compact=False)
        # the archive addition and its later removal, as manifest transactions
        self.manifest_commit({b'a': b'\x01' * 32})
        self.manifest_commit({})
        # delete the backing chunk in a storage-only (manifest-less) transaction
        self.writer.delete(H(7))
        self.writer.commit(compact=False)
        self.writer.close()

        reader = CatalogReader(self.repository_path)
        try:
            # the catalog still carries both the addition and the removal
            batches, _ = reader.read_page()
            flat_added = [x for b in batches for x in b['added']]
            flat_removed = [x for b in batches for x in b['removed']]
            assert ('a', bin_hex(b'\x01' * 32)) in flat_added
            assert ('a', bin_hex(b'\x01' * 32)) in flat_removed

            def repo_size():
                total = 0
                for root, dirs, files in os.walk(self.repository_path):
                    for name in files:
                        try:
                            total += os.path.getsize(os.path.join(root, name))
                        except OSError:
                            pass
                return total

            before = repo_size()
            # the compactor must not take a repository reader lease itself;
            # catalog leases intentionally do not pin repository data, so with
            # only a CatalogReader active the space must be returned now.
            # A distinct lock id keeps its roster entry independent.
            host, pid, tid = get_process_id()
            compactor = self.open(exclusive=False, use_reader_lease=False,
                                  lock_id=(host, pid + 500, tid))
            compactor.open(compactor.path, exclusive=False, lock_wait=10)
            try:
                summary = online_reclaim(compactor, threshold=0.0)
            finally:
                compactor.close()
            after = repo_size()
            # reclamation ran and returned space despite the open catalog lease
            assert summary['compacted'] > 0 or summary['deleted'] > 0
            assert after < before
            # the catalog reader can still read the addition and removal
            again = CatalogReader(self.repository_path)
            try:
                batches2, _ = again.read_page()
            finally:
                again.close()
            flat_removed2 = [x for b in batches2 for x in b['removed']]
            assert ('a', bin_hex(b'\x01' * 32)) in flat_removed2
        finally:
            reader.close()
        # reopen the writer so tearDown can close it cleanly
        self.writer = self.open(exclusive=True)
        self.writer.open(self.writer.path, exclusive=True, lock_wait=10)
