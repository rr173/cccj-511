"""
End-to-end tests for the resumable catalog commit log (``borg catalog``).

These drive the real command line against a local repokey repository and
cover the auditable, externally visible behavior:

* a backup created and deleted between two listings is still fully visible in
  the catalog (its addition and removal), including a later same-name recreate
  showing the old-id removal and new-id addition as separate records;
* the catalog and ``borg list`` agree, and a position carries its committed
  archive name/id listing (``--archives-at``);
* reads are resumable via the returned position and snapshot isolated;
* compaction creates no catalog batches;
* online reclamation returns the space of a deleted archive's exclusively
  owned payload while slow catalog readers are still open, yet the catalog
  keeps the addition/removal records and surviving archives still extract;
* a crash leaving an uncommitted tail does not expose the uncommitted change
  and previously confirmed batches remain readable at the old position.
"""

import json
import os

from .archiver import ArchiverTestCaseBase, changedir
from ..repository import Repository
from ..catalog import CatalogReader, latest_sequence


class CatalogArchiverTestCase(ArchiverTestCaseBase):

    def catalog_json(self, *args):
        output = self.cmd('catalog', *args, self.repository_location)
        return json.loads(output)

    def test_catalog_records_lifecycle_invisible_to_plain_list(self):
        self.cmd('init', '--encryption=repokey', self.repository_location)
        # empty log: start position is zero and a read returns nothing
        assert self.cmd('catalog', '--position', self.repository_location).strip() == '0'
        first_page = self.catalog_json()
        assert first_page['batches'] == [] and first_page['next'] == 0

        self.create_regular_file('file1', size=1024)
        self.cmd('create', self.repository_location + '::evanescent', 'input')
        # the archive is created and removed again; a plain listing can never
        # show it, but the catalog must retain both records
        self.cmd('delete', self.repository_location + '::evanescent')
        # a fresh same-name archive (necessarily a new id)
        self.create_regular_file('file2', size=1024)
        self.cmd('create', self.repository_location + '::evanescent', 'input')

        page = self.catalog_json()
        additions = [entry for batch in page['batches'] for entry in batch['added']]
        removals = [entry for batch in page['batches'] for entry in batch['removed']]
        ev_add = [i['id'] for i in additions if i['name'] == 'evanescent']
        ev_rem = [i['id'] for i in removals if i['name'] == 'evanescent']
        # two additions (the short-lived one and the recreate) and one removal
        assert len(ev_add) == 2 and len(ev_rem) == 1
        # the removed id is the first archive's id, distinct from the new one
        assert ev_rem[0] == ev_add[0] and ev_add[1] != ev_add[0]
        # batches stay whole and ordered by repository commit
        assert [b['sequence'] for b in page['batches']] == list(range(1, 4))

    def test_catalog_agrees_with_listing_and_archives_at(self):
        self.cmd('init', '--encryption=repokey', self.repository_location)
        self.create_regular_file('file1', size=1024)
        self.cmd('create', self.repository_location + '::a1', 'input')
        self.cmd('create', self.repository_location + '::a2', 'input')
        page = self.catalog_json()
        position = page['next']
        listing = {line.split()[0] for line in
                   self.cmd('list', '--short', self.repository_location).splitlines()}
        assert listing == {'a1', 'a2'}
        at = self.cmd('catalog', '--archives-at', str(position),
                      self.repository_location)
        at_names = {line.split(None, 1)[1] for line in at.splitlines()}
        assert at_names == {'a1', 'a2'}
        # the ids reported by the catalog match the ids reported by borg list
        listed_ids = {}
        for line in self.cmd('list', self.repository_location).splitlines():
            name, _rest = line.split(None, 1)
            listed_ids[name] = line.split('[')[1].rstrip(']')
        at_ids = {line.split(None, 1)[1].split()[0]: line.split()[0]
                  for line in at.splitlines()}
        for name in ('a1', 'a2'):
            assert at_ids[name] == listed_ids[name]

    def test_resume_and_pagination_keep_batches_whole(self):
        self.cmd('init', '--encryption=repokey', self.repository_location)
        self.create_regular_file('file1', size=1024)
        for name in ('a1', 'a2', 'a3'):
            self.cmd('create', self.repository_location + '::' + name, 'input')
        seen = []
        cursor = 0
        for _ in range(10):
            page = self.catalog_json('--after', str(cursor), '--limit', '1')
            assert len(page['batches']) <= 1  # a batch is never split
            if not page['batches']:
                break
            seen.extend(page['batches'])
            cursor = page['next']
        assert [b['sequence'] for b in seen] == [1, 2, 3]
        # resuming at the final position yields an empty page
        tail = self.catalog_json('--after', str(cursor))
        assert tail['batches'] == [] and tail['exhausted'] is True

    def test_snapshot_isolation_across_two_auditors(self):
        self.cmd('init', '--encryption=repokey', self.repository_location)
        self.create_regular_file('file1', size=1024)
        self.cmd('create', self.repository_location + '::a1', 'input')
        # first auditor opens while only a1 exists
        first = CatalogReader(self.repository_path)
        try:
            self.cmd('create', self.repository_location + '::a2', 'input')
            # second auditor opens later and must see both
            second = CatalogReader(self.repository_path)
            try:
                assert first.high_water == 1 and second.high_water == 2
                self.cmd('delete', self.repository_location + '::a1')
                b1, c1 = first.read_page()
                b2, c2 = second.read_page()
                assert [b['sequence'] for b in b1] == [1]
                assert [b['sequence'] for b in b2] == [1, 2]
            finally:
                second.close()
        finally:
            first.close()
        # using the first reader's final position, a new read continues with
        # whatever committed afterwards (the delete)
        cont = self.catalog_json('--after', str(c1))
        assert cont['batches'], 'later commits must become visible on reopen'
        assert all(b['sequence'] > c1 for b in cont['batches'])

    def test_compaction_creates_no_catalog_batches(self):
        self.cmd('init', '--encryption=repokey', self.repository_location)
        self.create_regular_file('file1', size=1024 * 64)
        self.cmd('create', self.repository_location + '::a1', 'input')
        self.create_regular_file('file1', size=1024 * 64, contents=b'Z' * 1024 * 64)
        self.cmd('create', self.repository_location + '::a2', 'input')
        self.cmd('delete', self.repository_location + '::a1')
        before = latest_sequence(self.repository_path)
        self.cmd('compact', '--threshold=1', self.repository_location)
        self.cmd('compact', '--online', '--threshold=1', self.repository_location)
        assert latest_sequence(self.repository_path) == before

    def _repo_allocated_bytes(self):
        # measure actually allocated blocks, so sparse/deduplicated objects are
        # counted once like the requirement demands; shared storage objects
        # therefore contribute only a single allocation
        total = 0
        for root, dirs, files in os.walk(self.repository_path):
            for name in files:
                st = os.stat(os.path.join(root, name))
                total += st.st_blocks * 512
        return total

    def test_online_reclaim_returns_space_while_catalog_reads_stay_open(self):
        # The headline space requirement: a just-deleted archive exclusively
        # owned a 96 MiB random-content file. Two auditors have not yet read
        # its addition/removal, yet online compaction must return >= 72 MiB,
        # measured by the allocated size of the repository plus this feature's
        # own on-machine files before vs after.
        self.cmd('init', '--encryption=repokey', self.repository_location)
        payload_path = os.path.join(self.input_path, 'big.bin')
        with open(payload_path, 'wb') as fd:
            fd.write(os.urandom(96 * 1024 * 1024))
        self.cmd('create', self.repository_location + '::big', 'input')
        self.cmd('delete', self.repository_location + '::big')

        # two auditors open before compaction and keep their reads unfinished
        auditor_a = CatalogReader(self.repository_path)
        auditor_b = CatalogReader(self.repository_path)
        try:
            before = self._repo_allocated_bytes()
            self.cmd('compact', '--online', '--threshold=1',
                     self.repository_location)
            after = self._repo_allocated_bytes()
            reclaimed = before - after
            assert reclaimed >= 72 * 1024 * 1024, reclaimed

            # both auditors can still read the addition and the removal
            for reader in (auditor_a, auditor_b):
                batches, _ = reader.read_page()
                names_added = [name for batch in batches
                               for name, _aid in batch['added']]
                names_removed = [name for batch in batches
                                 for name, _aid in batch['removed']]
                assert 'big' in names_added and 'big' in names_removed
        finally:
            auditor_a.close()
            auditor_b.close()

        # surviving backups still extract normally
        self.create_regular_file('keep.txt', contents=b'keep me')
        self.cmd('create', self.repository_location + '::keep', 'input')
        with changedir('output'):
            self.cmd('extract', self.repository_location + '::keep')
        assert open(os.path.join('output', 'input', 'keep.txt'), 'rb').read() == b'keep me'
        # the reclaimed archive's catalog records remain queryable
        page = self.catalog_json()
        removed = [entry['name'] for batch in page['batches']
                   for entry in batch['removed']]
        assert 'big' in removed

    def test_uncommitted_tail_does_not_appear_in_catalog(self):
        self.cmd('init', '--encryption=repokey', self.repository_location)
        self.create_regular_file('file1', size=1024)
        self.cmd('create', self.repository_location + '::committed', 'input')
        confirmed_position = latest_sequence(self.repository_path)
        assert confirmed_position >= 1

        # Simulate a hard crash with a partially written segment beyond the
        # last committed transaction, plus a stray partial catalog frame.
        repo = Repository(self.repository_path, exclusive=True)
        repo.open(repo.path, exclusive=True, lock_wait=10)
        try:
            latest = repo.io.get_latest_segment()
            crash_seg = repo.io.segment_filename(latest + 1)
            os.makedirs(os.path.dirname(crash_seg), exist_ok=True)
            with open(crash_seg, 'wb') as fd:
                fd.write(b'BORG_SEG' + b'partial-uncommitted-tail')
        finally:
            repo.close()
        frames_dir = os.path.join(self.repository_path, 'catalog', 'frames')
        with open(os.path.join(frames_dir, '99999999999999999999.tmp'), 'wb') as fd:
            fd.write(b'half-written frame')

        # reopening must recover: the confirmed batches stay readable and the
        # uncommitted tail never shows up
        reopened = CatalogReader(self.repository_path)
        try:
            batches, cursor = reopened.read_page()
        finally:
            reopened.close()
        assert cursor == confirmed_position
        assert all(b['sequence'] <= confirmed_position for b in batches)
        assert not any(n.endswith('.tmp') for n in os.listdir(frames_dir))
        # the repository remains fully usable for new commits
        self.cmd('create', self.repository_location + '::after_crash', 'input')
        page = self.catalog_json('--after', str(confirmed_position))
        names = [entry['name'] for batch in page['batches']
                 for entry in batch['added']]
        assert 'after_crash' in names
