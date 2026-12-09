"""
Resumable catalog commit log for local repositories.

The repository manifest only exposes the *current* set of archives. An archive
that is created and deleted between two observations leaves no trace there:
even if a new archive with the same name is created afterwards, a plain
``borg list`` cannot tell that an earlier restore point briefly existed.

This module maintains an append-only *catalog log* alongside the repository.
Every repository transaction that changes the manifest gets one immutable
record (a *batch*) describing the archive names and archive ids that were
added or removed by that exact transaction, in repository commit order. The
log is resumable: an auditor opens a read transaction at some position, can
page through it at arbitrary speed with snapshot isolation pinned to the
point in time the read was opened, and uses the position returned with the
last page to continue later.

Storage layout (all inside ``<repo>/catalog/``)::

    catalog/
      frames/0000000000000001.msgpack   immutable, one committed batch each
      snapshots/current.msgpack         bootstrap snapshot (name -> archive id)
      leases/<host>.<pid>-<thread>      catalog read leases (see CatalogLease)

Design properties
-----------------

* A frame is written and fsynced *before* the repository commit it describes
  becomes durable; the commit itself never depends on catalog state. A crash
  can therefore leave at most frames that do not have a matching committed
  segment, and :meth:`Catalog.reconcile` discards exactly those. The
  surviving catalog always describes the same committed history as the
  repository index.
* Frames are immutable and never rewritten. A partially written frame only
  exists as a temporary file (``*.tmp``), which is removed on the next open;
  a committed frame can therefore never be observed half written and a batch
  is never split across pages.
* Compaction (offline or the online reclamation in :mod:`borg.online`) only
  rewrites data segments; it never changes the manifest, so no catalog frames
  are produced for it and storage-only changes stay out of the log.
* The catalog stores only names and ids - a few hundred bytes per backup.
  Reclaiming the data segments of a deleted archive (including multi-megabyte
  payloads) is therefore never blocked by catalog readers: catalog leases pin
  catalog frames only, never repository data.
"""

import json
import os
import re

import msgpack

from .helpers.parseformat import bin_to_hex
from .logger import create_logger
from .platform import SaveFile, sync_dir, get_process_id, process_alive

logger = create_logger(__name__)

CATALOG_DIR = 'catalog'
FRAMES_DIR = 'frames'
SNAPSHOTS_DIR = 'snapshots'
LEASES_DIR = 'leases'
SNAPSHOT_NAME = 'current.msgpack'
FRAME_SUFFIX = '.msgpack'
TMP_SUFFIX = '.tmp'
CATALOG_FORMAT = 1

# frame filename: zero padded 64 bit sequence number
_FRAME_NAME_RE = re.compile(r'^(?P<seq>\d{20})' + re.escape(FRAME_SUFFIX) + r'$')
# lease filename convention mirrors borg.online.ReaderLease
_LEASE_NAME_RE = re.compile(r'^(?P<host>.+)\.(?P<pid>\d+)-(?P<thread>\d+)$')


class CatalogError(Exception):
    """Base class for catalog errors."""


class BadCursor(CatalogError):
    """A resume position does not match any committed catalog frame."""


def _frame_path(base, seq):
    return os.path.join(base, FRAMES_DIR, '%020d%s' % (seq, FRAME_SUFFIX))


def _snapshot_path(base):
    return os.path.join(base, SNAPSHOTS_DIR, SNAPSHOT_NAME)


def _frame_seq(name):
    match = _FRAME_NAME_RE.match(name)
    return int(match.group('seq')) if match else None


def _pack_frame(frame):
    return msgpack.packb(frame, use_bin_type=True)


def _unpack_frame(data):
    frame = msgpack.unpackb(data, raw=False)
    if frame.get(b'format') != CATALOG_FORMAT:
        raise CatalogError('unknown catalog frame format %r' % frame.get(b'format'))
    return frame


class CatalogLease:
    """
    A lease held by a catalog read transaction.

    It records the high-water mark (newest frame at open time) and the
    reader's current cursor. As long as the owning process is alive, garbage
    collection must keep every frame with a sequence above that cursor: the
    reader still has to page through them. Catalog leases deliberately do
    **not** pin repository data segments: catalog readers only need the tiny
    catalog files, so online reclamation of archive payloads proceeds
    unimpeded.
    """

    def __init__(self, repo_path, lease_id=None):
        self.catalog_path = os.path.join(repo_path, CATALOG_DIR)
        self.leases_path = os.path.join(self.catalog_path, LEASES_DIR)
        self.id = lease_id or get_process_id()
        self.path = os.path.join(self.leases_path, self._filename(self.id))
        self.max_sequence = None
        self.cursor = 0

    @staticmethod
    def _filename(lease_id):
        host, pid, thread = lease_id
        safe_host = host.replace(os.sep, '_')
        return '%s.%d-%d' % (safe_host, pid, thread)

    @classmethod
    def all(cls, repo_path):
        leases_path = os.path.join(repo_path, CATALOG_DIR, LEASES_DIR)
        try:
            names = os.listdir(leases_path)
        except FileNotFoundError:
            return []
        result = []
        for name in names:
            match = _LEASE_NAME_RE.match(name)
            if not match:
                logger.warning('Ignoring malformed catalog lease file %s.', name)
                continue
            host, pid_str, thread_str = match.groups()
            result.append((host, int(pid_str), int(thread_str)))
        return result

    @classmethod
    def prune_stale(cls, repo_path):
        """Remove lease files whose owning process is no longer alive."""
        removed = 0
        for lease_id in cls.all(repo_path):
            if not process_alive(*lease_id):
                path = os.path.join(repo_path, CATALOG_DIR, LEASES_DIR,
                                    cls._filename(lease_id))
                try:
                    os.unlink(path)
                    removed += 1
                    logger.warning('Removed stale catalog lease %s.', path)
                except FileNotFoundError:
                    pass
        return removed

    @classmethod
    def min_cursor(cls, repo_path):
        """
        Smallest current cursor among alive leases, or None if there is no
        alive lease.

        Every frame with a sequence strictly greater than this cursor is still
        needed by at least one reader, so garbage collection may only remove
        frames at or below it. An unreadable but potentially alive lease is
        treated as a cursor of 0 (keep everything) rather than risking a frame
        the reader still needs.
        """
        cursors = list(cls._lease_values(repo_path, 'cursor'))
        return min(cursors) if cursors else None

    @classmethod
    def _lease_values(cls, repo_path, key):
        for lease_id in cls.all(repo_path):
            if not process_alive(*lease_id):
                continue
            path = os.path.join(repo_path, CATALOG_DIR, LEASES_DIR,
                                cls._filename(lease_id))
            try:
                with open(path) as fd:
                    data = json.load(fd)
            except (FileNotFoundError, ValueError):
                yield 0
                continue
            value = data.get(key)
            if value is None:
                yield 0
            else:
                yield int(value)

    def acquire(self, max_sequence, cursor=0):
        self.max_sequence = int(max_sequence)
        self.cursor = int(cursor)
        try:
            os.makedirs(self.leases_path, exist_ok=True)
            self._write()
            sync_dir(self.leases_path)
        except (PermissionError, OSError):
            # Read-only repository: no lease file can be persisted. Snapshot
            # isolation still holds (the high-water mark is fixed in memory);
            # only garbage-collection protection is unavailable, and a
            # read-only repository cannot run garbage collection anyway.
            self.path = None

    def update_cursor(self, cursor):
        self.cursor = int(cursor)
        if self.path is None:
            return  # read-only mode: lease was not persisted
        self._write()

    def _write(self):
        data = {'max_sequence': self.max_sequence, 'cursor': self.cursor}
        with SaveFile(self.path, binary=False) as fd:
            json.dump(data, fd)

    def release(self):
        if self.path is None:
            return  # read-only mode: nothing was persisted
        try:
            os.unlink(self.path)
        except FileNotFoundError:
            pass


class Catalog:
    """
    Write side and maintenance of the catalog log.

    A single instance is owned by each :class:`~borg.repository.Repository`
    and participates in its transaction lifecycle:

    * :meth:`begin_transaction` loads the committed bootstrap snapshot;
    * :meth:`record_manifest_commit` (called while the repository commit is
      being finalized, before its index/hints become durable) appends a frame
      describing the manifest change and refreshes the bootstrap snapshot;
    * :meth:`discard_transaction` removes frames of a transaction that ended
      in rollback instead of commit;
    * :meth:`reconcile` is invoked when a repository is opened and makes the
      catalog match the committed transaction history after a crash.
    """

    def __init__(self, repository):
        self.repository = repository
        self.path = os.path.join(repository.path, CATALOG_DIR)
        self.frames_path = os.path.join(self.path, FRAMES_DIR)
        # snapshot and frame bookkeeping for the currently open transaction
        self._snapshot = None          # name(bytes) -> archive id(bytes), committed state
        self._last_sequence = None
        self._txn_sequences = None     # frame sequences written in this txn
        self._txn_id = None

    # -- directory helpers --------------------------------------------------

    def ensure_dirs(self):
        os.makedirs(self.frames_path, exist_ok=True)
        os.makedirs(os.path.join(self.path, SNAPSHOTS_DIR), exist_ok=True)
        os.makedirs(os.path.join(self.path, LEASES_DIR), exist_ok=True)
        sync_dir(self.path)

    def _committed_sequences(self):
        try:
            names = os.listdir(self.frames_path)
        except FileNotFoundError:
            return []
        return sorted(s for s in (_frame_seq(n) for n in names) if s is not None)

    def _load_snapshot(self):
        try:
            with open(_snapshot_path(self.path), 'rb') as fd:
                data = msgpack.unpack(fd, raw=False)
        except FileNotFoundError:
            return None
        if data.get(b'format') != CATALOG_FORMAT:
            raise CatalogError('unknown catalog snapshot format')
        return {bytes(k): bytes(v) for k, v in data[b'archives'].items()}

    def _save_snapshot(self, archives, sequence, transaction_id):
        payload = {
            b'format': CATALOG_FORMAT,
            b'sequence': int(sequence),
            b'transaction_id': int(transaction_id),
            b'archives': {bytes(k): bytes(v) for k, v in archives.items()},
        }
        target = _snapshot_path(self.path)
        with SaveFile(target + '.tmp', binary=True) as fd:
            msgpack.pack(payload, fd, use_bin_type=True)
        os.replace(target + '.tmp', target)
        sync_dir(os.path.dirname(target))

    # -- transaction lifecycle ---------------------------------------------

    def begin_transaction(self):
        """Load committed catalog state at the start of a write transaction."""
        self.ensure_dirs()
        self._remove_tmp_files()
        self._snapshot = self._load_snapshot()
        if self._snapshot is None:
            # repository may already hold history that predates the catalog;
            # start from an empty snapshot, the first manifest change anchors it
            self._snapshot = {}
            self._last_sequence = 0
        else:
            sequences = self._committed_sequences()
            self._last_sequence = sequences[-1] if sequences else 0
        self._txn_sequences = []
        self._txn_id = None

    def discard_transaction(self):
        """Drop frames produced by a transaction that is rolled back."""
        if not self._txn_sequences:
            self._reset_txn_state()
            return
        for seq in self._txn_sequences:
            try:
                os.unlink(_frame_path(self.path, seq))
            except FileNotFoundError:
                pass
        sync_dir(self.frames_path)
        logger.debug('Catalog discarded %d frame(s) of rolled back transaction.',
                     len(self._txn_sequences))
        self._reset_txn_state()

    def _reset_txn_state(self):
        self._txn_sequences = None
        self._txn_id = None

    @staticmethod
    def _normalize(raw):
        """Normalize a manifest raw archive mapping to name(bytes) -> id(bytes).

        Manifest values are ``{b'id': ..., b'time': ...}`` dicts; already
        normalized mappings (plain id values) are accepted as well.
        """
        result = {}
        for name, value in (raw or {}).items():
            name = bytes(name)
            if isinstance(value, dict):
                value = value[b'id']
            result[name] = bytes(value)
        return result

    def record_manifest_commit(self, old_archives, new_archives, transaction_id):
        """
        Append one immutable frame for a manifest-changing commit.

        ``old_archives`` / ``new_archives`` are manifest raw archive mappings
        (encoded archive name bytes to ``{b'id', b'time'}`` dicts). A
        same-name delete followed by a recreate produces both a removal of the
        old id and an addition of the new id in the same batch, because ids
        are compared, not just names.

        Returns the frame sequence, or None when nothing changed.
        """
        old = self._normalize(old_archives)
        new = self._normalize(new_archives)
        added = sorted((name, new[name]) for name in new
                       if name not in old or old[name] != new[name])
        removed = sorted((name, old[name]) for name in old
                         if name not in new or old[name] != new[name])
        if not added and not removed:
            return None

        self.ensure_dirs()
        sequence = self._last_sequence + 1
        frame = {
            b'format': CATALOG_FORMAT,
            b'sequence': sequence,
            b'transaction_id': int(transaction_id),
            b'added': [[name, aid] for name, aid in added],
            b'removed': [[name, aid] for name, aid in removed],
        }
        target = _frame_path(self.path, sequence)
        # Write to a temp file, fsync, then atomically rename: a frame is only
        # ever visible whole. The rename + directory fsync happens *before* the
        # repository commit is made durable (caller ordering), so a committed
        # repository state always has its catalog frame on disk.
        with SaveFile(target + TMP_SUFFIX, binary=True) as fd:
            fd.write(_pack_frame(frame))
        os.replace(target + TMP_SUFFIX, target)
        sync_dir(self.frames_path)

        self._save_snapshot(new, sequence, transaction_id)
        self._last_sequence = sequence
        self._snapshot = dict(new)
        self._txn_sequences.append(sequence)
        self._txn_id = transaction_id
        return sequence

    def snapshot(self):
        """Committed name -> id mapping at the current catalog position."""
        if self._snapshot is None:
            self.begin_transaction()
        return dict(self._snapshot)

    # -- crash recovery -----------------------------------------------------

    def _remove_tmp_files(self):
        for directory in (self.frames_path, os.path.join(self.path, SNAPSHOTS_DIR)):
            try:
                names = os.listdir(directory)
            except FileNotFoundError:
                continue
            for name in names:
                if name.endswith(TMP_SUFFIX):
                    try:
                        os.unlink(os.path.join(directory, name))
                    except FileNotFoundError:
                        pass

    def reconcile(self, committed_transaction_id):
        """
        Make the catalog match the committed repository history.

        After a crash the repository's own cleanup has already discarded
        uncommitted segments. A frame whose transaction id is greater than the
        last committed transaction cannot have a durable commit behind it, so
        it is an uncommitted leftover and gets removed. Frames are immutable
        once committed, so everything that stays is untouched.
        """
        self.ensure_dirs()
        self._remove_tmp_files()
        removed = 0
        for seq in self._committed_sequences():
            frame = _unpack_frame(open(_frame_path(self.path, seq), 'rb').read())
            if frame[b'transaction_id'] > committed_transaction_id:
                os.unlink(_frame_path(self.path, seq))
                removed += 1
        if removed:
            sync_dir(self.frames_path)
            logger.info('Catalog removed %d uncommitted frame(s) after crash.', removed)
        # A snapshot can only be ahead of the surviving frames when its atomic
        # rename landed but the frame's did not (or the frame was an uncommitted
        # leftover). Rebuild it deterministically by replaying the surviving
        # frames, so the bootstrap state always matches frame history.
        self._rebuild_snapshot(committed_transaction_id)
        self._snapshot = self._load_snapshot()
        sequences = self._committed_sequences()
        self._last_sequence = sequences[-1] if sequences else 0
        self._txn_sequences = []
        self._txn_id = None
        return removed

    def _rebuild_snapshot(self, transaction_id):
        # Frames below an old snapshot may have been garbage collected once all
        # readers had paged past them; in that case continue replay from the
        # archives the surviving snapshot already covers instead of starting
        # from an empty mapping.
        existing = self._load_snapshot()
        if existing is not None:
            with open(_snapshot_path(self.path), 'rb') as fd:
                existing_data = msgpack.unpack(fd, raw=False)
            existing_seq = int(existing_data[b'sequence'])
            snapshot = {bytes(k): bytes(v) for k, v in existing.items()}
        else:
            existing_seq = 0
            snapshot = {}
        last_sequence = existing_seq
        for seq in self._committed_sequences():
            if seq <= existing_seq:
                continue
            frame = _unpack_frame(open(_frame_path(self.path, seq), 'rb').read())
            for name, aid in frame[b'removed']:
                # only remove when the id still matches; replay is id based so
                # same-name recreate cycles stay correct
                if snapshot.get(bytes(name)) == bytes(aid):
                    snapshot.pop(bytes(name), None)
            for name, aid in frame[b'added']:
                snapshot[bytes(name)] = bytes(aid)
            last_sequence = seq
        self._save_snapshot(snapshot, last_sequence, transaction_id)

    # -- garbage collection -------------------------------------------------

    def gc(self):
        """
        Remove frames no alive catalog reader can need anymore.

        A frame may be deleted only when every alive reader has already paged
        past it (its sequence is at or below the minimum lease cursor). With
        no alive lease nothing is deleted by default - the catalog is a
        durable audit trail, and the bootstrap snapshot alone cannot replace
        the frame history. Frames are tiny (names and ids only), while the
        potentially huge archive payloads live in repository segments that
        catalog readers never pin; keeping old frames therefore costs no
        reclaimed backup space. Returns the number of deleted frames.
        """
        CatalogLease.prune_stale(self.repository.path)
        min_cursor = CatalogLease.min_cursor(self.repository.path)
        if min_cursor is None or min_cursor <= 0:
            return 0
        # Advance the bootstrap snapshot to min_cursor first, so no gap opens
        # between the state the snapshot covers and the frames that survive.
        with open(_snapshot_path(self.path), 'rb') as fd:
            snapshot_data = msgpack.unpack(fd, raw=False)
        snapshot_seq = int(snapshot_data[b'sequence'])
        if min_cursor > snapshot_seq:
            snapshot = {bytes(k): bytes(v)
                        for k, v in snapshot_data[b'archives'].items()}
            for seq in self._committed_sequences():
                if seq <= snapshot_seq:
                    continue
                if seq > min_cursor:
                    break
                frame = _unpack_frame(
                    open(_frame_path(self.path, seq), 'rb').read())
                for name, aid in frame[b'removed']:
                    if snapshot.get(bytes(name)) == bytes(aid):
                        snapshot.pop(bytes(name), None)
                for name, aid in frame[b'added']:
                    snapshot[bytes(name)] = bytes(aid)
                snapshot_seq = seq
            if snapshot_seq != int(snapshot_data[b'sequence']):
                self._save_snapshot(snapshot, snapshot_seq,
                                    frame[b'transaction_id'])
        deleted = 0
        for seq in self._committed_sequences():
            if seq <= min_cursor:
                os.unlink(_frame_path(self.path, seq))
                deleted += 1
        if deleted:
            sync_dir(self.frames_path)
            logger.info('Catalog garbage collection removed %d frame(s).', deleted)
        return deleted

    # -- read side ----------------------------------------------------------

    def latest_sequence(self):
        sequences = self._committed_sequences()
        return sequences[-1] if sequences else 0

    def open_reader(self, after_sequence=0, lease_id=None):
        """
        Open a resumable, snapshot-isolated catalog read transaction.

        The reader's high-water mark is fixed to the newest committed frame at
        open time, so later backups/deletes/compaction cannot change what this
        read can observe. ``after_sequence`` is a resume position returned by a
        previous read (0 starts at the beginning). A catalog lease keeps the
        frames of the window reachable until the reader is closed.
        """
        return CatalogReader(self.repository.path, after_sequence=after_sequence,
                             lease_id=lease_id)


class CatalogReader:
    """
    Snapshot-isolated, resumable reader over catalog frames.

    A reader opens against an immutable high-water mark. :meth:`read_page`
    returns whole frames (a batch is never split) and a cursor to resume with.
    The reader holds a :class:`CatalogLease` for its whole lifetime and only
    touches catalog files, so it neither blocks nor is blocked by repository
    writers or online compaction.
    """

    def __init__(self, repo_path, after_sequence=0, lease_id=None):
        self.repo_path = repo_path
        self.path = os.path.join(repo_path, CATALOG_DIR)
        self.frames_path = os.path.join(self.path, FRAMES_DIR)
        self.cursor = int(after_sequence)
        if self.cursor < 0:
            raise BadCursor('cursor must be >= 0')
        self.high_water = latest_sequence(repo_path)
        if self.cursor > self.high_water:
            raise BadCursor(
                'cursor %d is beyond the newest catalog frame %d' %
                (self.cursor, self.high_water))
        self.lease = CatalogLease(repo_path, lease_id=lease_id)
        self.lease.acquire(self.high_water, cursor=self.cursor)
        self.closed = False
        self._prune_tmp_files()

    def _prune_tmp_files(self):
        # A *.tmp frame never reached its atomic rename and therefore belongs
        # to no committed transaction. Remove any leftovers (e.g. after a hard
        # crash) so they can neither be read nor accumulate on disk. On a
        # read-only repository the unlink is not permitted; such files are
        # invisible to reads anyway (only committed frame names are scanned),
        # so the cleanup is best effort.
        for directory in (self.frames_path,
                          os.path.join(self.path, SNAPSHOTS_DIR)):
            try:
                names = os.listdir(directory)
            except FileNotFoundError:
                continue
            for name in names:
                if name.endswith(TMP_SUFFIX):
                    try:
                        os.unlink(os.path.join(directory, name))
                    except (FileNotFoundError, PermissionError):
                        pass

    def _frame_sequences(self):
        try:
            names = os.listdir(self.frames_path)
        except FileNotFoundError:
            return []
        return sorted(s for s in (_frame_seq(n) for n in names) if s is not None)

    def read_page(self, max_batches=None):
        """
        Return ``(batches, next_cursor)`` for frames after the current cursor.

        Each batch is the dict stored in its frame::

            {
              'sequence': int,
              'transaction_id': int,
              'added':   [(archive_name_str, archive_id_hex), ...],
              'removed': [(archive_name_str, archive_id_hex), ...],
            }

        Batches are returned in repository commit order; at most
        ``max_batches`` whole batches are returned (None = everything up to
        the open-time high-water mark). The returned ``next_cursor`` is the
        resume position for the following page and is valid even when the page
        is empty.
        """
        if self.closed:
            raise CatalogError('catalog reader is closed')
        if max_batches is not None and max_batches < 1:
            raise ValueError('max_batches must be >= 1 or None')
        batches = []
        next_cursor = self.cursor
        for seq in self._frame_sequences():
            if seq <= self.cursor:
                continue
            if seq > self.high_water:
                # frames committed after this reader opened: invisible to it,
                # but still on disk for newer readers
                break
            frame = _unpack_frame(open(_frame_path(self.path, seq), 'rb').read())
            batches.append({
                'sequence': frame[b'sequence'],
                'transaction_id': frame[b'transaction_id'],
                'added': [(name.decode('utf-8', 'surrogateescape'),
                           bin_to_hex(aid)) for name, aid in frame[b'added']],
                'removed': [(name.decode('utf-8', 'surrogateescape'),
                             bin_to_hex(aid)) for name, aid in frame[b'removed']],
            })
            next_cursor = seq
            if max_batches is not None and len(batches) >= max_batches:
                break
        self.cursor = next_cursor
        # Publish the new resume position so catalog gc can see how far this
        # reader has paged even while the read transaction stays open.
        self.lease.update_cursor(self.cursor)
        return batches, next_cursor

    def exhausted(self):
        """True when every frame up to the open-time high-water mark is read."""
        return self.cursor >= self.high_water

    def close(self):
        if not self.closed:
            self.lease.release()
            self.closed = True

    def __enter__(self):
        return self

    def __exit__(self, exc_type, exc_val, exc_tb):
        self.close()

    def __del__(self):
        # best effort: explicit close()/context manager is the normal path
        try:
            self.close()
        except Exception:
            pass


def latest_sequence(repo_path):
    """Newest committed catalog frame sequence in ``repo_path`` (0 if none)."""
    frames_path = os.path.join(repo_path, CATALOG_DIR, FRAMES_DIR)
    try:
        names = os.listdir(frames_path)
    except FileNotFoundError:
        return 0
    sequences = [s for s in (_frame_seq(n) for n in names) if s is not None]
    return max(sequences) if sequences else 0


def catalog_archives_at(repo_path, sequence):
    """
    Return the catalog's name(bytes) -> id(bytes) archive mapping as it was
    committed at frame ``sequence`` (0 means the empty bootstrap state).

    This is the auditable archive listing that goes with a resume position:
    a reader paging up to ``sequence`` sees exactly these archives.

    Reconstruction prefers the surviving frame history (so any point that has
    not been garbage collected is answerable even though the bootstrap snapshot
    has since advanced). Only when the frames leading up to ``sequence`` have
    been garbage collected do we fall back to the snapshot, which garbage
    collection keeps at the oldest frame it still retains. A point older than
    that snapshot is unrecoverable and raises :class:`BadCursor`.
    """
    base = os.path.join(repo_path, CATALOG_DIR)
    if sequence < 0:
        raise BadCursor('sequence must be >= 0')
    available = _committed_sequences_for(base)
    if not available:
        if sequence == 0:
            return {}
        raise BadCursor('sequence %d does not exist' % sequence)
    if sequence > available[-1]:
        raise BadCursor('sequence %d is beyond the newest catalog frame %d'
                        % (sequence, available[-1]))

    # Fast, fully reconstructable path: every frame up to ``sequence`` is
    # still on disk (the common case before any garbage collection).
    if sequence == 0 or available[0] == 1:
        snapshot = {}
        upto = 0
        for seq in available:
            if seq > sequence:
                break
            frame = _unpack_frame(open(_frame_path(base, seq), 'rb').read())
            for name, aid in frame[b'removed']:
                if snapshot.get(bytes(name)) == bytes(aid):
                    snapshot.pop(bytes(name), None)
            for name, aid in frame[b'added']:
                snapshot[bytes(name)] = bytes(aid)
            upto = seq
        if upto == sequence:
            return snapshot

    # Some frames were garbage collected. The snapshot records the mapping at
    # the oldest retained point; continue replay from there.
    try:
        with open(_snapshot_path(base), 'rb') as fd:
            data = msgpack.unpack(fd, raw=False)
        snapshot_seq = int(data[b'sequence'])
        snapshot = {bytes(k): bytes(v) for k, v in data[b'archives'].items()}
    except FileNotFoundError:
        snapshot_seq, snapshot = 0, {}
    if sequence < snapshot_seq:
        raise BadCursor('sequence %d is no longer reconstructable (its frames '
                        'were garbage collected)' % sequence)
    for seq in available:
        if seq <= snapshot_seq or seq > sequence:
            continue
        frame = _unpack_frame(open(_frame_path(base, seq), 'rb').read())
        for name, aid in frame[b'removed']:
            if snapshot.get(bytes(name)) == bytes(aid):
                snapshot.pop(bytes(name), None)
        for name, aid in frame[b'added']:
            snapshot[bytes(name)] = bytes(aid)
    return snapshot


def _committed_sequences_for(base):
    frames_path = os.path.join(base, FRAMES_DIR)
    try:
        names = os.listdir(frames_path)
    except FileNotFoundError:
        return []
    return sorted(s for s in (_frame_seq(n) for n in names) if s is not None)
