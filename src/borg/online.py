"""
Online (non-blocking) repository space reclamation.

Normal ``borg compact`` (see Repository.compact_segments) needs an exclusive
repository lock for its whole runtime and it unlinks sparse segment files as
soon as their still-live data has been copied away. On a repository that is
permanently in use this makes space reclamation effectively impossible:

* other writers (backups/deletes) cannot commit while the exclusive lock is
  held and fail with a lock timeout;
* a long running extract (e.g. one whose output pipe is paused) pins the
  repository with a shared lock, so an exclusive lock cannot even be acquired;
* unlinking segment files would pull the data away from running readers.

This module implements *online* space reclamation with the unchanged on-disk
repository format. It is built on three ideas:

1. **Reader leases.** Every read-only repository open records a lease file in
   ``<repo>/online/leases/`` containing the transaction id the reader is
   pinned to (the committed state it sees). Lease files carry the host/pid of
   the owning process, so leases of dead processes are recognized as stale.

2. **Quarantine instead of unlink.** Segments that become fully obsolete
   while leases may still need them are not unlinked but atomically renamed to
   ``<repo>/online/quarantine/<segment>`` (see LoggedIO.delete_segment).
   Renaming within the repository keeps the inode (and therefore any already
   open file descriptors) alive; readers resolve quarantined segments through
   LoggedIO.segment_filename. The disk space of quarantined files is
   reclaimed once no lease needs them any more, i.e. after the in-flight
   extracts have finished. A second invocation of the online entry point
   performs that cleanup.

3. **Bounded micro-transactions.** The actual compaction work reuses the
   regular, crash proven segment compaction code. It is split into small
   transactions, each protected by an exclusive lock that is only held
   briefly. Between transactions the lock is downgraded to a shared lock, so
   concurrent backups and deletes can acquire the exclusive lock, run their
   own transactions and commit while reclamation is in progress. Neither
   operation has to wait for the other one to finish completely.

Crash safety relies entirely on the existing mechanisms: every state change of
the repository itself goes through the normal commit protocol (committed
segments plus index/hints), and reclamation state is only bookkeeping written
atomically *after* a successful commit. A crash therefore either leaves a
fully valid committed repository state (the last partial, uncommitted segment
write is discarded by the usual rollback/cleanup) or the previous one.
"""

import json
import os
import re
import time

from .helpers import Error, format_file_size
from .locking import Lock
from .logger import create_logger
from .platform import SaveFile, sync_dir
from .platform import get_process_id, process_alive

logger = create_logger(__name__)

# Lease files are named "<host>.<pid>-<thread>"; the host may itself contain
# dots, so the pid/thread suffix is anchored at the end of the name.
_LEASE_NAME_RE = re.compile(r'^(?P<host>.+)\.(?P<pid>\d+)-(?P<thread>\d+)$')

ONLINE_DIR = 'online'
LEASES_DIR = 'leases'
QUARANTINE_DIR = 'quarantine'
STATE_NAME = 'state'


class OnlineReclaimError(Error):
    """Online space reclamation failed: {}"""
    exit_mcode = 94


class ReaderLease:
    """
    A lease of a read-only repository user (extract/list/info/...).

    The lease records the transaction id of the committed repository state at
    the time the reader opened the repository. As long as the lease is alive,
    every segment with a number <= that transaction id must stay reachable:
    either at its normal place or inside the quarantine directory.
    """

    def __init__(self, online_path, lease_id=None):
        self.online_path = online_path
        self.leases_path = os.path.join(online_path, LEASES_DIR)
        self.id = lease_id or get_process_id()
        self.path = os.path.join(self.leases_path, self._filename(self.id))
        self.transaction_id = None

    @staticmethod
    def _filename(lease_id):
        host, pid, thread = lease_id
        safe_host = host.replace(os.sep, '_')
        return '%s.%d-%d' % (safe_host, pid, thread)

    @classmethod
    def all(cls, online_path):
        """Return the (host, pid, thread) ids of all lease files on disk."""
        leases_path = os.path.join(online_path, LEASES_DIR)
        try:
            names = os.listdir(leases_path)
        except FileNotFoundError:
            return []
        result = []
        for name in names:
            # File names are "<host>.<pid>-<thread>". The host itself may
            # contain dots (and an '@'), so match the pid/thread suffix from
            # the right rather than splitting on the first/last dot.
            match = _LEASE_NAME_RE.match(name)
            if not match:
                logger.warning('Ignoring malformed reader lease file %s.', name)
                continue
            host, pid_str, thread_str = match.groups()
            result.append((host, int(pid_str), int(thread_str)))
        return result

    @classmethod
    def prune_stale(cls, online_path):
        """Remove lease files whose owning process is no longer alive."""
        removed = 0
        for lease_id in cls.all(online_path):
            if not process_alive(*lease_id):
                path = os.path.join(online_path, LEASES_DIR, cls._filename(lease_id))
                try:
                    os.unlink(path)
                    removed += 1
                    logger.warning('Removed stale reader lease %s.', path)
                except FileNotFoundError:
                    pass
        return removed

    @classmethod
    def min_pinned_transaction(cls, online_path):
        """
        Return the smallest transaction id still pinned by an alive lease, or
        None if no alive lease exists.

        The minimum is the oldest snapshot any reader may still need. Keeping
        every segment up to (and including) the minimum pin is the
        conservative choice and can never invalidate a reader snapshot. An
        unreadable/corrupt lease is treated as pinning everything (return
        value 0) rather than risking data loss.
        """
        pinned = list(cls._pinned_transactions(online_path))
        return min(pinned) if pinned else None

    @classmethod
    def max_pinned_transaction(cls, online_path):
        """
        Return the largest transaction id still pinned by an alive lease, or
        None if no alive lease exists.

        A quarantined segment may only be unlinked once its number is above
        every reader's snapshot: the maximum pin is the newest snapshot that
        could still reference it. An unreadable/corrupt lease pins everything
        (return value 0 means no segment is safe to unlink).
        """
        pinned = list(cls._pinned_transactions(online_path))
        return max(pinned) if pinned else None

    @classmethod
    def _pinned_transactions(cls, online_path):
        for lease_id in cls.all(online_path):
            if not process_alive(*lease_id):
                continue
            path = os.path.join(online_path, LEASES_DIR, cls._filename(lease_id))
            try:
                with open(path) as fd:
                    data = json.load(fd)
            except (FileNotFoundError, ValueError):
                # Treat an unreadable but potentially alive lease as pinning
                # everything rather than risking to delete data it needs.
                yield 0
                continue
            transaction_id = data.get('transaction_id')
            if transaction_id is None:
                yield 0
            else:
                yield transaction_id

    def acquire(self, transaction_id):
        os.makedirs(self.leases_path, exist_ok=True)
        self.transaction_id = transaction_id
        self._write()
        sync_dir(self.leases_path)

    def _write(self):
        data = {'transaction_id': self.transaction_id}
        with SaveFile(self.path, binary=False) as fd:
            json.dump(data, fd)

    def refresh(self, transaction_id):
        """Update the pinned transaction id while keeping the same lease."""
        self.transaction_id = transaction_id
        self._write()

    def release(self):
        try:
            os.unlink(self.path)
        except FileNotFoundError:
            pass


class OnlineCompactor:
    """
    Runs online space reclamation against a local :class:`Repository`.

    Reclamation work is performed in bounded micro-transactions. For each step
    the compactor takes a *cooperative* exclusive lock: it serializes against
    normal writers and other compactors via the exclusive mutex, but it does
    not require shared readers (e.g. a paused extract) to leave. Reader safety
    is guaranteed by reader leases and segment quarantine instead. Between
    micro-transactions the lock is released completely, giving concurrent
    backups and deletes their chance to commit.
    """

    def __init__(self, repository, threshold=0.1, max_segments_per_step=1,
                 yield_seconds=0.05):
        self.repository = repository
        self.threshold = threshold
        # each micro-transaction handles at most this many segments, keeping
        # the exclusive lock hold time bounded.
        self.max_segments_per_step = max_segments_per_step
        self.yield_seconds = yield_seconds
        self.path = os.path.join(repository.path, ONLINE_DIR)
        self.leases_path = os.path.join(self.path, LEASES_DIR)
        self.quarantine_path = os.path.join(self.path, QUARANTINE_DIR)
        self.state_path = os.path.join(self.path, STATE_NAME)
        self._lock_wait = repository.lock_wait
        self._lock_path = os.path.join(repository.path, 'lock')

    # -- locking helpers ----------------------------------------------------

    def _acquire_shared(self):
        self.repository.lock = Lock(self._lock_path, exclusive=False,
                                    timeout=self._lock_wait).acquire()

    def _acquire_cooperative_exclusive(self):
        """
        Acquire the exclusive mutex while tolerating active shared readers.

        This blocks only on the directory mutex (other writers/compactors),
        never on readers, so reclamation can proceed while extracts are paused.
        """
        lock = Lock(self._lock_path, exclusive=False,
                    timeout=self._lock_wait).acquire()
        lock.acquire_cooperative_exclusive()
        self.repository.lock = lock

    def _release_lock(self):
        lock = self.repository.lock
        if lock is not None:
            lock.release()
            self.repository.lock = None

    # -- public entry point -------------------------------------------------

    def run(self):
        """
        Perform one online reclamation pass.

        Returns a summary dict with the number of segments compacted,
        quarantined and finally deleted plus the approximated reclaimed bytes.

        The repository lock is only held in short slices: quarantine cleanup
        and each compaction micro-transaction acquire it themselves and
        release it again afterwards, so independent backups, deletes and
        extracts can make progress concurrently.
        """
        if self.repository.append_only:
            raise OnlineReclaimError('repository is in append-only mode')
        os.makedirs(self.quarantine_path, exist_ok=True)
        summary = {'compacted': 0, 'quarantined': 0, 'deleted': 0,
                   'reclaimed_bytes': 0, 'skipped_steps': 0}
        # First give back everything whose protecting leases have expired.
        # A shared lock suffices: the lease check already guarantees that no
        # alive reader (which would hold a shared lock itself) can need these
        # segments, so a paused extract does not block this cleanup.
        self._with_shared(self._cleanup_quarantine, summary)
        state = self._load_state()
        candidates = self._with_shared(self._collect_candidates)
        if not candidates:
            logger.info('Online reclamation: no segments eligible for compaction.')
        else:
            self._reclaim(candidates, state, summary)
        self._finish(state, summary)
        return summary

    # -- lock-scoped helpers ------------------------------------------------

    def _with_shared(self, func, *args):
        """Run *func* while holding a shared repository lock."""
        own_lock = self.repository.lock is None
        if own_lock:
            self._acquire_shared()
        try:
            return func(*args)
        finally:
            if own_lock:
                self._release_lock()

    # -- quarantine cleanup -------------------------------------------------

    def _cleanup_quarantine(self, summary):
        """Unlink quarantined segments no longer protected by any lease."""
        deleted = 0
        reclaimed_bytes = 0
        try:
            names = os.listdir(self.quarantine_path)
        except FileNotFoundError:
            return
        ReaderLease.prune_stale(self.path)
        # Only unlink a quarantined segment once its number is above the
        # newest snapshot of any alive reader. Segments still covered by a
        # lease remain on disk (in quarantine) and are removed by a later
        # invocation, after the in-flight extracts have finished.
        pinned = ReaderLease.max_pinned_transaction(self.path)
        for name in names:
            if not name.isdigit():
                continue
            segment = int(name)
            if pinned is not None and segment <= pinned:
                logger.debug('Online reclamation: keeping quarantined segment %d, '
                             'still pinned by a reader lease.', segment)
                continue
            filename = os.path.join(self.quarantine_path, name)
            try:
                size = os.path.getsize(filename)
                os.unlink(filename)
                deleted += 1
                reclaimed_bytes += size
            except FileNotFoundError:
                pass
        if deleted:
            sync_dir(self.quarantine_path)
            summary['deleted'] += deleted
            summary['reclaimed_bytes'] += reclaimed_bytes
            logger.info('Online reclamation: deleted %d expired quarantined '
                        'segment(s), freed about %s.',
                        deleted, format_file_size(reclaimed_bytes))

    # -- persistent reclamation state --------------------------------------

    def _load_state(self):
        try:
            with open(self.state_path) as fd:
                state = json.load(fd)
            if not isinstance(state, dict):
                raise ValueError('online state is not a JSON object')
        except FileNotFoundError:
            state = {}
        except (ValueError, OSError) as exc:
            # The state file is only bookkeeping; the authoritative state lives
            # in the repository's own committed segments/index/hints. A
            # corrupted or unreadable state must never block reclamation.
            logger.warning('Ignoring unreadable online reclamation state %s: %s',
                           self.state_path, exc)
            state = {}
        state.setdefault('version', 1)
        state.setdefault('quarantined', [])
        state.setdefault('reclaimed', [])
        return state

    def _save_state(self, state):
        os.makedirs(self.path, exist_ok=True)
        with SaveFile(self.state_path, binary=False) as fd:
            json.dump(state, fd)
        sync_dir(self.path)

    def _finish(self, state, summary):
        # drop quarantined entries whose files no longer exist (they were
        # cleaned up above or by a previous invocation) and persist the rest.
        surviving = []
        for segment in state.get('quarantined', []):
            if os.path.exists(os.path.join(self.quarantine_path, str(segment))):
                surviving.append(segment)
            else:
                state['reclaimed'].append(segment)
        state['quarantined'] = surviving
        self._save_state(state)
        logger.info('Online reclamation pass finished: %d compacted, %d quarantined, '
                    '%d deleted, about %s reclaimed, %d step(s) skipped due to '
                    'active readers/writers.',
                    summary['compacted'], summary['quarantined'], summary['deleted'],
                    format_file_size(summary['reclaimed_bytes']),
                    summary['skipped_steps'])

    # -- candidate selection ------------------------------------------------

    def _collect_candidates(self):
        """
        Determine the segments eligible for online compaction.

        Only segments that (a) are still at their normal location, (b) have a
        freeable ratio above the threshold and (c) are not pinned by an alive
        reader lease are returned in ascending order. This only inspects the
        committed hints file and therefore works while holding a shared lock.
        """
        repository = self.repository
        transaction_id = repository.get_transaction_id()
        compact = self._load_committed_compact(transaction_id)
        candidates = []
        io = repository.io
        for segment, freeable_space in sorted(compact.items()):
            if not io.segment_exists(segment):
                continue
            if io.is_quarantined(segment):
                continue
            segment_size = io.segment_size(segment)
            if segment_size == 0:
                continue
            if (freeable_space / segment_size) <= self.threshold:
                continue
            candidates.append(segment)
        return candidates

    def _load_committed_compact(self, transaction_id):
        """Read the freeable-space mapping of the committed hints file."""
        from .helpers import msgpack
        from .crypto.file_integrity import IntegrityCheckedFile, FileIntegrityError
        if transaction_id is None:
            return {}
        hints_path = os.path.join(self.repository.path, 'hints.%d' % transaction_id)
        integrity_data = self.repository._read_integrity(transaction_id, b'hints')
        try:
            with IntegrityCheckedFile(hints_path, write=False, integrity_data=integrity_data) as fd:
                hints = msgpack.unpack(fd)
        except (FileNotFoundError, FileIntegrityError, msgpack.UnpackException):
            # No usable hints: do not guess, just report nothing to do.
            logger.warning('Online reclamation: could not read hints.%d, '
                           'skipping candidate collection.', transaction_id)
            return {}
        return dict(hints.get(b'compact', {}))

    # -- the actual micro-transactions -------------------------------------

    def _reclaim(self, candidates, state, summary):
        index = 0
        while index < len(candidates):
            batch = candidates[index:index + self.max_segments_per_step]
            # The compactor owns repository.lock for the whole online pass
            # (the archiver hands over its shared lock before calling us). For
            # each bounded micro-transaction take a cooperative exclusive lock,
            # which waits for other writers/compactors but never for readers,
            # so a paused extract does not stop reclamation.
            self._acquire_cooperative_exclusive()
            try:
                did_step = self._reclaim_batch(batch, state, summary)
            finally:
                # Release everything between micro-transactions: this is the
                # window in which concurrent backups and deletes acquire the
                # exclusive lock and commit their own transactions.
                self._release_lock()
            index += self.max_segments_per_step
            if not did_step:
                # another writer may have changed the hints while we waited
                # for the mutex; refresh once and stop if nothing is left.
                refreshed = self._with_shared(self._collect_candidates)
                if not refreshed:
                    break
                candidates = refreshed
                index = 0
            else:
                # give other processes a fair chance between transactions
                time.sleep(self.yield_seconds)

    def _reclaim_batch(self, segments, state, summary):
        """
        Reclaim the given segments within one bounded, exclusive
        micro-transaction. The caller must already hold the exclusive lock.
        Returns False if none of the segments is eligible any more (another
        writer may have changed the state while we waited for the lock).
        """
        repository = self.repository
        io = repository.io
        # Start a normal transaction from the latest committed state. This
        # loads index/hints (including the full compact mapping) and gives us
        # the regular crash semantics for everything that follows.
        transaction_id = repository.get_transaction_id()
        repository.prepare_txn(transaction_id)
        try:
            batch = [s for s in segments
                     if io.segment_exists(s)
                     and not io.is_quarantined(s)
                     and s in repository.compact
                     and io.segment_size(s) > 0
                     and (repository.compact[s] / io.segment_size(s)) > self.threshold]
            if not batch:
                repository.rollback()
                return False
            # capture sizes before the commit moves/deletes the segments
            batch_sizes = {segment: io.segment_size(segment) for segment in batch}
            # Segments only need to be kept around when some reader could
            # still reference them. With no alive reader lease we can use the
            # normal immediate deletion, exactly like offline compaction.
            # The check is safe while holding the exclusive lock: no new
            # shared lock (and therefore no new lease) can appear until we
            # release it.
            ReaderLease.prune_stale(self.path)
            use_quarantine = ReaderLease.max_pinned_transaction(self.path) is not None
            if use_quarantine:
                # Engage quarantine mode for the duration of this commit so
                # delete_segment() moves obsolete segments instead of unlinking
                # them. Running readers keep resolving their snapshot data
                # through the quarantine lookup; the files are only unlinked by
                # a later pass once no reader lease covers them any more.
                io.quarantine_dir = self.quarantine_path
            try:
                repository.commit(compact=True, threshold=self.threshold,
                                  only_segments=set(batch))
            finally:
                io.quarantine_dir = None
            for segment in batch:
                # compact_segments removes each obsolete segment via
                # delete_segment(): either moved into quarantine (while a
                # reader lease was active, space not yet returned) or unlinked
                # immediately (space actually returned in this pass).
                quarantined = os.path.exists(
                    os.path.join(self.quarantine_path, str(segment)))
                if quarantined:
                    if segment not in state['quarantined']:
                        state['quarantined'].append(segment)
                    summary['quarantined'] += 1
                elif not io.segment_exists(segment):
                    summary['deleted'] += 1
                    summary['reclaimed_bytes'] += batch_sizes[segment]
                summary['compacted'] += 1
            # Persist progress only after the repository commit is durable.
            self._save_state(state)
            return True
        except BaseException:
            if repository._active_txn:
                repository.rollback()
            raise


def install_quarantine_support(repository):
    """
    Make a repository's LoggedIO instance aware of the quarantine directory
    for read access.

    After this call, attempts to open a segment file that has been moved to
    the quarantine transparently resolve to the quarantined copy instead. This
    is what keeps long running extracts working while online reclamation
    proceeds. It does not change deletion behavior; only the compactor
    activates the move-instead-of-unlink mode per micro-transaction. Safe to
    call repeatedly.
    """
    online_path = os.path.join(repository.path, ONLINE_DIR)
    repository.io.quarantine_lookup_dir = os.path.join(online_path, QUARANTINE_DIR)


def online_reclaim(repository, threshold=0.1, max_segments_per_step=1):
    """Convenience wrapper: run an online reclamation pass."""
    install_quarantine_support(repository)
    compactor = OnlineCompactor(repository, threshold=threshold,
                                max_segments_per_step=max_segments_per_step)
    return compactor.run()


__all__ = ['OnlineCompactor', 'ReaderLease', 'OnlineReclaimError',
           'online_reclaim', 'install_quarantine_support',
           'ONLINE_DIR', 'LEASES_DIR', 'QUARANTINE_DIR']
