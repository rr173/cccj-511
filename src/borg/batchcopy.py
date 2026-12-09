"""
Batch copy of archives between two independently initialized local repositories.

This implements the "copy task" abstraction used by the ``borg copy`` command
group: an administrator registers a batch of *active* archive names from a
source repository and gets a task id. The registration step materializes
everything needed to publish the batch in the destination repository into a
staging area that lives next to the destination repository, so a later
execution (or a retry after a crash) neither needs the source repository nor
can ever observe a different version of the data.

Design overview
---------------

Borg repositories are content addressed key/value stores: the id of every
encrypted chunk is derived from the *plaintext* chunk data using the
repository key's id key. Two repositories have different keys, therefore the
same plaintext chunk has different ids in each of them. A copy consequently
has to decrypt every object of the source archives, re-identify and
re-encrypt the plaintext with the destination key, and rewrite all id
references inside the item stream and the archive metadata.

The destination repository's normal transaction mechanism (PUT/COMMIT
segment journal) is the only thing that ever makes chunks visible to normal
users: a batch is published by a single ``repository.commit()`` after all
objects of the batch have been written and the manifest got the new archive
entries. Until that commit, readers only see the previous committed state.

The staging area is a plain directory of files named after the *destination*
chunk id. Files appear atomically (temp file + fsync + rename), so an
interrupted registration/execution can simply be resumed: every object that is
already present is skipped. The task document itself is written the same way
and therefore never observed half-written.
"""

import json
import os
import uuid
from datetime import datetime, timezone
from io import BytesIO

from .helpers import Error
from .helpers import Manifest
from .helpers import bin_to_hex, hex_to_bin
from .helpers import msgpack
from .constants import ISO_FORMAT
from .item import Item, ArchiveItem
from .platform import SaveFile, sync_dir
from .repository import Repository

# on-disk format version of the task document
TASK_FORMAT_VERSION = 1

# task lifecycle states
STATE_REGISTERED = 'registered'   # staged, never executed
STATE_RUNNING = 'running'         # an execution attempt is/was in progress
STATE_COMPLETED = 'completed'     # batch committed in the destination
STATE_FAILED = 'failed'           # last attempt failed, retry is possible
STATE_CONFLICT = 'conflict'       # destination already had same-named archives


class BatchCopyError(Error):
    """Error: {}"""


class TaskNotFound(Error):
    """Copy task {} not found in {}"""


class ArchiveNotFoundInSource(Error):
    """Source repository has no archive named {}"""
    exit_mcode = 36


class ArchiveConflict(Error):
    """Destination repository already contains archive named {}; keeping it untouched."""
    exit_mcode = 37


class InvalidTaskStore(Error):
    """{} is not a valid copy task store (it is neither empty nor a copy-tasks directory)."""


def _utcnow_iso():
    return datetime.now(timezone.utc).strftime('%Y-%m-%dT%H:%M:%S.%f+00:00')


def object_path(objects_dir, id_hex):
    # shard by the first two hex chars so a single directory never gets huge.
    # *objects_dir* is already the .../copy-tasks/objects directory.
    return os.path.join(objects_dir, id_hex[:2], id_hex)


class TaskStore:
    """
    Manages copy task documents and their staging areas.

    Layout (all below *base_dir*, which defaults to ``<destination>/copy-tasks``)::

        config.json           # marker + format version
        tasks/<id>.json       # one task document per registered batch
        objects/<xx>/<hexid>  # staged destination-encrypted objects, shared by all tasks
    """

    STORE_DIRNAME = 'copy-tasks'
    CONFIG_NAME = 'config.json'
    TASKS_DIRNAME = 'tasks'
    OBJECTS_DIRNAME = 'objects'
    MARKER = 'borg-copy-tasks'

    def __init__(self, base_dir):
        self.base_dir = os.path.abspath(base_dir)
        self.tasks_dir = os.path.join(self.base_dir, self.TASKS_DIRNAME)
        self.objects_dir = os.path.join(self.base_dir, self.OBJECTS_DIRNAME)
        self.config_path = os.path.join(self.base_dir, self.CONFIG_NAME)

    @classmethod
    def for_repository(cls, repository_path):
        return cls(os.path.join(os.path.abspath(repository_path), cls.STORE_DIRNAME))

    def exists(self):
        return os.path.isfile(self.config_path)

    def create(self):
        os.makedirs(self.tasks_dir, exist_ok=True)
        os.makedirs(self.objects_dir, exist_ok=True)
        self._write_json(self.config_path, {
            'marker': self.MARKER,
            'format_version': TASK_FORMAT_VERSION,
            'created': _utcnow_iso(),
        })
        sync_dir(self.base_dir)

    def ensure(self):
        if os.path.exists(self.base_dir):
            if not os.path.isdir(self.base_dir):
                raise InvalidTaskStore(self.base_dir)
            entries = set(os.listdir(self.base_dir))
            if entries and self.CONFIG_NAME not in entries:
                # a non-empty directory that we did not create: do not trample on it
                raise InvalidTaskStore(self.base_dir)
        self.create()

    def _check_marker(self):
        if not self.exists():
            raise InvalidTaskStore(self.base_dir)
        with open(self.config_path, 'r', encoding='utf-8') as fd:
            config = json.load(fd)
        if config.get('marker') != self.MARKER:
            raise InvalidTaskStore(self.base_dir)
        return config

    @staticmethod
    def _write_json(path, payload):
        os.makedirs(os.path.dirname(path), exist_ok=True)
        with SaveFile(path, binary=True) as fd:
            fd.write(json.dumps(payload, indent=2, sort_keys=True).encode('utf-8'))

    def task_path(self, task_id):
        return os.path.join(self.tasks_dir, task_id + '.json')

    def list_tasks(self):
        self._check_marker()
        result = []
        if not os.path.isdir(self.tasks_dir):
            return result
        for name in sorted(os.listdir(self.tasks_dir)):
            if name.endswith('.json'):
                with open(os.path.join(self.tasks_dir, name), 'r', encoding='utf-8') as fd:
                    result.append(json.load(fd))
        return result

    def load(self, task_id):
        self._check_marker()
        path = self.task_path(task_id)
        if not os.path.isfile(path):
            raise TaskNotFound(task_id, self.base_dir)
        with open(path, 'r', encoding='utf-8') as fd:
            return json.load(fd)

    def save(self, task):
        self._check_marker()
        self._write_json(self.task_path(task['id']), task)
        sync_dir(self.tasks_dir)

    def new_task_id(self):
        # 128 random bits, rendered as a short human readable id
        return uuid.uuid4().hex

    # -- staging objects ---------------------------------------------------

    def has_object(self, id_):
        return os.path.isfile(object_path(self.objects_dir, bin_to_hex(id_)))

    def stage_object(self, id_, encrypted_data):
        """
        Persist one destination-encrypted object in the staging area.

        The write is atomic and idempotent: a crash leaves either no file or a
        complete file, and re-staging the same id is a no-op.
        """
        path = object_path(self.objects_dir, bin_to_hex(id_))
        if os.path.isfile(path):
            return False
        os.makedirs(os.path.dirname(path), exist_ok=True)
        tmp_path = path + '.tmp-%d-%s' % (os.getpid(), uuid.uuid4().hex)
        with open(tmp_path, 'wb') as fd:
            fd.write(encrypted_data)
            fd.flush()
            os.fsync(fd.fileno())
        os.replace(tmp_path, path)
        return True

    def read_object(self, id_):
        with open(object_path(self.objects_dir, bin_to_hex(id_)), 'rb') as fd:
            return fd.read()


def open_local_repository(path, *, exclusive, lock_wait=None):
    """Open a local repository (without touching the manifest)."""
    repository = Repository(os.path.abspath(path), exclusive=exclusive,
                            lock=True, lock_wait=lock_wait)
    # Repository.__enter__ performs the actual open() (locks, index/segments)
    repository.__enter__()
    return repository


def _rewrite_item(item, id_map):
    """Return a plain dict copy of an item with every chunk id translated to destination ids."""
    data = dict(item.as_dict())
    if 'chunks' in data:
        new_chunks = []
        for entry in data['chunks']:
            old_id, size, csize = entry
            new_chunks.append((id_map[old_id], size, csize))
        data['chunks'] = new_chunks
    if 'chunks_healthy' in data and data['chunks_healthy'] is not None:
        new_chunks = []
        for entry in data['chunks_healthy']:
            old_id, size, csize = entry
            new_chunks.append((id_map[old_id], size, csize))
        data['chunks_healthy'] = new_chunks
    return data


def _normalize_str_keys(obj):
    """
    Recursively turn bytes dict keys into str keys.

    On-disk msgpack objects (and the raw unpacker output) use bytes keys, while
    KeyBase.pack_and_authenticate_metadata builds a StableDict that must have
    homogeneous, sortable keys and expects str keys as produced by
    ArchiveItem/ManifestItem in the normal write path. Values are left
    untouched so all binary payloads (names, xattrs, ids, ...) are preserved.
    """
    if isinstance(obj, dict):
        return {k.decode() if isinstance(k, bytes) else k: _normalize_str_keys(v)
                for k, v in obj.items()}
    if isinstance(obj, (list, tuple)):
        return type(obj)(_normalize_str_keys(v) for v in obj)
    return obj


class BatchCopier:
    """
    Holds the open source/destination repositories and the keys during one
    registration or execution process.
    """

    def __init__(self, source_path, destination_path, *, lock_wait=None):
        self.source_path = os.path.abspath(source_path)
        self.destination_path = os.path.abspath(destination_path)
        self.lock_wait = lock_wait
        self.source_repo = None
        self.dest_repo = None
        self.source_key = None
        self.dest_key = None
        self.source_manifest = None
        self.dest_manifest = None

    def __enter__(self):
        return self

    def __exit__(self, exc_type, exc_val, exc_tb):
        self.close()

    def close(self):
        # close destination first, source second; ignore errors on close
        for repo in (self.dest_repo, self.source_repo):
            if repo is not None:
                repo.close()
        self.source_repo = self.dest_repo = None

    def open_source(self, *, exclusive=False):
        self.source_repo = open_local_repository(
            self.source_path, exclusive=exclusive, lock_wait=self.lock_wait)
        self.source_manifest, self.source_key = Manifest.load(
            self.source_repo, (Manifest.Operation.READ,))
        return self.source_repo, self.source_key, self.source_manifest

    def open_destination(self, *, exclusive):
        self.dest_repo = open_local_repository(
            self.destination_path, exclusive=exclusive, lock_wait=self.lock_wait)
        self.dest_manifest, self.dest_key = Manifest.load(
            self.dest_repo,
            (Manifest.Operation.READ, Manifest.Operation.WRITE))
        return self.dest_repo, self.dest_key, self.dest_manifest

    # -- registration ------------------------------------------------------

    def register(self, archive_names, store):
        """
        Snapshot the named archives at the source repository's current
        committed version and stage all objects needed to publish them in the
        destination repository.

        Returns the new task document.
        """
        store.ensure()
        if self.source_repo is None:
            self.open_source(exclusive=False)
        if self.dest_repo is None:
            # encryption reserves AES nonces in the destination repository,
            # so it has to be opened with the exclusive lock. Only the task
            # store (outside the journal) and nonce reservations change here;
            # no archive is published without a later copy run + commit.
            self.open_destination(exclusive=True)

        manifest = self.source_manifest
        names = list(dict.fromkeys(archive_names))  # de-duplicate, keep order
        if not names:
            raise BatchCopyError('no archive names given')

        missing = [name for name in names if name not in manifest.archives]
        if missing:
            raise ArchiveNotFoundInSource(', '.join(missing))

        task_id = store.new_task_id()
        task = {
            'format_version': TASK_FORMAT_VERSION,
            'id': task_id,
            'state': STATE_REGISTERED,
            'created': _utcnow_iso(),
            'updated': _utcnow_iso(),
            'source_repository': self.source_path,
            'source_repository_id': bin_to_hex(self.source_repo.id),
            'source_manifest_id': bin_to_hex(manifest.id),
            'destination_repository': self.destination_path,
            'destination_repository_id': bin_to_hex(self.dest_repo.id),
            # the exact archive ids selected from the committed manifest:
            'archives': [],
            'attempts': 0,
            'last_error': None,
        }

        for name in names:
            info = manifest.archives[name]
            task['archives'].append({
                'name': name,
                'source_archive_id': bin_to_hex(info.id),
                # ISO_FORMAT as used inside the manifest (microsecond precision)
                'source_time': info.ts.strftime(ISO_FORMAT),
                'dest_archive_id': None,
            })

        # write the task document before staging so a killed process leaves a
        # resumable task rather than orphan staged objects nobody knows about.
        store.save(task)

        try:
            for entry in task['archives']:
                self._stage_archive(entry, store)
        except BaseException:
            task['state'] = STATE_FAILED
            task['last_error'] = 'registration interrupted'
            task['updated'] = _utcnow_iso()
            store.save(task)
            raise

        task['state'] = STATE_REGISTERED
        task['updated'] = _utcnow_iso()
        store.save(task)
        return task

    def _stage_data_chunks(self, chunk_ids, store, id_map):
        for old_id in chunk_ids:
            if old_id in id_map:
                continue
            cdata = self.source_repo.get(old_id)
            plaintext = self.source_key.decrypt(old_id, cdata)
            new_id = self.dest_key.id_hash(plaintext)
            id_map[old_id] = new_id
            if not store.has_object(new_id):
                store.stage_object(new_id, self.dest_key.encrypt(plaintext))

    def _stage_archive(self, task_archive_entry, store):
        """
        Walk one source archive and stage every reachable object re-encrypted
        for the destination. Fills in the destination archive metadata id.
        """
        source_archive_id = hex_to_bin(task_archive_entry['source_archive_id'])
        id_map = {}

        # 1. load the archive metadata (this also verifies the source TAM).
        # keep the raw bytes-keyed dict: on-disk borg objects use bytes keys
        # and the destination TAM/msgpack layer expects exactly that.
        raw_meta = self.source_key.unpack_and_verify_archive(
            self.source_key.decrypt(source_archive_id, self.source_repo.get(source_archive_id)),
            force_tam_not_required=True)[0]
        archive_meta = ArchiveItem(internal_dict=raw_meta)

        # 2. walk the item stream chunk by chunk, rewriting the chunk ids inside
        new_item_chunk_ids = []
        for old_item_id in archive_meta.items:
            if old_item_id in id_map:
                new_item_chunk_ids.append(id_map[old_item_id])
                continue
            item_plaintext = self.source_key.decrypt(old_item_id,
                                                     self.source_repo.get(old_item_id))
            unpacker = msgpack.Unpacker(use_list=False)
            unpacker.feed(item_plaintext)
            # stream into a BytesIO exactly like archive.ChunkBuffer does:
            # Packer.pack() does not accumulate (autoreset), only pack(stream)
            # keeps a growing buffer.
            buffer = BytesIO()
            for raw_item in unpacker:
                item = Item(internal_dict=raw_item)
                # make sure the file content chunks are staged first so the
                # id map contains their destination ids. Raw msgpack chunk
                # entries are plain (id, size, csize) tuples.
                referenced = []
                if b'chunks' in raw_item:
                    referenced.extend(entry[0] for entry in raw_item[b'chunks'])
                if b'chunks_healthy' in raw_item and raw_item[b'chunks_healthy'] is not None:
                    referenced.extend(entry[0] for entry in raw_item[b'chunks_healthy'])
                if referenced:
                    self._stage_data_chunks(referenced, store, id_map)
                msgpack.pack(_rewrite_item(item, id_map), buffer)
            new_item_plaintext = buffer.getvalue()
            new_item_id = self.dest_key.id_hash(new_item_plaintext)
            id_map[old_item_id] = new_item_id
            if not store.has_object(new_item_id):
                store.stage_object(new_item_id, self.dest_key.encrypt(new_item_plaintext))
            new_item_chunk_ids.append(new_item_id)

        # 3. build the destination archive metadata: same name/time/comment and
        #    all other original fields, but rewritten item ids and a fresh TAM.
        # normalize to str keys because pack_and_authenticate_metadata inserts
        # str-keyed TAM fields into a StableDict.
        new_meta = _normalize_str_keys(raw_meta)
        # the source TAM is invalid for the destination key; drop it so
        # pack_and_authenticate_metadata adds a fresh one.
        new_meta.pop('tam', None)
        new_meta['items'] = new_item_chunk_ids
        new_meta_packed = self.dest_key.pack_and_authenticate_metadata(
            new_meta, context=b'archive')
        new_archive_id = self.dest_key.id_hash(new_meta_packed)
        if not store.has_object(new_archive_id):
            store.stage_object(new_archive_id, self.dest_key.encrypt(new_meta_packed))
        task_archive_entry['dest_archive_id'] = bin_to_hex(new_archive_id)

    # -- execution / retry -------------------------------------------------

    def execute(self, task, store):
        """
        Publish a registered batch into the destination repository in one
        transaction. Safe to call again with the same task document (retry).

        Returns (task, status) where status is one of 'completed',
        'already-completed', 'conflict'.
        """
        if task['state'] == STATE_COMPLETED:
            return task, 'already-completed'

        # the destination key is needed to verify the staged objects, so open
        # the destination (exclusive, because we are going to commit) first.
        if self.dest_repo is None:
            self.open_destination(exclusive=True)

        # validate the task still belongs to this destination repository
        if bin_to_hex(self.dest_repo.id) != task['destination_repository_id']:
            raise BatchCopyError(
                'task %s was registered for a different destination repository' % task['id'])

        # everything must have been staged; a registration killed mid-way is
        # resumed here. The source repository is only opened if staging is
        # incomplete, so a fully staged task survives source compaction.
        self._ensure_staged(task, store)

        repo, manifest = self.dest_repo, self.dest_manifest

        # whole-batch conflict check: either all names are free or nothing
        # changes. The check happens inside the exclusive lock, so concurrent
        # writers cannot sneak in a same-named archive.
        conflicts = [a['name'] for a in task['archives'] if a['name'] in manifest.archives]
        if conflicts:
            # Idempotent reconciliation for the "commit succeeded but the caller
            # never got the result" case: if every pre-existing same-named entry
            # is exactly the archive this task would publish, the batch is in
            # fact already complete, so report completion instead of conflicting.
            if self._manifest_matches_task(manifest, task):
                task['state'] = STATE_COMPLETED
                task.setdefault('completed', _utcnow_iso())
                task['last_error'] = None
                task['updated'] = _utcnow_iso()
                store.save(task)
                return task, 'already-completed'
            task['state'] = STATE_CONFLICT
            task['last_error'] = 'destination already has archive(s): ' + ', '.join(conflicts)
            task['updated'] = _utcnow_iso()
            store.save(task)
            # nothing has been put yet, so simply releasing the lock leaves
            # the repository and its list completely unchanged
            return task, 'conflict'

        task['state'] = STATE_RUNNING
        task['attempts'] = task.get('attempts', 0) + 1
        task['last_error'] = None
        task['updated'] = _utcnow_iso()
        store.save(task)

        # push all staged objects of the batch into the repository journal.
        # content addressing makes this idempotent: objects shared with
        # pre-existing archives are already present and get skipped, and a
        # retry skips everything the previous attempt already wrote.
        wanted = self._collect_task_object_ids(task, store)
        for id_ in sorted(wanted, key=bin_to_hex):
            if id_ not in repo:
                repo.put(id_, store.read_object(id_))

        # one manifest update carrying the whole batch, then a single commit:
        # readers see either the old manifest or the new one, never a mix.
        for entry in task['archives']:
            manifest.archives[entry['name']] = (
                hex_to_bin(entry['dest_archive_id']), entry['source_time'])
        manifest.write()
        repo.commit(compact=False)

        task['state'] = STATE_COMPLETED
        task['completed'] = _utcnow_iso()
        task['last_error'] = None
        task['updated'] = _utcnow_iso()
        store.save(task)
        return task, 'completed'

    def _manifest_matches_task(self, manifest, task):
        """
        True iff every archive of the task is already present in *manifest*
        under the same name and pointing at exactly the destination archive
        id the task would publish. Used to tell a real name conflict from a
        previously completed run whose acknowledgement was lost.
        """
        for entry in task['archives']:
            try:
                info = manifest.archives[entry['name']]
            except KeyError:
                return False
            if bin_to_hex(info.id) != entry['dest_archive_id']:
                return False
        return True

    def _ensure_staged(self, task, store):
        """
        Resume an interrupted registration/execution: make sure every object
        reachable from the task's archive metadata exists in staging.

        The source repository is only opened when the staging area is actually
        incomplete; a fully staged task works even if the source is gone or
        has been compacted. Re-staging is idempotent because object files are
        content addressed and written atomically (skip-if-present).
        """
        if self._staging_complete(task, store):
            return
        if self.source_repo is None:
            self.open_source(exclusive=False)
        for entry in task['archives']:
            # _stage_archive itself skips objects that are already present, so
            # re-running it only fills the gaps and re-derives dest ids, which
            # are deterministic for the same plaintext and destination key.
            self._stage_archive(entry, store)

    def _staging_complete(self, task, store):
        """True iff every object the batch references is present in staging."""
        try:
            wanted = self._collect_task_object_ids(task, store)
        except FileNotFoundError:
            return False
        return all(store.has_object(id_) for id_ in wanted)

    def _collect_task_object_ids(self, task, store):
        """
        Return the set of every destination object id the batch needs.

        Discovery starts from the staged archive metadata and follows the
        item stream and the per-file chunk lists. Decrypting staged objects
        with the destination key also verifies that staging is complete; a
        missing object raises a clear error instead of corrupting the target.
        """
        wanted = set()
        for entry in task['archives']:
            archive_id = hex_to_bin(entry['dest_archive_id'])
            wanted.add(archive_id)
            meta = ArchiveItem(internal_dict=self.dest_key.unpack_and_verify_archive(
                self.dest_key.decrypt(archive_id, store.read_object(archive_id)),
                force_tam_not_required=True)[0])
            wanted.update(meta.items)
            for item_id in meta.items:
                item_data = self.dest_key.decrypt(item_id, store.read_object(item_id))
                unpacker = msgpack.Unpacker(use_list=False)
                unpacker.feed(item_data)
                for raw_item in unpacker:
                    if b'chunks' in raw_item:
                        wanted.update(entry[0] for entry in raw_item[b'chunks'])
                    if b'chunks_healthy' in raw_item and raw_item[b'chunks_healthy'] is not None:
                        wanted.update(entry[0] for entry in raw_item[b'chunks_healthy'])
        return wanted
