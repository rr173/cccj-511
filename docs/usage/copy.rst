.. include:: copy.rst.inc

Examples
~~~~~~~~
::

    # Register a batch of two archives from the primary repository.
    # The archives are snapshotted from the source's committed state and
    # staged next to the destination repository; nothing is published yet.
    $ borg copy register /srv/borg/primary /srv/borg/dr archive-2026-01 archive-2026-02
    Registered copy task 9f0c… with 2 archive(s): archive-2026-01, archive-2026-02

    # Publish the whole batch in one transaction. The same command retries
    # an interrupted or failed task without creating duplicates.
    $ borg copy run /srv/borg/primary /srv/borg/dr 9f0c…

    # Inspect registered tasks and the details of one task.
    $ borg copy list /srv/borg/dr
    $ borg copy info /srv/borg/dr 9f0c…

    # Remove a task document (staged objects shared by other tasks are kept).
    $ borg copy delete /srv/borg/dr 9f0c…

Notes
~~~~~

The two repositories are opened independently and normally have different
encryption keys. Every object of the selected archives is decrypted with the
source key, re-identified and re-encrypted with the destination key, and all
internal chunk id references are rewritten. Copied archives keep their
original names, timestamps, comments, file paths, contents, permissions,
nanosecond mtimes, user extended attributes, hard link relations and symlink
targets. They can be extracted using only the destination repository's key.

A task captures the archives as they are in the source repository's committed
state at registration time. Later backups, deletions or compaction of the
source never change what that task delivers: all required objects are held in
the ``copy-tasks`` staging area inside the destination repository directory.
This also means two tasks that selected the same archive name around a backup
generation change each keep their own generation.

Publishing is atomic from the point of view of normal destination users:
until the single committing transaction completes, the destination shows the
old archive list; afterwards it shows the complete new list. A task whose
name already exists in the destination is rejected as a conflict and leaves
the destination list untouched.

If the two repositories use different passphrases, set
``BORG_COPY_SOURCE_PASSPHRASE`` and ``BORG_COPY_DESTINATION_PASSPHRASE``;
otherwise the common ``BORG_PASSPHRASE`` (or an interactive prompt) is used
for both.
