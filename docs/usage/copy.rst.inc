.. IMPORTANT: this file is auto-generated from borg's built-in help, do not edit!

.. _borg_copy:

borg copy
---------
::

    borg [common options] copy <command> [options]

This command group registers, runs and inspects batched archive copy tasks
between two independently initialized local repositories. See the built-in
help of each subcommand (``borg help copy register`` etc.) for the full,
current option reference.

Subcommands
~~~~~~~~~~~

register
    Snapshot the named active archives from the source repository's committed
    state, stage every object they need (re-encrypted for the destination key)
    next to the destination repository and print a task id. Nothing is
    published in the destination at this point.

    ::

        borg [common options] copy register [options] SOURCE_REPOSITORY
             DESTINATION_REPOSITORY ARCHIVE [ARCHIVE ...]

run
    Publish a registered batch into the destination repository in a single
    transaction. Also used to retry after a failure or crash; it never creates
    duplicate or partial archives, and an already completed task reports
    completion without changing anything.

    ::

        borg [common options] copy run [options] SOURCE_REPOSITORY
             DESTINATION_REPOSITORY TASK_ID

list
    List all copy tasks registered for a destination repository.

    ::

        borg [common options] copy list [options] DESTINATION_REPOSITORY

info
    Show the full task document of one registered copy task.

    ::

        borg [common options] copy info [options] DESTINATION_REPOSITORY TASK_ID

delete
    Delete a copy task document. Staged objects are retained because they may
    be shared with other tasks.

    ::

        borg [common options] copy delete [options] DESTINATION_REPOSITORY TASK_ID

Common options
~~~~~~~~~~~~~~

All subcommands accept the common borg options (see :ref:`common_options`).
Each subcommand additionally accepts ``--task-dir PATH`` to override the
default task store location (``<DESTINATION_REPOSITORY>/copy-tasks``), and the
JSON producing commands accept ``--log-json``.

Passphrases
~~~~~~~~~~~

By default ``BORG_PASSPHRASE`` is used for both repositories. If they differ,
set ``BORG_COPY_SOURCE_PASSPHRASE`` and/or
``BORG_COPY_DESTINATION_PASSPHRASE``.
