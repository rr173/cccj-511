======================
Catalog commit log
======================

The repository manifest only records the *current* set of archives. An archive
that is created and deleted between two observations leaves no trace there, and
a later archive with the same name cannot reveal that an earlier restore point
briefly existed. The **catalog commit log** is an append-only audit trail of the
visible directory changes of a local repository.

It is maintained automatically for every repository transaction that changes the
manifest and lives entirely inside the repository under ``catalog/``::

    <repository>/catalog/
      frames/00000000000000000001.msgpack   one immutable batch per commit
      snapshots/current.msgpack             bootstrap name -> id snapshot
      leases/<host>.<pid>-<thread>          catalog read leases

What a batch contains
---------------------

Every manifest-changing repository commit gets exactly one immutable frame, in
repository commit order. A frame lists the archive names and archive ids that
the commit added and removed::

    {
      "sequence": 3,
      "transaction_id": 10,
      "added":   [{"name": "a1", "id": "<64 hex chars>"}],
      "removed": [{"name": "a1", "id": "<64 hex chars>"}]
    }

Properties auditors rely on:

* Differences are computed on archive **ids**, not names. A same-name delete
  followed by a recreate produces both a removal of the old id and an addition
  of the new id, in the same batch.
* A batch is never split across pages. ``--limit`` bounds the number of batches
  returned, never the size of one batch.
* Storage-only changes produce no frames. Offline and online compaction rewrite
  data segments without touching the manifest, so they never appear in the log.
* Frames store only names and ids (a few hundred bytes per backup), never
  archive payload data.

Reading the log
---------------

Start position
~~~~~~~~~~~~~~

The current start position is the newest committed frame sequence (``0`` on an
empty log)::

    borg catalog --position REPOSITORY

Open a read
~~~~~~~~~~~

Read from the beginning (or from a saved resume position)::

    borg catalog REPOSITORY
    borg catalog --after <POSITION> REPOSITORY
    borg catalog --after <POSITION> --limit 100 REPOSITORY

The output is one JSON object::

    {
      "repository": "...",
      "after": 2,
      "next": 5,
      "high_water": 5,
      "exhausted": false,
      "batches": [ ... ]
    }

* ``next`` is the resume position: pass it as ``--after`` to a later
  invocation to continue exactly where this page ended.
* ``high_water`` is fixed when the read transaction opens. Batches committed
  afterwards are invisible to this read until a new read is opened. A reader
  can therefore pause for an arbitrarily long time and always finish the window
  it started with. Two auditors opening at different times each see their own
  fixed high-water mark.
* ``exhausted`` is true once every batch up to the high-water mark has been
  returned.

Archive listing at a position
~~~~~~~~~~~~~~~~~~~~~~~~~~~~~

The committed archive name/id listing that goes with a position can be obtained
on its own::

    borg catalog --archives-at <POSITION> REPOSITORY

It prints ``<archive-id-hex> <archive-name>`` lines and matches what a reader
paging through that position observes. Positions whose frames were garbage
collected and predate the bootstrap snapshot are rejected with a clear error
instead of returning an incomplete listing.

Snapshot isolation and concurrency
----------------------------------

A catalog read takes a **catalog lease** (in ``catalog/leases/``) that records
its high-water mark and current cursor. The lease pins catalog frames only; it
deliberately does not pin repository data segments. As a result:

* backups, deletes and online compaction commit normally while audits run;
* online reclamation can return the space of a deleted archive (including its
  exclusively owned multi-megabyte payloads) even while slow catalog readers
  have not yet read that archive's addition and removal;
* the catalog still records the addition and the removal, and surviving
  archives keep extracting normally.

Garbage collection
------------------

Catalog frames are tiny, so by default nothing is deleted. Frames are reclaimed
only while readers are active, and only when every alive reader has already
paged past them::

    borg catalog --gc REPOSITORY

Garbage collection first advances the bootstrap snapshot to the oldest frame it
keeps, so resuming at any retained position and querying ``--archives-at`` stay
correct. With no active reader the command is a no-op and the full audit trail
is retained.

Crash behavior
--------------

A frame is written and fsynced *before* the repository commit marker; the
commit itself never depends on catalog state. A half-written frame only ever
exists as a ``*.tmp`` file. On the next repository open:

* uncommitted frames (their transaction id has no durable repository commit)
  and ``*.tmp`` leftovers are discarded;
* every frame of a committed transaction is untouched, so previously confirmed
  batches remain readable at the old position;
* the bootstrap snapshot is rebuilt to match the surviving frame history.

The catalog and the directory therefore always describe the same committed
transaction history.

Programmatic API
----------------

The same behavior is available directly from Python for local repositories:

.. code-block:: python

    from borg.catalog import CatalogReader, latest_sequence, catalog_archives_at

    position = latest_sequence(repo_path)

    with CatalogReader(repo_path, after_sequence=0) as reader:
        # reader.high_water is fixed at open time
        while not reader.exhausted():
            batches, next_cursor = reader.read_page(max_batches=100)
            for batch in batches:
                ...  # batch['added'] / batch['removed'] are (name, id-hex)
            # persist next_cursor to resume later

    listing = catalog_archives_at(repo_path, next_cursor)
