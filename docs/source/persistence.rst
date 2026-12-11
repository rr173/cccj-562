.. _persistence:

Persistent directory snapshots and change views
================================================

.. note::

   The :mod:`watchdog.persistence` package is layered on top of the core
   observers. It stores directory *state* (relative path, type, size and
   modification time) -- never file contents -- in a local SQLite database.

The in-memory observers only deliver events that occur while the process is
running, and a Linux inotify queue overflow is reported only as an
:class:`~watchdog.events.EventsLostEvent` with no way to recover the missed
paths. The persistence package closes that gap with a crash-safe, reopenable
record of directory state.

Concepts
--------

``SnapshotStore``
    Owns one SQLite database (WAL mode, ``synchronous=FULL``). It holds the
    latest directory state, immutable snapshots, an append-only gapless change
    log and named consumer views.

``DirEntry``
    A content-free directory entry: relative path, type (``file`` or
    ``directory``), size and modification time in nanoseconds.

``ViewHandle``
    A named, fixed directory-state view. A view is anchored to a snapshot taken
    when it is created and reads only changes recorded afterwards. Each view has
    its own acknowledgement position. Views survive database close and process
    restart until explicitly released.

Creating and reading a view
---------------------------

.. code-block:: python

    from watchdog.persistence import SnapshotStore, scan_tree

    store = SnapshotStore("/var/lib/index/state.db", "/srv/tree")
    # Bootstrap the current state from a recursive scan.
    store.reconcile(scan_tree("/srv/tree"))

    view = store.create_view("indexer")
    while True:
        for change in view.read_changes():
            index(change)            # application work
        view.ack(store.high_watermark())

Repeated modifications of the same path are merged into one folded record. A
deletion followed by a recreation is always delivered as distinct records, so
recreation can never be confused with "unchanged".

Restart and independent consumers
---------------------------------

Views are durable. Close the database (or crash) and reopen it later; every
view that was not released is available again under the same name, and changes
the consumer had not acknowledged are redelivered (at-least-once):

.. code-block:: python

    store = SnapshotStore.reopen("/var/lib/index/state.db", "/srv/tree")
    view = store.open_view("indexer")
    for change in view.read_changes():   # unacknowledged changes reappear
        index(change)

Different consumers create independently named views. Reclamation of the change
log only removes rows past the *minimum* acknowledgement of all live views, so a
slow consumer's unacknowledged history is never deleted.

Recovering from lost events
---------------------------

On an :class:`~watchdog.events.EventsLostEvent`, re-scan the tree and
reconcile. :class:`~watchdog.persistence.reconcile.Reconciler` replays observed
changes that are newer than the scan on top of the scanned state, so a stale
scan can never overwrite fresher observed state, and repeats until it converges:

.. code-block:: python

    from watchdog.persistence.reconcile import Reconciler

    result = Reconciler(store).run()

The high-level :class:`~watchdog.persistence.watcher.PersistentDirectoryWatcher`
wires a native observer to the store and triggers this reconciliation
automatically in the background when events are lost.

Maintenance and crash safety
----------------------------

Background WAL checkpoints and :meth:`~watchdog.persistence.store.SnapshotStore.vacuum`
rewrite the database without changing any table contents, so open views keep
returning identical results. Every logical batch is one SQLite transaction; a
process exit in the middle of a batch never exposes a half-applied batch and
never rolls back previously committed work. On open, the store validates the
gapless change log and rebuilds the derived state table from the log if their
high-water marks ever disagree.

Online dual-instance switch-over
--------------------------------

A single index instance is a single SQLite writer. To replace disks or upgrade
an instance without downtime, the package now supports a *primary* and an
independent *standby* serving the same logical directory tree. The two
instances run in separate processes (or containers) and may mount that tree at
different local paths -- for example ``/srv/tree`` in the primary container and
``/data/logical-tree`` in the standby container. The local path is purely a
mount alias; identity is the durable ``logical_root_id`` UUID stored in each
database and carried by the replication stream, so a path-name difference can
never confuse the two instances' sequence spaces.

Replication is **logical**, not a file copy:

* Every committed local commit -- a change batch, snapshot creation, view
  creation, acknowledgement, view release or idempotent request write -- is
  recorded in a gapless ``replication_journal`` row inside the *same* SQLite
  transaction as its data. Its ``position`` is the commit position handed to
  the standby.
* The directory change log keeps its own gapless ``changes.seq``. Replicated
  change rows preserve the primary-assigned ``seq`` (and snapshot/view primary
  keys), so after a switch the new active instance continues the same global
  sequence instead of starting a second local numbering.
* A standby runs :class:`~watchdog.persistence.replication.Replicator`, which
  first downloads one consistent :meth:`~watchdog.persistence.store.SnapshotStore.bootstrap_dump`
  and then pulls ``/repl/v1/journal`` events after its durable
  ``repl_applied_position`` marker. A whole batch is applied in one
  transaction that writes the event rows, the journal copy and the marker
  together; every apply is idempotent and content-checked. Killing the
  replicator, losing an HTTP acknowledgement, or tearing a WAL tail therefore
  only causes re-streaming from the marker -- a logical change is never applied
  twice and a committed primary change is never lost.

Caller request ids give write requests exactly-once semantics.
:meth:`~watchdog.persistence.store.SnapshotStore.submit_request_write` records
the request id, its result and its change in one transaction
(``committed_requests``). A retry with the same id returns the stored verdict
instead of applying again; the request table is replicated, so a request that
was committed before the switch resolves to the same ``seq``/result when queried
on the promoted instance. A request without a commit verdict receives a
retryable ``503`` from a standby or fenced node and is retried against the new
active instance.

The switch itself is a fenced three-phase cut-over driven by
:class:`~watchdog.persistence.cluster.SwitchController` over the HTTP API
exposed by :class:`~watchdog.persistence.service.IndexService`:

1. **catch-up** -- the standby marker must reach the primary journal end; a
   lagging standby cannot be promoted (``POST /control/promote`` re-checks the
   boundary position server-side and returns ``409 not_caught_up`` otherwise);
2. **fenced commit** -- the primary sets a store write fence and commits a
   final ``switch_commit`` journal event at position ``P``, persists
   ``cluster_role=retired`` and disables event ingestion. Every later write
   (including a racing observer event) is rejected with a retryable error;
3. **promotion** -- once the standby has applied through ``P`` it persists
   ``cluster_role=active`` with the new epoch, enables its observer and runs a
   reconciliation scan that closes any cut-over gap on its own local mount.

Readers and consumers keep using the same durable view names; each view's
``snapshot_id`` and ``ack_seq`` are replicated with the same identities, so an
old cursor continues on the new instance and unacknowledged ranges redeliver
at-least-once exactly as after a local restart.

A ready-made multi-process acceptance scenario lives at
``scripts/dual_instance_e2e.py``. In an environment without a container runtime
it realizes the four containers as isolated OS processes -- two index nodes
(separate SQLite files, HTTP ports, logs and configs), two filesystem writer
processes -- each using its own symlink mount alias of one shared logical tree,
plus an independent replicator, read/ack consumers and request-id clients. It
interleaves the switch with replicator SIGKILL/restart, a truncated torn WAL
frame on the standby, a SIGKILL + partial WAL tail on the primary, GC /
checkpoint / VACUUM storms, and restarts of both the promoted and retired
instances, then audits the complete journal and verifies every change and
request id applied exactly once and the final tree matches an independent
``os.walk`` manifest::

    python3 scripts/dual_instance_e2e.py --quick --workdir /tmp/dual-e2e
    # full stress profile (more load and longer fault windows):
    python3 scripts/dual_instance_e2e.py --workdir /tmp/dual-e2e-full

The fast in-process cluster tests in
``tests/persistence/test_replication.py`` exercise the same protocol over real
loopback HTTP sockets; the subprocess scenario is wrapped by
``tests/persistence/test_failover_e2e.py`` and runs with
``WATCHDOG_RUN_DUAL_E2E=1``.

Inspection batches and reports
------------------------------

A fixed view answers "what did this sub-directory contain at a point in
time?", but an inspection workflow also needs to *record* per-file work results
and *publish* a complete report backed by one consistent state. The
:class:`~watchdog.persistence.inspection.InspectionController` (also reachable
as :attr:`~watchdog.persistence.store.SnapshotStore.inspection` and through
small methods on the store) layers that onto a single index instance:

.. code-block:: python

    from watchdog.persistence import SnapshotStore

    store = SnapshotStore("/var/lib/index/state.db", "/srv/tree")
    batch = store.open_inspection_batch("docs")     # relative sub-directory
    for file in store.inspection_manifest(batch.batch_id).files:
        verdict = inspect("/srv/tree/" + file.path)
        store.record_inspection_result(batch.batch_id, file.path, verdict)
    report = store.publish_inspection_report(batch.batch_id)
    later = store.get_inspection_report(report.report_id)

A batch materializes the files of the relative directory and every nested
sub-directory (relative path, size, modification time; directories themselves
are not inspected). The manifest is fixed at creation, so later changes never
alter it.

Recording the same textual result twice succeeds; recording a *different*
result for the same file raises
:class:`~watchdog.persistence.inspection.InspectionConflict`. Publication
requires a verdict for every listed file and rejects a *stale* batch: any
committed change since creation that affects a file in scope, adds one, or
removes one, makes the batch stale. A directory's own metadata (size/mtime),
creation of an empty sub-directory, and changes outside the scope never stale
it. The report copies its manifest and results into report-owned rows inside
one transaction, so later changes, reclamation, checkpoint or vacuum cannot
alter it; retrying a publication returns the original report id.

When a batch went stale, past work is preserved:

.. code-block:: python

    outcome = store.reopen_inspection_batch(batch.batch_id)
    # outcome.batch is a new batch at the current state; outcome.carried lists
    # files whose old verdict still applies; outcome.reset lists files that
    # must be inspected again.

A verdict is carried over only when the file is still listed with exactly the
attributes that were inspected *and* no committed change touched its path since
the original batch was created. A file deleted and recreated under the same
name, a file modified and restored to the identical size/mtime, and a newly
created file all require fresh work; a removed file is absent from the new
manifest. The original batch keeps its manifest and results, and a published
report remains readable.

This discrimination does not depend on the change log still being retained. Every
committed change atomically updates a durable per-path marker
(``path_versions``: newest generation, newest operation, newest deletion and
its entry type). Reclamation of the log therefore never erases the evidence a
batch needs, even after ordinary consumers acknowledged the changes away.

Over the index HTTP API the same workflow is available as
``POST /v1/inspections``, ``GET /v1/inspections/{id}/manifest``,
``POST /v1/inspections/{id}/results``, ``POST /v1/inspections/{id}/publish``,
``POST /v1/inspections/{id}/reopen`` and ``GET /v1/reports/{id}``. Staleness,
missing results and conflicting verdicts map to non-retryable ``409``
responses; unknown batches and reports are ``404``.

