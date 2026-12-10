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
