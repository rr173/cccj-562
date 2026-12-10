`watchdog.persistence`
======================

Durable directory snapshots, an append-only change log and reopenable consumer
views for recursive directory monitoring. See :doc:`persistence` for the
design and usage notes.

.. automodule:: watchdog.persistence
   :members:
   :show-inheritance:

.. autoclass:: watchdog.persistence.store.SnapshotStore
   :members:
   :show-inheritance:

.. autoclass:: watchdog.persistence.store.ViewHandle
   :members:
   :show-inheritance:

.. autoclass:: watchdog.persistence.store.ChangeRecord
   :members:
   :show-inheritance:

.. autoclass:: watchdog.persistence.scanner.DirEntry
   :members:
   :show-inheritance:

.. autoclass:: watchdog.persistence.reconcile.Reconciler
   :members:
   :show-inheritance:

.. autoclass:: watchdog.persistence.reconcile.ReconcileResult
   :members:
   :show-inheritance:

.. autoclass:: watchdog.persistence.watcher.PersistentDirectoryWatcher
   :members:
   :show-inheritance:
