""":mod:`watchdog.persistence.watcher`
:synopsis: High-level service wiring a watchdog observer to the durable store.

:class:`PersistentDirectoryWatcher` combines a native watchdog observer with a
:class:`~watchdog.persistence.store.SnapshotStore`:

* observed file-system events are translated to content-free state changes and
  durably appended;
* an :class:`~watchdog.events.EventsLostEvent` triggers a background
  :class:`~watchdog.persistence.reconcile.Reconciler` run that re-scans the
  tree and lets consumers converge;
* optional background WAL checkpointing and database vacuuming keep the
  database compact without changing the result of any open view.

The service is thread-safe. Reads through views typically happen on consumer
threads while the observer thread writes.
"""

from __future__ import annotations

import logging
import os
import threading
from typing import TYPE_CHECKING

from watchdog.events import (
    EVENT_TYPE_CREATED,
    EVENT_TYPE_DELETED,
    EVENT_TYPE_EVENTS_LOST,
    EVENT_TYPE_MODIFIED,
    EVENT_TYPE_MOVED,
    FileSystemEventHandler,
)
from watchdog.persistence.reconcile import Reconciler, ReconcileResult
from watchdog.persistence.scanner import DirEntry, normalize_relative_path, scan_tree
from watchdog.persistence.store import (
    OP_CREATED,
    OP_DELETED,
    OP_MODIFIED,
    SOURCE_WATCH,
    ChangeRecord,
    NodeFenced,
    PersistenceError,
    SnapshotStore,
    ViewHandle,
)

if TYPE_CHECKING:
    from watchdog.events import FileSystemEvent
    from watchdog.observers.api import BaseObserver

logger = logging.getLogger(__name__)


class _StoreEventHandler(FileSystemEventHandler):
    """Translate watchdog events into durable store changes."""

    def __init__(self, watcher: PersistentDirectoryWatcher) -> None:
        self._watcher = watcher

    def on_any_event(self, event: FileSystemEvent) -> None:
        watcher = self._watcher
        # A standby instance runs its observer (so its local mount is live) but
        # must not commit observed events: only the active instance's logical
        # stream is replicated. At promotion the gate opens and a reconcile
        # closes any gap from the cut-over window.
        if not watcher.ingest_enabled:
            return
        if event.event_type == EVENT_TYPE_EVENTS_LOST:
            watcher.request_reconcile()
            return

        # Paths inside an in-flight batch withhold/return are owned by the
        # batch saga: its single terminal transaction publishes the canonical
        # all-or-nothing transition, so the self-induced renames must not be
        # recorded as per-path watch changes that could expose a partial batch.
        if self._event_is_gated(event):
            logger.debug("suppressing observer event for batch-managed path: %r", event)
            return

        root = watcher.root
        try:
            if event.event_type == EVENT_TYPE_MOVED:
                src = normalize_relative_path(root, event.src_path)
                dest = normalize_relative_path(root, event.dest_path)
                if src == ".":
                    # A move of the watched root itself is out of scope.
                    return
                watcher.record_moved(src, dest, is_directory=event.is_directory)
                return

            path = normalize_relative_path(root, event.src_path)
            if path == ".":
                # Events on the watched root directory do not describe an entry
                # of the directory state; only its contents are tracked.
                return
            if event.event_type == EVENT_TYPE_DELETED:
                watcher.record_change(
                    OP_DELETED,
                    path,
                    None,
                    entry_type=("directory" if event.is_directory else "file"),
                )
            elif event.event_type == EVENT_TYPE_CREATED:
                entry = watcher.stat_path(event.src_path)
                if entry is None:
                    # Disappeared between event and stat: a reconcile pass (or a
                    # later delete event) will correct the state.
                    logger.debug("created event for vanished path %s", path)
                    return
                watcher.record_change(OP_CREATED, path, entry)
            elif event.event_type == EVENT_TYPE_MODIFIED:
                entry = watcher.stat_path(event.src_path)
                if entry is None:
                    return
                watcher.record_change(OP_MODIFIED, path, entry)
            else:
                # closed/open/attrib events carry no state the directory view
                # records; attrib changes that affect mtime arrive as modified.
                return
        except NodeFenced:
            # The node was fenced mid-event (switch cut-over). The event is
            # intentionally not committed here; the new active instance runs a
            # reconcile after promotion and converges the tree.
            logger.debug("event %r dropped: instance is write-fenced", event)
        except PersistenceError:
            raise
        except OSError as exc:
            # Races with deletion are expected; anything else is logged rather
            # than killing the observer dispatch thread.
            logger.warning("failed to persist event %r: %s", event, exc)

    def _event_is_gated(self, event: FileSystemEvent) -> bool:
        """Whether any in-root path of *event* is batch-managed right now."""
        gate = getattr(self._watcher.store, "hold_gate", None)
        if gate is None:
            return False
        root = self._watcher.root
        candidates: list[str] = []
        try:
            candidates.append(normalize_relative_path(root, event.src_path))
            if event.event_type == EVENT_TYPE_MOVED and getattr(event, "dest_path", None):
                candidates.append(normalize_relative_path(root, event.dest_path))
        except (OSError, ValueError):
            return False
        return any(gate.is_managed(path) for path in candidates if path != ".")


class PersistentDirectoryWatcher:
    """Recursive directory watcher with persistent snapshots and change views.

    :param root: Directory to watch recursively.
    :param db_path: SQLite database path used for durable state.
    :param observer: Optional pre-built observer (e.g. a
        :class:`~watchdog.observers.polling.PollingObserver` in tests).
    :param bootstrap: Whether to scan the tree on start when the database is
        empty, so the first view starts from real state.
    :param maintenance_interval: If set, run a WAL checkpoint (and a vacuum
        when the WAL grows past ``vacuum_wal_bytes``) this often, in seconds.
        ``None`` disables the background maintenance thread.
    :param vacuum_wal_bytes: WAL size threshold that triggers a vacuum.
    """

    def __init__(
        self,
        root: str,
        db_path: str | None = None,
        *,
        store: SnapshotStore | None = None,
        observer: BaseObserver | None = None,
        bootstrap: bool = True,
        maintenance_interval: float | None = 30.0,
        vacuum_wal_bytes: int = 4 * 1024 * 1024,
        ingest_enabled: bool = True,
        logical_root_id: str | None = None,
        node_id: str | None = None,
    ) -> None:
        self.root = os.path.abspath(root)
        if not os.path.isdir(self.root):
            raise FileNotFoundError(self.root)
        if store is not None:
            self.store = store
            db_path = store.db_path
        else:
            if db_path is None:
                raise PersistenceError("either db_path or an injected store is required")
            self.store = SnapshotStore(
                db_path,
                self.root,
                logical_root_id=logical_root_id,
                node_id=node_id,
            )
        self._db_path = db_path
        if observer is None:
            from watchdog.observers import Observer

            observer = Observer()
        self._observer = observer
        self._handler = _StoreEventHandler(self)
        self._watch = None
        self._bootstrap = bootstrap
        # When False the observer keeps running but its events are not committed
        # (standby role before promotion).
        self._ingest_enabled = bool(ingest_enabled)

        self._reconcile_lock = threading.Lock()
        self._reconcile_requested = threading.Event()
        self._reconcile_thread: threading.Thread | None = None
        self._last_reconcile: ReconcileResult | None = None

        self._maintenance_interval = maintenance_interval
        self._vacuum_wal_bytes = vacuum_wal_bytes
        self._stop_event = threading.Event()
        self._maintenance_thread: threading.Thread | None = None

    # ------------------------------------------------------------------ lifecycle

    @property
    def ingest_enabled(self) -> bool:
        """Whether observed filesystem events are committed to the store."""
        return self._ingest_enabled

    @ingest_enabled.setter
    def ingest_enabled(self, value: bool) -> None:
        self._ingest_enabled = bool(value)

    def start(self) -> None:
        """Start watching, bootstrapping state from a scan when the DB is empty."""
        if self._bootstrap and self.store.high_watermark() == 0 and not self.store.current_entries():
            scanned = scan_tree(self.root)
            if scanned:
                self.store.reconcile(scanned)
        self._watch = self._observer.schedule(self._handler, self.root, recursive=True)
        self._observer.start()
        if self._maintenance_interval is not None:
            self._maintenance_thread = threading.Thread(
                target=self._maintenance_loop,
                name="persistent-watcher-maintenance",
                daemon=True,
            )
            self._maintenance_thread.start()

    def stop(self) -> None:
        """Stop the observer and background threads (database stays open)."""
        self._stop_event.set()
        self._observer.stop()
        self._observer.join()
        if self._maintenance_thread is not None:
            self._maintenance_thread.join(timeout=5)
            self._maintenance_thread = None
        if self._reconcile_thread is not None:
            self._reconcile_thread.join(timeout=10)
            self._reconcile_thread = None

    def close(self) -> None:
        """Stop the service and close the database."""
        self.stop()
        self.store.close()

    def __enter__(self) -> PersistentDirectoryWatcher:
        self.start()
        return self

    def __exit__(self, *_exc: object) -> None:
        self.close()

    # ------------------------------------------------------------------ writes

    def stat_path(self, full_path: str) -> DirEntry | None:
        """Stat a live path without following symlinks; ``None`` if gone."""
        try:
            st = os.lstat(full_path)
        except FileNotFoundError:
            return None
        relative = normalize_relative_path(self.root, full_path)
        return DirEntry.from_stat(relative, st)

    def record_change(
        self,
        operation: str,
        path: str,
        entry: DirEntry | None,
        *,
        source: str = SOURCE_WATCH,
        entry_type: str | None = None,
    ) -> int:
        """Persist a single state change; see :meth:`SnapshotStore.record_change`."""
        return self.store.record_change(operation, path, entry, source=source, entry_type=entry_type)

    def record_moved(self, src: str, dest: str, *, is_directory: bool) -> int:
        """Persist a move as a deletion plus a creation at the destination."""
        full_dest = os.path.join(self.root, dest)
        entry = self.stat_path(full_dest)
        batch: list[tuple[str, str, DirEntry | None, str, str | None]] = [
            (OP_DELETED, src, None, SOURCE_WATCH, "directory" if is_directory else "file")
        ]
        if entry is not None:
            batch.append((OP_CREATED, dest, entry, SOURCE_WATCH, None))
        return self.store.append_changes(batch)

    # ------------------------------------------------------------------ views

    def create_view(self, name: str) -> ViewHandle:
        """Create a named fixed view at the current state."""
        return self.store.create_view(name)

    def open_view(self, name: str) -> ViewHandle:
        """Reopen a durable named view after restart or close."""
        return self.store.open_view(name)

    # ------------------------------------------------------------------ reconciliation

    def request_reconcile(self) -> None:
        """Schedule a background reconciliation after an events-lost signal.

        Requests are coalesced: if a reconciliation run is already in flight,
        a single follow-up run is scheduled when it finishes.
        """
        with self._reconcile_lock:
            if self._reconcile_thread is not None and self._reconcile_thread.is_alive():
                self._reconcile_requested.set()
                return
            self._reconcile_thread = threading.Thread(
                target=self._reconcile_loop,
                name="persistent-watcher-reconcile",
                daemon=True,
            )
            self._reconcile_requested.set()
            self._reconcile_thread.start()

    def _reconcile_loop(self) -> None:
        # Run at least once; rerun while new lost-event signals accumulated.
        while self._reconcile_requested.wait(timeout=None):
            self._reconcile_requested.clear()
            try:
                self._last_reconcile = Reconciler(self.store).run()
            except Exception:  # pragma: no cover - defensive
                logger.exception("reconciliation failed")
            if not self._reconcile_requested.is_set():
                break

    def reconcile_now(self) -> ReconcileResult:
        """Run reconciliation synchronously and return its result."""
        result = Reconciler(self.store).run()
        self._last_reconcile = result
        return result

    @property
    def last_reconcile(self) -> ReconcileResult | None:
        """Result of the most recent reconciliation run, if any."""
        return self._last_reconcile

    def wait_for_reconcile(self, timeout: float = 10.0) -> ReconcileResult | None:
        """Block until a scheduled background reconciliation finishes."""
        thread = self._reconcile_thread
        if thread is not None:
            thread.join(timeout=timeout)
        return self._last_reconcile

    # ------------------------------------------------------------------ maintenance

    def _maintenance_loop(self) -> None:
        interval = self._maintenance_interval
        assert interval is not None
        while not self._stop_event.wait(interval):
            try:
                self.run_maintenance()
            except Exception:  # pragma: no cover - defensive
                logger.exception("background maintenance failed")

    def run_maintenance(self) -> None:
        """Checkpoint the WAL and vacuum it when it grows past the threshold.

        Both operations preserve table contents and therefore cannot alter the
        result of any open view.
        """
        self.store.garbage_collect()
        self.store.checkpoint()
        wal_path = f"{self.store.db_path}-wal"
        try:
            wal_size = os.path.getsize(wal_path)
        except OSError:
            wal_size = 0
        if wal_size >= self._vacuum_wal_bytes:
            self.store.vacuum()
            self.store.checkpoint()

    # ------------------------------------------------------------------ test/inspection helpers

    def pending_changes(self, view: ViewHandle) -> list[ChangeRecord]:
        """Drain and return currently unread folded changes for *view*."""
        return view.read_changes()
