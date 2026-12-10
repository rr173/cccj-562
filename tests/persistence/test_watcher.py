"""Integration tests for :mod:`watchdog.persistence.watcher`.

These tests use the real watchdog :class:`PollingObserver` against a live
directory tree, drive controlled concurrent changes, and verify the persisted
state against an independent ``os.walk``/``os.lstat`` manifest. They cover the
end-to-end lifecycle: bootstrap, live change capture, events-lost
reconciliation, background maintenance, and crash-style reopen.
"""

from __future__ import annotations

import contextlib
import os
import threading
import time
from collections.abc import Callable

import pytest

from watchdog.events import EventsLostEvent
from watchdog.observers.polling import PollingObserver
from watchdog.persistence.scanner import TYPE_FILE, DirEntry, normalize_relative_path
from watchdog.persistence.store import (
    OP_CREATED,
    OP_DELETED,
    SnapshotStore,
)
from watchdog.persistence.watcher import PersistentDirectoryWatcher

POLL_INTERVAL = 0.05


def independent_manifest(root: str) -> dict[str, DirEntry]:
    """Ground-truth directory state built without any persistence code."""
    manifest: dict[str, DirEntry] = {}
    for dirpath, dirnames, filenames in os.walk(root):
        for name in dirnames + filenames:
            full = os.path.join(dirpath, name)
            st = os.lstat(full)
            relative = normalize_relative_path(root, full)
            manifest[relative] = DirEntry.from_stat(relative, st)
    return manifest


def wait_until(predicate: Callable[[], bool], timeout: float = 5.0, interval: float = 0.02) -> None:
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        if predicate():
            return
        time.sleep(interval)
    raise AssertionError("condition not met before timeout")


@pytest.fixture
def paths(tmp_path: str) -> tuple[str, str]:
    root = os.path.join(tmp_path, "tree")
    os.makedirs(root)
    database = os.path.join(tmp_path, "state.db")
    return root, database


def make_watcher(root: str, database: str) -> PersistentDirectoryWatcher:
    observer = PollingObserver(timeout=POLL_INTERVAL)
    return PersistentDirectoryWatcher(root, database, observer=observer, maintenance_interval=None)


class TestWatcherLifecycle:
    def test_bootstrap_captures_existing_tree(self, paths: tuple[str, str]) -> None:
        root, database = paths
        os.makedirs(os.path.join(root, "sub"))
        with open(os.path.join(root, "a.txt"), "w") as handle:
            handle.write("hello")
        watcher = make_watcher(root, database)
        watcher.start()
        try:
            wait_until(lambda: watcher.store.current_entries() == independent_manifest(root))
        finally:
            watcher.close()

    def test_live_changes_are_persisted(self, paths: tuple[str, str]) -> None:
        root, database = paths
        watcher = make_watcher(root, database)
        watcher.start()
        try:
            with open(os.path.join(root, "new.txt"), "w") as handle:
                handle.write("data")
            os.makedirs(os.path.join(root, "newdir"))
            wait_until(lambda: {"new.txt", "newdir"} <= set(watcher.store.current_entries()))

            os.remove(os.path.join(root, "new.txt"))
            wait_until(lambda: "new.txt" not in watcher.store.current_entries())

            assert watcher.store.current_entries() == independent_manifest(root)
        finally:
            watcher.close()

    def test_view_survives_database_reopen(self, paths: tuple[str, str]) -> None:
        root, database = paths
        watcher = make_watcher(root, database)
        watcher.start()
        try:
            with open(os.path.join(root, "f"), "w") as handle:
                handle.write("one")
            wait_until(lambda: "f" in watcher.store.current_entries())
            view = watcher.create_view("consumer")
            view.ack(watcher.store.high_watermark())

            for index in range(3):
                with open(os.path.join(root, f"g{index}"), "w") as handle:
                    handle.write(str(index))
            wait_until(lambda: watcher.store.high_watermark() >= view.ack_seq + 3)
        finally:
            watcher.close()

        # Reopen with a brand-new watcher/process against the same database.
        watcher2 = make_watcher(root, database)
        watcher2.start()
        try:
            reopened = watcher2.open_view("consumer")
            delivered = reopened.read_changes()
            assert {r.path for r in delivered} == {"g0", "g1", "g2"}
        finally:
            watcher2.close()


class TestConcurrentChanges:
    def test_concurrent_writer_converges_to_manifest(self, paths: tuple[str, str]) -> None:
        root, database = paths
        watcher = make_watcher(root, database)
        watcher.start()
        stop = threading.Event()
        errors: list[Exception] = []

        def writer() -> None:
            try:
                index = 0
                while not stop.is_set():
                    name = f"w{index % 20}"
                    path = os.path.join(root, name)
                    with open(path, "w") as handle:
                        handle.write(str(index))
                    if index % 7 == 0:
                        with contextlib.suppress(FileNotFoundError):
                            os.remove(os.path.join(root, f"w{(index + 3) % 20}"))
                    index += 1
                    time.sleep(0.002)
            except Exception as exc:  # pragma: no cover - failure capture
                errors.append(exc)

        thread = threading.Thread(target=writer)
        thread.start()
        try:
            time.sleep(1.0)
            # Reconcile while the writer keeps mutating the tree.
            result = watcher.reconcile_now()
            assert result.end_seq >= result.start_seq
        finally:
            stop.set()
            thread.join()
            watcher.close()
        assert not errors
        # After quiescence a final reconcile must match the real tree exactly.
        watcher = make_watcher(root, database)
        watcher.start()
        try:
            watcher.reconcile_now()
            assert watcher.store.current_entries() == independent_manifest(root)
        finally:
            watcher.close()

    def test_reconcile_during_changes_keeps_newer_observed_state(self, paths: tuple[str, str]) -> None:
        root, database = paths
        watcher = make_watcher(root, database)
        watcher.start()
        try:
            target = os.path.join(root, "hot")
            with open(target, "w") as handle:
                handle.write("0")
            wait_until(lambda: "hot" in watcher.store.current_entries())

            stop = threading.Event()

            def churn() -> None:
                index = 0
                while not stop.is_set():
                    with open(target, "w") as handle:
                        handle.write(str(index))
                    index += 1
                    time.sleep(0.001)

            thread = threading.Thread(target=churn)
            thread.start()
            try:
                for _ in range(5):
                    watcher.reconcile_now()
                # The persisted entry must always be a real observed state -- a
                # regular file with a non-negative size -- never a fabricated
                # type or a value the file never had.
                observed = watcher.store.current_entries()["hot"]
                assert observed.entry_type == TYPE_FILE
                assert observed.size >= 0
            finally:
                stop.set()
                thread.join()
            watcher.reconcile_now()
            assert watcher.store.current_entries() == independent_manifest(root)
        finally:
            watcher.close()


class TestEventsLost:
    def test_events_lost_triggers_background_reconcile(self, paths: tuple[str, str]) -> None:
        root, database = paths
        watcher = make_watcher(root, database)
        watcher.start()
        try:
            with open(os.path.join(root, "known"), "w") as handle:
                handle.write("x")
            wait_until(lambda: "known" in watcher.store.current_entries())

            # Pause the observer, then make changes it will never report.
            watcher._observer.stop()  # noqa: SLF001
            watcher._observer.join()
            os.makedirs(os.path.join(root, "missed_dir"))
            with open(os.path.join(root, "missed_dir", "f"), "w") as handle:
                handle.write("recovered")
            os.remove(os.path.join(root, "known"))

            # The store has not learned about the missed changes yet.
            assert "known" in watcher.store.current_entries()
            watcher._handler.on_any_event(EventsLostEvent(root, is_directory=True))  # noqa: SLF001
            result = watcher.wait_for_reconcile(timeout=10)
            assert result is not None
            assert watcher.store.current_entries() == independent_manifest(root)
            assert "known" not in watcher.store.current_entries()
            assert watcher.store.current_entries()["missed_dir/f"].entry_type == TYPE_FILE
        finally:
            watcher.close()

    def test_consumer_converges_after_events_lost(self, paths: tuple[str, str]) -> None:
        root, database = paths
        watcher = make_watcher(root, database)
        watcher.start()
        try:
            with open(os.path.join(root, "gone"), "w") as handle:
                handle.write("x")
            wait_until(lambda: "gone" in watcher.store.current_entries())
            view = watcher.create_view("c")
            view.ack(watcher.store.high_watermark())

            # Pause the observer so the following changes are genuinely missed.
            watcher._observer.stop()  # noqa: SLF001
            watcher._observer.join()
            os.remove(os.path.join(root, "gone"))
            with open(os.path.join(root, "arrived"), "w") as handle:
                handle.write("y")

            # The store still believes the old state; reconciliation repairs it.
            assert "gone" in watcher.store.current_entries()
            watcher._handler.on_any_event(EventsLostEvent(root, is_directory=True))  # noqa: SLF001
            result = watcher.wait_for_reconcile(timeout=10)
            assert result is not None
            wait_until(lambda: watcher.store.current_entries() == independent_manifest(root))

            delivered = {(r.operation, r.path) for r in view.read_changes()}
            assert (OP_DELETED, "gone") in delivered
            assert (OP_CREATED, "arrived") in delivered
        finally:
            watcher.close()


class TestMaintenanceAndCrash:
    def test_maintenance_does_not_disturb_open_views(self, paths: tuple[str, str]) -> None:
        root, database = paths
        watcher = make_watcher(root, database)
        watcher.start()
        try:
            for index in range(20):
                with open(os.path.join(root, f"f{index}"), "w") as handle:
                    handle.write("x" * (index + 1))
            wait_until(lambda: len(watcher.store.current_entries()) == 20)
            view = watcher.create_view("hold")
            snapshot_before = view.snapshot_entries()

            watcher.store.checkpoint()
            watcher.store.vacuum()
            watcher.store.checkpoint()

            assert view.snapshot_entries() == snapshot_before
            assert watcher.store.journal_mode() == "wal"
        finally:
            watcher.close()

    def test_crash_reopen_preserves_committed_views(self, paths: tuple[str, str]) -> None:
        root, database = paths
        watcher = make_watcher(root, database)
        watcher.start()
        try:
            # Anchor the view before the changes so every change is unread history.
            view = watcher.create_view("durable")
            assert view.read_changes() == []
            for index in range(5):
                with open(os.path.join(root, f"f{index}"), "w") as handle:
                    handle.write(str(index))
            wait_until(lambda: len(watcher.store.current_entries()) == 5)
            # Do not acknowledge: simulating a crash before the consumer acks.
            unacked = view.read_changes()
            assert {r.path for r in unacked} == {f"f{index}" for index in range(5)}
        finally:
            # Hard close without ack; the database connection is simply dropped.
            watcher.stop()
            watcher.store.close()

        reopened_store = SnapshotStore.reopen(database, root)
        try:
            assert {v.name for v in reopened_store.list_views()} == {"durable"}
            redelivered = reopened_store.open_view("durable").read_changes()
            assert {r.path for r in redelivered} == {f"f{index}" for index in range(5)}
            assert reopened_store.current_entries() == independent_manifest(root)
        finally:
            reopened_store.close()
