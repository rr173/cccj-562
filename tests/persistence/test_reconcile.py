"""Tests for :mod:`watchdog.persistence.reconcile`.

The directory scan is scripted so reconciliation can be driven deterministically,
including scans that race against concurrent observed changes.
"""

from __future__ import annotations

import os
from collections.abc import Iterator

import pytest

from watchdog.persistence.reconcile import Reconciler, ReconcileResult, converge_scan
from watchdog.persistence.scanner import TYPE_DIRECTORY, TYPE_FILE, DirEntry
from watchdog.persistence.store import (
    OP_CREATED,
    OP_DELETED,
    OP_MODIFIED,
    SnapshotStore,
)


def entry(path: str, etype: str = TYPE_FILE, size: int = 1, mtime: int = 1) -> DirEntry:
    return DirEntry(path, etype, size, mtime)


@pytest.fixture
def store(tmp_path: str) -> Iterator[SnapshotStore]:
    directory = os.path.join(tmp_path, "tree")
    os.makedirs(directory)
    s = SnapshotStore(os.path.join(tmp_path, "state.db"), directory)
    yield s
    s.close()


class TestReconciliation:
    def test_repairs_missed_creation_and_deletion(self, store: SnapshotStore) -> None:
        # Persisted state believes a and b exist; reality dropped b and added c.
        store.reconcile({"a": entry("a"), "b": entry("b")})
        reality = {"a": entry("a"), "c": entry("c")}
        result = Reconciler(store, scanner=lambda _root: reality).run()

        assert result.converged is True
        operations = {(r.operation, r.path) for r in result.changes}
        assert (OP_DELETED, "b") in operations
        assert (OP_CREATED, "c") in operations
        assert set(store.current_entries()) == {"a", "c"}

    def test_converges_when_already_in_sync(self, store: SnapshotStore) -> None:
        state = {"a": entry("a")}
        store.reconcile(state)
        result = Reconciler(store, scanner=lambda _root: state).run()
        assert result.change_count == 0
        assert result.converged is True

    def test_stale_scan_does_not_overwrite_newer_observed_state(self, store: SnapshotStore) -> None:
        # Baseline: file f exists with size 1 / mtime 1.
        store.reconcile({"f": entry("f", size=1, mtime=1)})
        view = store.create_view("v")

        # An observed event (the kind inotify still delivered) bumps f to size 9
        # with a newer mtime.
        store.record_change(OP_MODIFIED, "f", entry("f", size=9, mtime=9))

        # The scan was taken before that event and still reports the stale state.
        stale_scan = {"f": entry("f", size=1, mtime=1)}
        result = Reconciler(store, scanner=lambda _root: stale_scan).run()

        # f must not have been rolled back to the stale scan result.
        assert store.current_entries()["f"].size == 9
        assert all(r.path != "f" for r in result.changes)
        # The view sees the size-9 modification exactly once.
        read = view.read_changes()
        assert len(read) == 1
        assert read[0].operation == OP_MODIFIED
        assert read[0].entry is not None and read[0].entry.size == 9

    def test_concurrent_change_forces_another_round(self, store: SnapshotStore) -> None:
        store.reconcile({"a": entry("a")})
        scan_states = [
            {"a": entry("a"), "b": entry("b")},  # round 1: missed b
            {"a": entry("a", size=42), "b": entry("b"), "c": entry("c")},  # round 2 picks c
        ]
        index = {"n": 0}

        def scanner(_root: str) -> dict[str, DirEntry]:
            state = scan_states[min(index["n"], len(scan_states) - 1)]
            return dict(state)

        # Inject an observed change between rounds to prove drift handling.
        original_reconcile = store.reconcile
        calls = {"n": 0}

        def wrapped(scanned: dict[str, DirEntry]) -> list:
            calls["n"] += 1
            if calls["n"] == 1:
                index["n"] = 1
                # A change lands after the first scan began but before round 2.
                store.record_change(OP_MODIFIED, "a", entry("a", size=42))
            return original_reconcile(scanned)

        setattr(store, "reconcile", wrapped)
        result = Reconciler(store, max_rounds=5, scanner=scanner).run()
        assert result.rounds >= 2
        assert store.current_entries()["a"].size == 42
        assert set(store.current_entries()) == {"a", "b", "c"}

    def test_round_cap_guarantees_forward_progress(self, store: SnapshotStore) -> None:
        store.reconcile({"a": entry("a")})
        # Every round sees fresh drift, simulating a very busy tree.
        counter = {"n": 0}

        def scanner(_root: str) -> dict[str, DirEntry]:
            counter["n"] += 1
            return {"a": entry("a"), f"f{counter['n']}": entry(f"f{counter['n']}")}

        result = Reconciler(store, max_rounds=3, scanner=scanner).run()
        assert result.rounds == 3
        assert result.converged is False
        # The final scan's correction is always applied.
        assert f"f{counter['n']}" in store.current_entries()

    def test_reconcile_after_simulated_events_lost(self, store: SnapshotStore) -> None:
        # A view captured state, then events were lost. Reconciliation must let
        # the consumer eventually converge on the real tree.
        store.reconcile({"keep": entry("keep"), "gone": entry("gone")})
        view = store.create_view("v")
        reality = {"keep": entry("keep", size=5), "new": entry("new")}

        result = Reconciler(store, scanner=lambda _root: reality).run()
        assert result.converged is True
        delivered = view.read_changes()
        paths = {r.path for r in delivered}
        assert {"gone", "new", "keep"} <= paths
        # Current persisted state matches reality exactly.
        assert store.current_entries() == reality

    def test_converge_scan_helper(self, store: SnapshotStore) -> None:
        result = converge_scan(store, max_rounds=2, scanner=lambda _root: {})
        assert isinstance(result, ReconcileResult)

    def test_type_change_repaired_as_delete_and_create(self, store: SnapshotStore) -> None:
        store.reconcile({"t": entry("t", TYPE_FILE, mtime=1)})
        reality = {"t": entry("t", TYPE_DIRECTORY, mtime=2)}
        result = Reconciler(store, scanner=lambda _root: reality).run()
        operations = [(r.operation, r.path) for r in result.changes if r.path == "t"]
        assert operations == [(OP_DELETED, "t"), (OP_CREATED, "t")]
        assert store.current_entries()["t"].entry_type == TYPE_DIRECTORY
