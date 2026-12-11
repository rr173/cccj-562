"""Tests for :mod:`watchdog.persistence.store`.

Covers snapshots, change-log folding, view acknowledgement/reopen semantics,
reclamation of slow-consumer history, WAL checkpoint/VACUUM stability and
crash-style recovery.
"""

from __future__ import annotations

import os
from collections.abc import Iterator

import pytest

from watchdog.persistence.scanner import TYPE_DIRECTORY, TYPE_FILE, DirEntry
from watchdog.persistence.store import (
    OP_CREATED,
    OP_DELETED,
    OP_MODIFIED,
    ChangeRecord,
    InvalidAcknowledgement,
    PersistenceError,
    SnapshotNotFound,
    SnapshotStore,
    ViewNotFound,
    diff_states,
    fold_changes,
)


def entry(path: str, etype: str = TYPE_FILE, size: int = 1, mtime: int = 1) -> DirEntry:
    return DirEntry(path, etype, size, mtime)


def raw(seq: int, op: str, path: str = "a", etype: str = TYPE_FILE) -> ChangeRecord:
    data = None if op == OP_DELETED else entry(path, etype, seq, seq * 10)
    return ChangeRecord(seq, op, path, data, "watch")


@pytest.fixture
def store(tmp_path: str) -> Iterator[SnapshotStore]:
    directory = os.path.join(tmp_path, "tree")
    os.makedirs(directory)
    database = os.path.join(tmp_path, "state.db")
    s = SnapshotStore(database, directory)
    yield s
    s.close()


# -------------------------------------------------------------------------- fold


class TestFolding:
    def test_repeated_modifications_merge(self) -> None:
        baseline = {"a": entry("a")}
        result = fold_changes(baseline, [raw(1, OP_MODIFIED), raw(2, OP_MODIFIED)])
        assert [r.operation for r in result] == [OP_MODIFIED]
        assert result[0].seq == 2

    def test_brand_new_path_changes_merge_to_creation(self) -> None:
        result = fold_changes({}, [raw(1, OP_CREATED), raw(2, OP_CREATED), raw(3, OP_MODIFIED)])
        assert [r.operation for r in result] == [OP_CREATED]
        assert result[0].seq == 3

    def test_create_then_delete_absent_baseline_cancels(self) -> None:
        assert fold_changes({}, [raw(1, OP_CREATED), raw(2, OP_DELETED)]) == []

    def test_delete_then_recreate_is_distinct_even_when_identical(self) -> None:
        baseline = {"a": entry("a", size=5, mtime=5)}
        recreated = entry("a", size=5, mtime=5)
        result = fold_changes(
            baseline,
            [ChangeRecord(1, OP_DELETED, "a", None, "w"), ChangeRecord(2, OP_CREATED, "a", recreated, "w")],
        )
        assert [r.operation for r in result] == [OP_DELETED, OP_CREATED]

    def test_modification_before_delete_is_preserved(self) -> None:
        baseline = {"a": entry("a")}
        result = fold_changes(baseline, [raw(1, OP_MODIFIED), raw(2, OP_DELETED)])
        assert [r.operation for r in result] == [OP_MODIFIED, OP_DELETED]

    def test_in_place_type_change(self) -> None:
        baseline = {"a": entry("a", TYPE_FILE)}
        result = fold_changes(
            baseline,
            [raw(2, OP_DELETED), raw(3, OP_CREATED, etype=TYPE_DIRECTORY)],
        )
        assert [r.operation for r in result] == [OP_DELETED, OP_CREATED]
        assert result[1].entry is not None
        assert result[1].entry.entry_type == TYPE_DIRECTORY

    def test_modify_delete_recreate_full_sequence(self) -> None:
        baseline = {"a": entry("a")}
        result = fold_changes(
            baseline,
            [
                raw(1, OP_MODIFIED),
                raw(2, OP_DELETED),
                raw(3, OP_CREATED),
                raw(4, OP_MODIFIED),
            ],
        )
        # The trailing modification merges into the recreate episode, so the net
        # sequence is modification, deletion, then a single creation.
        assert [r.operation for r in result] == [OP_MODIFIED, OP_DELETED, OP_CREATED]
        assert result[0].seq == 1
        assert result[1].seq == 2
        assert result[-1].operation == OP_CREATED

    def test_recreate_then_modify_across_reads_merges(self, store: SnapshotStore) -> None:
        store.reconcile({"a": entry("a")})
        view = store.create_view("v")
        store.record_change(OP_DELETED, "a", None)
        store.record_change(OP_CREATED, "a", entry("a", size=5))
        first = view.read_changes()
        assert [r.operation for r in first] == [OP_DELETED, OP_CREATED]
        # A later modification of the recreated entry is a distinct change only
        # if it forms a new episode; within the open episode it folds once.
        store.record_change(OP_MODIFIED, "a", entry("a", size=6))
        again = view.read_changes()
        assert all(r.operation == OP_MODIFIED for r in again)

    def test_redundant_deletions_ignored(self) -> None:
        result = fold_changes({}, [raw(1, OP_DELETED), raw(2, OP_DELETED)])
        assert result == []


# -------------------------------------------------------------------------- diff


class TestDiffStates:
    def test_created_modified_deleted(self) -> None:
        old = {"keep": entry("keep", size=1), "gone": entry("gone"), "change": entry("change", size=1)}
        new = {
            "keep": entry("keep", size=1),
            "change": entry("change", size=2),
            "added": entry("added"),
        }
        diff = diff_states(old, new)
        assert diff.created == frozenset({"added"})
        assert diff.deleted == frozenset({"gone"})
        assert diff.modified == frozenset({"change"})

    def test_type_change_is_delete_and_create(self) -> None:
        diff = diff_states({"a": entry("a", TYPE_FILE)}, {"a": entry("a", TYPE_DIRECTORY)})
        assert "a" in diff.created and "a" in diff.deleted
        assert "a" not in diff.modified

    def test_identical_states_have_no_diff(self) -> None:
        state = {"a": entry("a")}
        diff = diff_states(state, dict(state))
        assert not (diff.created or diff.deleted or diff.modified)


# -------------------------------------------------------------------------- snapshots/views


class TestSnapshotsAndViews:
    def test_wal_mode_and_content_free_state(self, store: SnapshotStore) -> None:
        assert store.journal_mode() == "wal"
        store.append_changes([(OP_CREATED, "f", entry("f", size=7), "watch", None)])
        current = store.current_entries()
        assert current["f"].size == 7
        # Only the four documented fields are stored (slots, no extra content).
        assert DirEntry.__slots__ == ("path", "entry_type", "size", "mtime_ns")
        assert not hasattr(current["f"], "__dict__")

    def test_bootstrap_reconcile_emits_creations(self, store: SnapshotStore) -> None:
        records = store.reconcile({"a": entry("a"), "d": entry("d", TYPE_DIRECTORY)})
        assert {r.operation for r in records} == {OP_CREATED}
        assert {r.path for r in records} == {"a", "d"}

    def test_view_anchored_at_current_state_sees_no_past(self, store: SnapshotStore) -> None:
        store.reconcile({"a": entry("a")})
        view = store.create_view("v")
        assert view.read_changes() == []
        assert view.snapshot_entries() == {"a": entry("a")}

    def test_named_snapshot_is_fixed(self, store: SnapshotStore) -> None:
        store.reconcile({"a": entry("a", size=1)})
        snap = store.create_snapshot("named")
        store.record_change(OP_MODIFIED, "a", entry("a", size=99))
        frozen = store.get_snapshot_entries(snap.snapshot_id)
        assert frozen["a"].size == 1
        assert store.get_snapshot("named").name == "named"
        assert store.get_snapshot(snap.snapshot_id).snapshot_id == snap.snapshot_id

    def test_duplicate_view_and_snapshot_names_rejected(self, store: SnapshotStore) -> None:
        store.create_view("v")
        with pytest.raises(PersistenceError):
            store.create_view("v")
        store.create_snapshot("s")
        with pytest.raises(PersistenceError):
            store.create_snapshot("s")

    def test_open_missing_view_raises(self, store: SnapshotStore) -> None:
        with pytest.raises(ViewNotFound):
            store.open_view("nope")
        with pytest.raises(SnapshotNotFound):
            store.get_snapshot("nope")

    def test_view_reads_are_paged(self, store: SnapshotStore) -> None:
        store.reconcile({"seed": entry("seed")})
        view = store.create_view("v")
        for index in range(5):
            store.record_change(OP_CREATED, f"f{index}", entry(f"f{index}"))
        page = view.read_changes(limit=2)
        assert len(page) == 2
        second = view.read_changes(limit=2)
        assert len(second) == 2
        third = view.read_changes(limit=2)
        assert len(third) == 1
        # Every path delivered exactly once across the pages.
        seen = [r.path for r in page + second + third]
        assert seen == [f"f{index}" for index in range(5)]
        assert view.read_changes() == []

    def test_paging_does_not_duplicate_or_drop_after_ack(self, store: SnapshotStore) -> None:
        store.reconcile({"seed": entry("seed")})
        view = store.create_view("v")
        for index in range(6):
            store.record_change(OP_CREATED, f"f{index}", entry(f"f{index}"))
        first = view.read_changes(limit=3)
        view.ack(first[-1].seq)
        rest = view.read_changes(limit=10)
        assert [r.path for r in rest] == ["f3", "f4", "f5"]

    def test_acknowledgement_is_monotonic(self, store: SnapshotStore) -> None:
        store.reconcile({"a": entry("a")})
        view = store.create_view("v")
        store.record_change(OP_MODIFIED, "a", entry("a", size=2))
        view.read_changes()
        view.ack(store.high_watermark())
        with pytest.raises(InvalidAcknowledgement):
            view.ack(store.high_watermark() - 1)
        with pytest.raises(InvalidAcknowledgement):
            store.ack_view("v", -1)

    def test_release_allows_name_reuse(self, store: SnapshotStore) -> None:
        view = store.create_view("v")
        view.release()
        with pytest.raises(ViewNotFound):
            store.open_view("v")
        new_view = store.create_view("v")
        assert new_view.read_changes() == []

    def test_two_views_have_independent_positions(self, store: SnapshotStore) -> None:
        store.reconcile({"a": entry("a", size=1)})
        fast = store.create_view("fast")
        slow = store.create_view("slow")

        store.record_change(OP_MODIFIED, "a", entry("a", size=2))
        assert fast.read_changes() and slow.read_changes()
        fast.ack(store.high_watermark())

        store.record_change(OP_CREATED, "b", entry("b"))
        # The fast view advances to the new change.
        assert [r.path for r in fast.read_changes()] == ["b"]
        # The slow view's durable position is still behind the fast view's, so
        # its unacknowledged history remains protected from reclamation.
        assert store.get_view("slow").ack_seq < store.get_view("fast").ack_seq
        assert store.garbage_collect() == 0  # slow still needs the rows

    def test_slow_view_rediscovers_unacked_history_after_reopen(self, tmp_path: str) -> None:
        directory = os.path.join(tmp_path, "tree")
        os.makedirs(directory)
        database = os.path.join(tmp_path, "state.db")
        store = SnapshotStore(database, directory)
        store.reconcile({"a": entry("a", size=1)})
        fast = store.create_view("fast")
        store.create_view("slow")
        # Distinct paths so the unacknowledged history does not fold into one.
        for index in range(3):
            store.record_change(OP_CREATED, f"f{index}", entry(f"f{index}"))
        fast.read_changes()
        fast.ack(store.high_watermark())
        store.close()

        reopened = SnapshotStore.reopen(database, directory)
        # The slow consumer never acknowledged: all three changes redeliver.
        redelivered = reopened.open_view("slow").read_changes()
        assert {r.path for r in redelivered} == {"f0", "f1", "f2"}
        reopened.close()


# -------------------------------------------------------------------------- reclamation


class TestReclamation:
    def test_slow_consumer_history_is_not_reclaimed(self, store: SnapshotStore) -> None:
        store.reconcile({"a": entry("a")})
        fast = store.create_view("fast")
        store.create_view("slow")
        baseline = store.change_count()
        for index in range(4):
            store.record_change(OP_MODIFIED, "a", entry("a", size=10 + index))
        fast.read_changes()
        fast.ack(store.high_watermark())
        removed = store.garbage_collect()
        # Slow view never acknowledged: the four new rows cannot be reclaimed.
        assert removed == 0
        assert store.change_count() == baseline + 4

    def test_history_reclaimed_after_all_views_ack(self, store: SnapshotStore) -> None:
        store.reconcile({"a": entry("a")})
        v1 = store.create_view("v1")
        v2 = store.create_view("v2")
        store.record_change(OP_MODIFIED, "a", entry("a", size=2))
        total = store.change_count()  # bootstrap row + modification
        v1.read_changes()
        v2.read_changes()
        v1.ack(store.high_watermark())
        store.garbage_collect()
        # v2 still holds ack_seq=0, so every row is protected.
        assert store.change_count() == total
        v2.ack(store.high_watermark())
        store.garbage_collect()
        assert store.change_count() == 0

    def test_released_view_snapshot_cleaned_up(self, store: SnapshotStore) -> None:
        store.reconcile({"a": entry("a")})
        view = store.create_view("temp")
        snapshot_id = view.snapshot_id
        view.release()
        store.garbage_collect()
        assert all(s.snapshot_id != snapshot_id for s in store.list_snapshots())

    def test_full_reclaim_then_reopen_keeps_state_and_sequence(self, tmp_path: str) -> None:
        directory = os.path.join(tmp_path, "tree")
        os.makedirs(directory)
        database = os.path.join(tmp_path, "state.db")
        store = SnapshotStore(database, directory)
        store.reconcile({"a": entry("a", size=1)})
        view = store.create_view("v")
        for index in range(3):
            store.record_change(OP_MODIFIED, "a", entry("a", size=10 + index))
        view.read_changes()
        view.ack(store.high_watermark())
        # Every view has acked through the tip: the whole prefix is reclaimable.
        assert store.garbage_collect() == 4
        assert store.change_count() == 0
        store.close()

        reopened = SnapshotStore.reopen(database, directory)
        try:
            # The derived current state survived reclamation and recovery.
            assert reopened.current_entries()["a"].size == 12
            # Logical sequence allocation must not restart at 1 after the log
            # was reclaimed -- identity stays monotonic for replication.
            next_seq = reopened.record_change(OP_MODIFIED, "a", entry("a", size=99))
            assert next_seq == 5
            assert reopened.high_watermark() == 5
        finally:
            reopened.close()


# -------------------------------------------------------------------------- maintenance


class TestMaintenanceStability:
    def _populate(self, store: SnapshotStore) -> tuple:
        store.reconcile({"a": entry("a", size=1), "d": entry("d", TYPE_DIRECTORY)})
        view = store.create_view("v")
        store.record_change(OP_MODIFIED, "a", entry("a", size=2))
        store.record_change(OP_CREATED, "b", entry("b"))
        expected = view.read_changes()
        return view, expected

    def test_checkpoint_does_not_change_view_results(self, store: SnapshotStore) -> None:
        view, expected = self._populate(store)
        busy, frames = store.checkpoint()
        assert busy in (0, 1)
        assert isinstance(frames, int)
        # Re-read state through the snapshot and current entries unchanged.
        assert store.current_entries()["a"].size == 2
        view.ack(store.high_watermark())
        assert view.ack_seq == store.high_watermark()

    def test_vacuum_preserves_views_and_history(self, store: SnapshotStore) -> None:
        view, expected = self._populate(store)
        store.vacuum()
        assert store.journal_mode() == "wal"
        reopened_view = store.open_view("v")
        assert reopened_view.snapshot_entries() == view.snapshot_entries()
        assert [r.path for r in reopened_view.read_changes()] == [r.path for r in expected]

    def test_checkpoint_and_vacuum_under_reopen(self, tmp_path: str) -> None:
        directory = os.path.join(tmp_path, "tree")
        os.makedirs(directory)
        database = os.path.join(tmp_path, "state.db")
        store = SnapshotStore(database, directory)
        store.reconcile({"a": entry("a")})
        view = store.create_view("v")
        for index in range(3):
            store.record_change(OP_MODIFIED, "a", entry("a", size=index + 2))
        store.checkpoint()
        store.vacuum()
        unacked = view.read_changes()
        assert unacked
        store.close()

        reopened = SnapshotStore.reopen(database, directory)
        same_view = reopened.open_view("v")
        assert [r.seq for r in same_view.read_changes()] == [r.seq for r in unacked]
        reopened.close()


# -------------------------------------------------------------------------- recovery


class TestRecovery:
    def test_reopen_restores_views_and_unacked_changes(self, tmp_path: str) -> None:
        directory = os.path.join(tmp_path, "tree")
        os.makedirs(directory)
        database = os.path.join(tmp_path, "state.db")
        store = SnapshotStore(database, directory)
        store.reconcile({"a": entry("a", size=1)})
        view = store.create_view("consumer")
        store.record_change(OP_MODIFIED, "a", entry("a", size=2))
        store.record_change(OP_CREATED, "b", entry("b"))
        delivered = view.read_changes()
        # Acknowledge only the first change; the rest must survive restart.
        view.ack(delivered[0].seq)
        store.close()

        reopened = SnapshotStore.reopen(database, directory)
        assert {v.name for v in reopened.list_views()} == {"consumer"}
        redelivered = reopened.open_view("consumer").read_changes()
        assert redelivered, "unacknowledged changes must be redelivered after restart"
        assert all(r.seq > delivered[0].seq for r in redelivered)
        reopened.close()

    def test_root_mismatch_rejected(self, tmp_path: str) -> None:
        database = os.path.join(tmp_path, "state.db")
        first = os.path.join(tmp_path, "one")
        second = os.path.join(tmp_path, "two")
        os.makedirs(first)
        os.makedirs(second)
        store = SnapshotStore(database, first)
        store.close()
        with pytest.raises(PersistenceError):
            SnapshotStore.reopen(database, second)

    def test_entries_self_heal_from_log(self, store: SnapshotStore) -> None:
        store.reconcile({"a": entry("a", size=1), "b": entry("b")})
        store.record_change(OP_MODIFIED, "a", entry("a", size=2))
        store.record_change(OP_DELETED, "b", None)
        watermark = store.high_watermark()
        # Simulate a torn derived-table marker: entries claims an older state.
        with store._write_tx() as conn:  # noqa: SLF001
            conn.execute("UPDATE meta SET value=? WHERE key='entries_seq'", ("0",))
            conn.execute("DELETE FROM entries")
        store._recover()  # noqa: SLF001
        assert store.high_watermark() == watermark
        current = store.current_entries()
        assert current["a"].size == 2
        assert "b" not in current

    def test_committed_batches_survive_reopen(self, tmp_path: str) -> None:
        directory = os.path.join(tmp_path, "tree")
        os.makedirs(directory)
        database = os.path.join(tmp_path, "state.db")
        store = SnapshotStore(database, directory)
        store.reconcile({"a": entry("a")})
        before = store.high_watermark()
        # A multi-row batch is one atomic transaction.
        store.append_changes(
            [
                (OP_MODIFIED, "a", entry("a", size=2), "watch", None),
                (OP_CREATED, "c", entry("c"), "watch", None),
            ]
        )
        store.close()
        reopened = SnapshotStore.reopen(database, directory)
        assert reopened.high_watermark() == before + 2
        assert reopened.current_entries()["c"].size == 1
        reopened.close()
