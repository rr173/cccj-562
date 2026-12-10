"""Crash-safety tests for the persistence layer.

Two crash models are exercised:

* a real process killed (SIGKILL) immediately after committing batches, to
  prove already-acknowledged commits survive and unacknowledged work is
  redelivered;
* a simulated torn status page, where the derived-table watermark and the
  change log disagree, to prove recovery rebuilds state instead of exposing a
  half-applied batch.

The subprocess scripts run with ``python -I`` and live in this file's strings so
no untrusted code is imported from the working directory.
"""

from __future__ import annotations

import os
import signal
import subprocess
import sys
import textwrap

import pytest

from watchdog.persistence.scanner import TYPE_FILE, DirEntry
from watchdog.persistence.store import (
    OP_CREATED,
    OP_DELETED,
    OP_MODIFIED,
    PersistenceError,
    SnapshotStore,
)


def entry(path: str, size: int = 1, mtime: int = 1) -> DirEntry:
    return DirEntry(path, TYPE_FILE, size, mtime)


def _run_isolated(script: str, env_root: str) -> subprocess.CompletedProcess:
    src_path = os.path.join(os.getcwd(), "src")
    # ``-I`` ignores PYTHONPATH and site customization, so prepend the source
    # tree explicitly inside the isolated program.
    prelude = f"import sys; sys.path.insert(0, {src_path!r})\n"
    program = prelude + textwrap.dedent(script)
    return subprocess.run(
        [sys.executable, "-I", "-c", program],
        cwd=env_root,
        capture_output=True,
        text=True,
        check=False,
        timeout=30,
    )


class TestProcessCrash:
    def test_killed_process_preserves_commits_and_views(self, tmp_path: str) -> None:
        root = os.path.join(tmp_path, "tree")
        os.makedirs(root)
        database = os.path.join(tmp_path, "state.db")

        writer = f"""
        import os, signal
        from watchdog.persistence.store import SnapshotStore, OP_CREATED, OP_MODIFIED
        from watchdog.persistence.scanner import DirEntry
        store = SnapshotStore({database!r}, {root!r})
        store.reconcile({{"a": DirEntry("a", "file", 1, 1)}})
        view = store.create_view("v")
        view.ack(store.high_watermark())
        for i in range(4):
            store.record_change(OP_CREATED, f"f{{i}}", DirEntry(f"f{{i}}", "file", 1, 1))
        # Force the WAL to disk, then die abruptly without closing anything.
        store.checkpoint()
        os.kill(os.getpid(), signal.SIGKILL)
        """
        completed = _run_isolated(writer, str(tmp_path))
        assert completed.returncode == -int(signal.SIGKILL), completed.stderr

        reopened = SnapshotStore.reopen(database, root)
        try:
            assert {v.name for v in reopened.list_views()} == {"v"}
            # All four creations were committed before the kill and the view
            # never acknowledged them, so they redeliver.
            redelivered = reopened.open_view("v").read_changes()
            assert {r.path for r in redelivered} == {"f0", "f1", "f2", "f3"}
            assert all(r.operation == OP_CREATED for r in redelivered)
        finally:
            reopened.close()

    def test_acknowledged_commit_survives_kill(self, tmp_path: str) -> None:
        root = os.path.join(tmp_path, "tree")
        os.makedirs(root)
        database = os.path.join(tmp_path, "state.db")

        writer = f"""
        import os, signal
        from watchdog.persistence.store import SnapshotStore, OP_CREATED
        from watchdog.persistence.scanner import DirEntry
        store = SnapshotStore({database!r}, {root!r})
        store.reconcile({{"a": DirEntry("a", "file", 1, 1)}})
        view = store.create_view("v")
        store.record_change(OP_CREATED, "committed", DirEntry("committed", "file", 1, 1))
        view.read_changes()
        view.ack(store.high_watermark())
        store.checkpoint()
        os.kill(os.getpid(), signal.SIGKILL)
        """
        completed = _run_isolated(writer, str(tmp_path))
        assert completed.returncode == -int(signal.SIGKILL), completed.stderr

        reopened = SnapshotStore.reopen(database, root)
        try:
            view = reopened.open_view("v")
            # The acknowledged change is not redelivered...
            assert view.read_changes() == []
            # ...but the durable current state still contains it.
            assert "committed" in reopened.current_entries()
            assert view.ack_seq == reopened.high_watermark()
        finally:
            reopened.close()


class TestTornStatePage:
    def test_disagreement_between_watermark_and_log_self_heals(self, tmp_path: str) -> None:
        root = os.path.join(tmp_path, "tree")
        os.makedirs(root)
        database = os.path.join(tmp_path, "state.db")
        store = SnapshotStore(database, root)
        store.reconcile({"a": entry("a"), "b": entry("b")})
        store.record_change(OP_MODIFIED, "a", entry("a", size=9))
        store.record_change(OP_DELETED, "b", None)
        watermark = store.high_watermark()
        store.close()

        # Corrupt only the derived-table watermark, as a torn status-page write
        # might leave behind, and wipe the derived entries table.
        import sqlite3

        conn = sqlite3.connect(database)
        conn.execute("UPDATE meta SET value='0' WHERE key='entries_seq'")
        conn.execute("DELETE FROM entries")
        conn.commit()
        conn.close()

        reopened = SnapshotStore.reopen(database, root)
        try:
            # Recovery replayed the gapless log and rebuilt the exact state.
            assert reopened.high_watermark() == watermark
            current = reopened.current_entries()
            assert current["a"].size == 9
            assert "b" not in current
        finally:
            reopened.close()

    def test_gap_in_change_log_is_detected(self, tmp_path: str) -> None:
        root = os.path.join(tmp_path, "tree")
        os.makedirs(root)
        database = os.path.join(tmp_path, "state.db")
        store = SnapshotStore(database, root)
        store.reconcile({"a": entry("a")})
        store.record_change(OP_MODIFIED, "a", entry("a", size=2))
        store.record_change(OP_MODIFIED, "a", entry("a", size=3))
        store.close()

        import sqlite3

        conn = sqlite3.connect(database)
        conn.execute("DELETE FROM changes WHERE seq=2")  # punch a hole
        conn.commit()
        conn.close()

        with pytest.raises(PersistenceError):
            SnapshotStore.reopen(database, root)

    def test_torn_batch_leaves_no_partial_state(self, tmp_path: str) -> None:
        root = os.path.join(tmp_path, "tree")
        os.makedirs(root)
        database = os.path.join(tmp_path, "state.db")
        store = SnapshotStore(database, root)
        store.reconcile({"a": entry("a")})
        before = store.high_watermark()

        # A batch that raises mid-way must roll back entirely: no half batch.
        with pytest.raises(Exception):  # noqa: PT011 - any failure must roll back
            store.append_changes(
                [
                    (OP_CREATED, "x", entry("x"), "watch", None),
                    (OP_MODIFIED, "y", None, "watch", None),  # invalid: modify needs entry
                ]
            )
        assert store.high_watermark() == before
        assert "x" not in store.current_entries()
        store.close()

        reopened = SnapshotStore.reopen(database, root)
        try:
            assert reopened.high_watermark() == before
            assert "x" not in reopened.current_entries()
        finally:
            reopened.close()
