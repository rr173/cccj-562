"""Fast in-process tests for logical replication and online switch-over.

These tests run the real :class:`~watchdog.persistence.service.IndexService`
HTTP servers on loopback sockets and a real pull :class:`Replicator` against
separate SQLite databases whose local mount paths differ but whose logical
root identity is shared. The heavier multi-process container-style scenario
(forced kills, torn WAL tails, maintenance and reload interleaving) lives in
``scripts/dual_instance_e2e.py`` and is wrapped by
``test_failover_e2e.py``.
"""

from __future__ import annotations

import threading
import time
import uuid
from collections.abc import Iterator
from contextlib import contextmanager
from types import SimpleNamespace

import pytest

from watchdog.persistence.cluster import SwitchController, wait_for_http_health
from watchdog.persistence.replication import HttpError, IndexHttpClient, Replicator
from watchdog.persistence.service import IndexService
from watchdog.persistence.store import (
    OP_CREATED,
    OP_MODIFIED,
)


def _entry(path: str, size: int = 10, mtime: int = 1000) -> dict:
    return {"entry_type": "file", "size": size, "mtime_ns": mtime}


@contextmanager
def cluster_context(tmp_path, *, replicate: bool = True) -> Iterator[SimpleNamespace]:
    """Start a primary + standby pair with distinct local mount paths."""
    logical_id = uuid.uuid4().hex
    primary_root = tmp_path / "container-primary" / "mnt" / "tree"
    standby_root = tmp_path / "container-standby" / "mnt" / "tree"
    primary_root.mkdir(parents=True)
    standby_root.mkdir(parents=True)
    (tmp_path / "primary").mkdir(parents=True, exist_ok=True)
    (tmp_path / "standby").mkdir(parents=True, exist_ok=True)

    primary = IndexService(
        db_path=str(tmp_path / "primary" / "state.db"),
        root=str(primary_root),
        logical_root_id=logical_id,
        node_id="node-primary",
        role="active",
        port=0,
        enable_observer=False,
        maintenance_interval=None,
    )
    standby = IndexService(
        db_path=str(tmp_path / "standby" / "state.db"),
        root=str(standby_root),
        logical_root_id=logical_id,
        node_id="node-standby",
        role="standby",
        port=0,
        enable_observer=False,
        maintenance_interval=None,
    )
    primary.start()
    standby.start()
    pc = primary.client()
    sc = standby.client()
    wait_for_http_health(pc, timeout=10)
    wait_for_http_health(sc, timeout=10)

    replicator: Replicator | None = None
    if replicate:
        replicator = Replicator(standby.store, pc, interval=0.01)
        replicator.start()

    try:
        yield SimpleNamespace(
            tmp_path=tmp_path,
            logical_id=logical_id,
            primary=primary,
            standby=standby,
            pc=pc,
            sc=sc,
            replicator=replicator,
            primary_root=str(primary_root),
            standby_root=str(standby_root),
        )
    finally:
        if replicator is not None:
            replicator.stop(timeout=5)
        primary.stop()
        standby.stop()


def wait_until(predicate, timeout: float = 10.0, interval: float = 0.01) -> None:
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        if predicate():
            return
        time.sleep(interval)
    raise AssertionError("condition not reached before timeout")


def wait_caught_up(ctx: SimpleNamespace, timeout: float = 10.0) -> None:
    wait_until(
        lambda: ctx.sc.status()["applied_position"] >= ctx.pc.status()["journal_end"],
        timeout=timeout,
    )


class TestLogicalIdentityAndReplication:
    def test_distinct_mount_paths_share_logical_identity(self, tmp_path) -> None:
        with cluster_context(tmp_path) as ctx:
            assert ctx.pc.identity()["logical_root_id"] == ctx.logical_id
            assert ctx.sc.identity()["logical_root_id"] == ctx.logical_id
            assert ctx.pc.identity()["node_id"] != ctx.sc.identity()["node_id"]
            assert ctx.primary.root != ctx.standby.root
            assert ctx.pc.status()["root"] != ctx.sc.status()["root"]

            ctx.pc.create_view("consumers")
            ctx.pc.create_snapshot("named-snap")
            ctx.pc.write_request("req-1", OP_CREATED, "dir/a.txt", entry=_entry("dir/a.txt", 11, 2000))
            wait_caught_up(ctx)

            # The standby resolves the same request verdict with the same seq.
            verdict_p = ctx.pc.get_request("req-1")
            verdict_s = ctx.sc.get_request("req-1")
            assert verdict_s["seq"] == verdict_p["seq"] == 1
            assert verdict_s["entry"]["size"] == 11

            view_p = ctx.pc.get_view("consumers")
            view_s = ctx.sc.get_view("consumers")
            assert view_s["name"] == view_p["name"]
            assert view_s["view_id"] == view_p["view_id"]
            assert view_s["snapshot_id"] == view_p["snapshot_id"]
            assert view_s["ack_seq"] == 0

            snaps_p = {s["name"]: s for s in ctx.pc.list_snapshots()}
            snaps_s = {s["name"]: s for s in ctx.sc.list_snapshots()}
            assert snaps_s["named-snap"]["snapshot_id"] == snaps_p["named-snap"]["snapshot_id"]
            assert snaps_s["named-snap"]["baseline_seq"] == snaps_p["named-snap"]["baseline_seq"]

            entries_s = ctx.sc.current_entries()
            assert entries_s["dir/a.txt"] == {
                "entry_type": "file",
                "size": 11,
                "mtime_ns": 2000,
            }

            # The journal position stream is identical and gapless on both.
            p_events = ctx.primary.store.journal_events_after(0, 10000)
            s_events = ctx.standby.store.journal_events_after(0, 10000)
            assert [e["position"] for e in s_events] == [e["position"] for e in p_events]
            assert [e["kind"] for e in s_events] == [e["kind"] for e in p_events]

    def test_late_replica_bootstraps_existing_history(self, tmp_path) -> None:
        # No replicator at first: the primary accumulates history.
        with cluster_context(tmp_path, replicate=False) as ctx:
            ctx.pc.create_view("v")
            for i in range(5):
                ctx.pc.write_request(
                    f"late-{i}", OP_CREATED, f"f{i}", entry=_entry(f"f{i}", size=i + 1)
                )
            ctx.pc.ack_view("v", 5)
            assert ctx.primary.store.journal_end() > 0

            # Start the replicator against the already-populated primary.
            replicator = Replicator(ctx.standby.store, ctx.pc, interval=0.01)
            replicator.start()
            ctx.replicator = replicator
            try:
                wait_caught_up(ctx, timeout=15)
                assert ctx.standby.store.is_bootstrapped()
                assert ctx.sc.get_view("v")["ack_seq"] == 5
                assert ctx.sc.status()["change_watermark"] == 5
                for i in range(5):
                    assert ctx.sc.get_request(f"late-{i}")["seq"] == i + 1
            finally:
                replicator.stop()
                ctx.replicator = None

    def test_reapply_is_idempotent(self, tmp_path) -> None:
        with cluster_context(tmp_path) as ctx:
            ctx.pc.write_request("r", OP_CREATED, "a", entry=_entry("a"))
            wait_caught_up(ctx)
            positions = [e["position"] for e in ctx.standby.store.journal_events_after(0, 1000)]
            # Re-running one sync cycle applies nothing new and duplicates nothing.
            assert ctx.replicator.sync_once() == 0
            assert ctx.standby.store.change_count() == ctx.primary.store.change_count()
            for position in positions:
                assert ctx.standby.store.apply_journal_event(
                    position, "changes", {"rows": []}
                ) is False
            assert [e["position"] for e in ctx.standby.store.journal_events_after(0, 1000)] == positions


class TestSwitchAndRequestSemantics:
    def test_switch_cutover_request_ids_and_cursors(self, tmp_path) -> None:
        with cluster_context(tmp_path) as ctx:
            ctx.pc.ensure_view("consumer")
            for i in range(3):
                ctx.pc.write_request(
                    f"req-{i}", OP_CREATED, f"pre-{i}.txt", entry=_entry(f"pre-{i}.txt", i)
                )

            # Consumer reads through the primary session and acknowledges.
            session = ctx.pc.create_reader_session("consumer")
            page = ctx.pc.read_session(session["session_id"])
            assert {r["path"] for r in page["records"]} == {"pre-0.txt", "pre-1.txt", "pre-2.txt"}
            ctx.pc.ack_view("consumer", page["through_seq"])
            acked = page["through_seq"]
            assert acked == 3
            wait_caught_up(ctx)

            controller = SwitchController(ctx.pc, ctx.sc, poll_interval=0.01, catchup_timeout=10)
            outcome = controller.switch(switch_id="sw-001", epoch=1)
            assert outcome.boundary_position == ctx.primary.store.journal_end()
            assert outcome.logical_root_id == ctx.logical_id

            equality = controller.verify_identical_at_boundary(outcome.boundary_position)
            assert equality["equal_entries"] is True
            assert equality["equal_views"] is True
            assert equality["equal_snapshots"] is True
            assert equality["equal_watermark"] is True

            # Roles flipped in memory and durably.
            assert ctx.pc.health()["role"] == "retired"
            assert ctx.sc.health()["role"] == "active"
            assert ctx.standby.store.cluster_state()["role"] == "active"

            # A request committed before the switch resolves identically on the
            # new active instance, including a retry with the same request id.
            pre = ctx.sc.get_request("req-1")
            retry = ctx.sc.write_request(
                "req-1", OP_CREATED, "pre-1.txt", entry=_entry("pre-1.txt", 1)
            )
            assert retry["duplicated"] is True
            assert retry["seq"] == pre["seq"] == 2

            # New requests land on the promoted instance continuing the same
            # global sequence space (next change seq is 4).
            new1 = ctx.sc.write_request("post-1", OP_CREATED, "post-1.txt", entry=_entry("post-1.txt"))
            assert new1["seq"] == 4 and new1["duplicated"] is False

            # The fenced old primary refuses new writes with a retryable verdict.
            with pytest.raises(HttpError) as excinfo:
                ctx.pc.write_request("stray", OP_CREATED, "stray.txt", entry=_entry("stray.txt"))
            assert excinfo.value.status == 503
            assert excinfo.value.retryable is True

            # The retried request is applied exactly once on the new active.
            stray = ctx.sc.write_request("stray", OP_CREATED, "stray.txt", entry=_entry("stray.txt"))
            assert stray["seq"] == 5
            stray_retry = ctx.sc.write_request(
                "stray", OP_CREATED, "stray.txt", entry=_entry("stray.txt")
            )
            assert stray_retry["duplicated"] is True
            assert stray_retry["seq"] == 5

            requests = ctx.standby.store.list_committed_requests()
            ids = sorted(r["request_id"] for r in requests)
            assert ids == ["post-1", "req-0", "req-1", "req-2", "stray"]
            assert len({r["seq"] for r in requests}) == len(ids)

            # Old consumer cursor continues on the new instance: the replicated
            # ack position is 3 and only post-switch changes are delivered.
            assert ctx.sc.get_view("consumer")["ack_seq"] == acked
            new_session = ctx.sc.create_reader_session("consumer")
            after = ctx.sc.read_session(new_session["session_id"])
            paths = {r["path"] for r in after["records"]}
            assert paths == {"post-1.txt", "stray.txt"}
            assert all(r["seq"] > acked for r in after["records"])
            ctx.sc.close_reader_session(new_session["session_id"])

    def test_promote_before_catchup_is_rejected(self, tmp_path) -> None:
        with cluster_context(tmp_path, replicate=False) as ctx:
            # Standby has no applied position and no bootstrap; promotion past a
            # large boundary must be refused with 409 not_caught_up.
            with pytest.raises(HttpError) as excinfo:
                ctx.sc.promote("sw-x", 1, min_position=999)
            assert excinfo.value.status == 409
            assert excinfo.value.payload["error"] == "not_caught_up"
            assert ctx.sc.health()["role"] == "standby"

    def test_ack_and_snapshot_replicate_identity(self, tmp_path) -> None:
        with cluster_context(tmp_path) as ctx:
            ctx.pc.ensure_view("slow")
            ctx.pc.write_request("w1", OP_MODIFIED, "hot", entry=_entry("hot", size=1))
            wait_caught_up(ctx)
            session = ctx.pc.create_reader_session("slow")
            page = ctx.pc.read_session(session["session_id"])
            assert page["records"]
            ctx.pc.ack_view("slow", page["through_seq"])
            ctx.pc.create_snapshot("freeze-1")
            wait_caught_up(ctx)
            assert ctx.sc.get_view("slow")["ack_seq"] == page["through_seq"]
            assert any(s["name"] == "freeze-1" for s in ctx.sc.list_snapshots())

    def test_concurrent_request_workers_each_id_lands_once(self, tmp_path) -> None:
        with cluster_context(tmp_path) as ctx:
            errors: list[Exception] = []

            def worker(prefix: str, count: int) -> None:
                try:
                    for i in range(count):
                        rid = f"{prefix}-{i}"
                        ctx.pc.write_request(
                            rid, OP_CREATED, f"{prefix}/{i}.txt", entry=_entry(f"{prefix}/{i}.txt")
                        )
                except Exception as exc:  # pragma: no cover - failure capture
                    errors.append(exc)

            threads = [
                threading.Thread(target=worker, args=("a", 25), daemon=True),
                threading.Thread(target=worker, args=("b", 25), daemon=True),
            ]
            for thread in threads:
                thread.start()
            for thread in threads:
                thread.join(timeout=30)
            assert not errors
            wait_caught_up(ctx)
            assert ctx.primary.store.change_count() == 50
            assert ctx.standby.store.change_count() == 50
            assert len(ctx.standby.store.list_committed_requests()) == 50


class TestRestartRoleIdentity:
    def test_durable_role_wins_over_configured_role_on_reopen(self, tmp_path) -> None:
        db_dir = tmp_path / "node"
        root = tmp_path / "tree"
        db_dir.mkdir()
        root.mkdir()
        logical_id = uuid.uuid4().hex

        first = IndexService(
            db_path=str(db_dir / "state.db"),
            root=str(root),
            logical_root_id=logical_id,
            node_id="node-x",
            role="active",
            port=0,
            enable_observer=False,
            maintenance_interval=None,
        )
        first.start()
        try:
            port = first.actual_port
            wait_for_http_health(IndexHttpClient(f"http://127.0.0.1:{port}"), timeout=10)
        finally:
            first.stop()

        # Restart with a contradictory configured role: the durable role wins.
        second = IndexService(
            db_path=str(db_dir / "state.db"),
            root=str(root),
            logical_root_id=logical_id,
            node_id="node-x",
            role="standby",
            port=port,
            enable_observer=False,
            maintenance_interval=None,
        )
        try:
            assert second.role == "active"
            assert second.store.node_id == "node-x"
            assert second.store.logical_root_id == logical_id
        finally:
            second.stop()

    def test_retired_role_stays_fenced_after_reopen(self, tmp_path) -> None:
        db_dir = tmp_path / "node"
        root = tmp_path / "tree"
        db_dir.mkdir()
        root.mkdir()
        logical_id = uuid.uuid4().hex
        service = IndexService(
            db_path=str(db_dir / "state.db"),
            root=str(root),
            logical_root_id=logical_id,
            node_id="node-y",
            role="active",
            port=0,
            enable_observer=False,
            maintenance_interval=None,
        )
        service.start()
        service.switch_commit("sw-restart", epoch=1)
        service.stop()

        reopened = IndexService(
            db_path=str(db_dir / "state.db"),
            root=str(root),
            logical_root_id=logical_id,
            node_id="node-y",
            role="active",  # configuration still says active...
            port=0,
            enable_observer=False,
            maintenance_interval=None,
        )
        reopened.start()
        try:
            # ...but the durable retired role and fence must be restored.
            assert reopened.role == "retired"
            with pytest.raises(HttpError) as excinfo:
                reopened.client().write_request(
                    "after-restart", OP_CREATED, "x", entry=_entry("x")
                )
            assert excinfo.value.status == 503
        finally:
            reopened.stop()
