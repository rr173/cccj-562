""":mod:`watchdog.persistence.cluster`
:synopsis: Online switch-over orchestration for the dual-instance index service.

A :class:`SwitchController` drives the three-phase cut-over described by the
operational contract:

1. **catch-up** -- the standby's applied replication position must reach the
   primary's journal end (and, at the commit boundary, the exact
   ``switch_commit`` position); a standby that is behind cannot be promoted;
2. **fenced commit** -- the primary persists a retired role and appends a
   ``switch_commit`` journal event at position ``P``. From that instant it
   rejects every new commit (store-level write fence plus service role gate);
3. **promotion** -- the standby verifies it has applied through ``P`` and
   persists ``active`` with the new epoch. Its observer ingestion is enabled
   and a reconciliation closes the cut-over gap on its local mount.

Because the boundary event is replicated like every other commit and apply is
idempotent with a durable marker, a crash or lost response at any phase can be
retried: re-running the switch with the same ``switch_id`` converges instead of
double-applying.
"""

from __future__ import annotations

import logging
import time
import uuid
from dataclasses import dataclass
from typing import Any

from watchdog.persistence.replication import IndexHttpClient, wait_for_catch_up

logger = logging.getLogger(__name__)


class SwitchError(RuntimeError):
    """Base class for switch-over failures."""


class ReplicaNotCaughtUp(SwitchError):
    """Raised when promotion is attempted before the standby reaches the boundary."""


@dataclass(frozen=True, slots=True)
class SwitchOutcome:
    """Result of a successful switch-over."""

    switch_id: str
    epoch: int
    boundary_position: int
    primary_node_id: str
    standby_node_id: str
    logical_root_id: str
    standby_applied_position: int

    def to_dict(self) -> dict[str, Any]:
        return {
            "switch_id": self.switch_id,
            "epoch": self.epoch,
            "boundary_position": self.boundary_position,
            "primary_node_id": self.primary_node_id,
            "standby_node_id": self.standby_node_id,
            "logical_root_id": self.logical_root_id,
            "standby_applied_position": self.standby_applied_position,
        }


class SwitchController:
    """Coordinate a primary -> standby online switch over HTTP."""

    def __init__(
        self,
        primary: IndexHttpClient,
        standby: IndexHttpClient,
        *,
        poll_interval: float = 0.05,
        catchup_timeout: float = 30.0,
        boundary_timeout: float = 30.0,
    ) -> None:
        self.primary = primary
        self.standby = standby
        self.poll_interval = poll_interval
        self.catchup_timeout = catchup_timeout
        self.boundary_timeout = boundary_timeout

    def wait_caught_up(self, timeout: float | None = None) -> dict[str, int]:
        """Wait until the standby has applied the primary's full journal."""
        primary_identity = self.primary.identity()
        target_end = int(primary_identity["journal_end"])
        status = wait_for_catch_up(
            self.standby,
            timeout=timeout or self.catchup_timeout,
            interval=self.poll_interval,
            expected_position=target_end,
        )
        if status["applied_position"] < target_end:
            raise ReplicaNotCaughtUp(
                f"standby at {status['applied_position']}, primary end {target_end}"
            )
        return status

    def switch(
        self,
        *,
        switch_id: str | None = None,
        epoch: int | None = None,
        wait_before_commit: bool = True,
    ) -> SwitchOutcome:
        """Perform the full cut-over and return its boundary record.

        The caller is responsible for routing new client traffic to the standby
        URL after this returns; request workers and reader processes treat
        503/transport errors from the old primary as "retry against the new
        active instance".
        """
        switch_id = switch_id or f"sw-{uuid.uuid4().hex[:12]}"

        primary_status = self.primary.status()
        next_epoch = int(epoch if epoch is not None else int(primary_status.get("epoch", 0)) + 1)

        if wait_before_commit:
            # Phase 1: never promote a lagging standby.
            self.wait_caught_up()

        # Phase 2: fence the primary and commit the exact boundary position P.
        committed = self.primary.switch_commit(switch_id, next_epoch)
        boundary = int(committed["position"])
        logger.info(
            "switch %s: primary fenced at boundary position %d (epoch %d)",
            switch_id,
            boundary,
            next_epoch,
        )

        # Phase 2b: make sure the boundary event reached the standby.
        caught = wait_for_catch_up(
            self.standby,
            timeout=self.boundary_timeout,
            interval=self.poll_interval,
            expected_position=boundary,
        )
        if caught["applied_position"] < boundary:
            raise ReplicaNotCaughtUp(
                f"standby applied {caught['applied_position']} < boundary {boundary}"
            )

        # Phase 3: promote. The server re-checks the marker atomically.
        promoted = self.standby.promote(switch_id, next_epoch, boundary)
        if promoted.get("role") != "active":
            raise SwitchError(f"promotion did not activate standby: {promoted!r}")

        primary_identity = self.primary.identity()
        standby_status = self.standby.status()
        outcome = SwitchOutcome(
            switch_id=switch_id,
            epoch=next_epoch,
            boundary_position=boundary,
            primary_node_id=str(primary_status.get("node_id") or primary_identity.get("node_id")),
            standby_node_id=str(standby_status.get("node_id")),
            logical_root_id=str(primary_identity.get("logical_root_id")),
            standby_applied_position=int(caught["applied_position"]),
        )
        logger.info("switch %s complete: new active %s", switch_id, outcome.standby_node_id)
        return outcome

    def verify_identical_at_boundary(self, boundary: int) -> dict[str, Any]:
        """Compare primary and standby logical fingerprints through *boundary*.

        This is a verification helper used by the end-to-end scenario. Both
        nodes remain queryable for reads after the cut-over (the retired primary
        keeps serving its frozen state).
        """
        def fingerprint(client: IndexHttpClient) -> dict[str, Any]:
            entries = client.current_entries()
            views = client.list_views()
            snapshots = client.list_snapshots()
            status = client.status()
            return {
                "entries": {k: v for k, v in sorted(entries.items())},
                "views": sorted(
                    (
                        {
                            "name": v["name"],
                            "view_id": v["view_id"],
                            "snapshot_id": v["snapshot_id"],
                            "ack_seq": v["ack_seq"],
                        }
                        for v in views
                    ),
                    key=lambda x: x["name"],
                ),
                "snapshots": sorted(
                    (
                        {
                            "snapshot_id": s["snapshot_id"],
                            "name": s["name"],
                            "baseline_seq": s["baseline_seq"],
                        }
                        for s in snapshots
                    ),
                    key=lambda x: x["snapshot_id"],
                ),
                "change_watermark": status["change_watermark"],
                "journal_end": status["journal_end"],
                "applied_position": status["applied_position"],
            }

        primary_fp = fingerprint(self.primary)
        standby_fp = fingerprint(self.standby)
        return {
            "boundary": boundary,
            "primary": primary_fp,
            "standby": standby_fp,
            "equal_entries": primary_fp["entries"] == standby_fp["entries"],
            "equal_views": primary_fp["views"] == standby_fp["views"],
            "equal_snapshots": primary_fp["snapshots"] == standby_fp["snapshots"],
            "equal_watermark": primary_fp["change_watermark"] == standby_fp["change_watermark"],
        }


def wait_for_http_health(client: IndexHttpClient, timeout: float = 30.0, interval: float = 0.1) -> dict[str, Any]:
    """Poll a node's health endpoint until it answers."""
    deadline = time.monotonic() + timeout
    last_exc: Exception | None = None
    while time.monotonic() < deadline:
        try:
            return client.health()
        except Exception as exc:
            last_exc = exc
            time.sleep(interval)
    raise TimeoutError(f"node did not become healthy: {last_exc}")
