""":mod:`watchdog.persistence.reconcile`
:synopsis: Re-sync persisted state after an ``EventsLostEvent``.

When inotify's queue overflows, watchdog emits an
:class:`~watchdog.events.EventsLostEvent`: an unknown number of changes were
not delivered. The only sound response is to re-scan the tree and bring the
persisted state back in line with reality.

The subtlety is that the directory keeps changing *while* the scan runs. A
naive "replace state with scan result" would let a stale scan clobber fresher
observed events. :class:`Reconciler` therefore:

1. records the change-log sequence at which the scan starts,
2. scans the tree (the scan is only a point-in-time observation),
3. replays every change observed *during and after* the scan on top of the
   scanned state, so newer observed state always wins,
4. diffs the result against the store's current state and appends the
   difference as one atomic batch,
5. repeats until a scan round observes no concurrent drift, so consumers
   eventually converge on the real tree.
"""

from __future__ import annotations

import logging
from dataclasses import dataclass, field
from typing import TYPE_CHECKING

from watchdog.persistence.scanner import DirEntry, scan_tree
from watchdog.persistence.store import OP_DELETED, ChangeRecord, SnapshotStore, _row_to_record

if TYPE_CHECKING:
    from collections.abc import Callable, Mapping

logger = logging.getLogger(__name__)


@dataclass(slots=True)
class ReconcileResult:
    """Outcome of a reconciliation run.

    :param rounds: Number of scan rounds performed.
    :param start_seq: Change-log sequence when reconciliation began.
    :param end_seq: Change-log sequence when reconciliation finished.
    :param changes: All changes appended across rounds, in sequence order.
    :param converged: Whether the final scan round observed no drift.
    """

    rounds: int
    start_seq: int
    end_seq: int
    changes: list[ChangeRecord] = field(default_factory=list)
    converged: bool = False

    @property
    def change_count(self) -> int:
        """Total number of changes appended during reconciliation."""
        return len(self.changes)


class Reconciler:
    """Drives lost-event reconciliation against a :class:`SnapshotStore`.

    :param store: The durable store to bring back in sync.
    :param max_rounds: Safety cap on scan rounds. The last round is always
        applied even if drift continued, guaranteeing forward progress.
    """

    def __init__(
        self,
        store: SnapshotStore,
        *,
        max_rounds: int = 5,
        scanner: Callable[[str], Mapping[str, DirEntry]] | None = None,
    ) -> None:
        self._store = store
        self._max_rounds = max(1, max_rounds)
        self._scanner = scanner or scan_tree

    def run(self) -> ReconcileResult:
        """Re-scan and reconcile until converged or the round cap is hit.

        :returns: A :class:`ReconcileResult` describing the run.
        """
        start_seq = self._store.high_watermark()
        all_changes: list[ChangeRecord] = []
        rounds = 0
        converged = False

        for round_index in range(self._max_rounds):
            rounds = round_index + 1
            scan_start_seq = self._store.high_watermark()

            # Point-in-time observation of the live tree.
            scanned = dict(self._scanner(self._store.root))

            # Batch withhold/return sagas own a set of paths while their
            # renames are in flight. The scan may observe a partial move; keep
            # those paths anchored to the durable current state below (unless a
            # batch publication landed inside this round's overlay) so the
            # reconciliation diff cannot publish a partial batch itself.
            gate = getattr(self._store, "hold_gate", None)
            managed = gate.managed_paths() if gate is not None else {}

            # Two kinds of observed state are newer than the scan and must win:
            # 1. changes committed after the scan started (concurrent drift);
            # 2. the store's current entries for paths the scan reports as older
            #    than what observation already recorded (a scan that began
            #    before an event was processed).
            overlay = self._read_changes_after(scan_start_seq)
            effective = self._build_effective_state(scanned, overlay)
            if managed:
                overlay_paths = {change.path for change in overlay}
                current = self._store.current_entries()
                for path in managed:
                    if path in overlay_paths:
                        continue
                    entry = current.get(path)
                    if entry is not None:
                        effective[path] = entry
                    else:
                        effective.pop(path, None)

            drift = bool(overlay)
            appended = self._store.reconcile(effective)
            all_changes.extend(appended)

            # Converged when nothing changed during the scan and the scan added
            # no corrections: state already matched the real tree.
            if not drift and not appended:
                converged = True
                break

        result = ReconcileResult(
            rounds=rounds,
            start_seq=start_seq,
            end_seq=self._store.high_watermark(),
            changes=all_changes,
            converged=converged,
        )
        logger.info(
            "reconciliation finished: rounds=%d appended=%d converged=%s seq=%d->%d",
            result.rounds,
            result.change_count,
            result.converged,
            result.start_seq,
            result.end_seq,
        )
        return result

    def _build_effective_state(
        self,
        scanned: dict[str, DirEntry],
        overlay: list[ChangeRecord],
    ) -> dict[str, DirEntry]:
        """Merge a scan with observed state that is at least as new.

        The scan supplies the base for paths it saw. For those paths, an
        observed entry with a newer modification time (or different type) wins,
        so an older scan can never overwrite a fresher observed state. Paths the
        scan did not see are treated as deleted unless a strictly concurrent
        overlay change re-creates them.
        """
        current = self._store.current_entries()
        state: dict[str, DirEntry] = {}

        for path, scanned_entry in scanned.items():
            observed = current.get(path)
            if observed is not None and self._is_observed_newer(observed, scanned_entry):
                state[path] = observed
            else:
                state[path] = scanned_entry

        # Strictly-concurrent changes take precedence over the scan.
        for change in overlay:
            if change.operation == OP_DELETED:
                state.pop(change.path, None)
            else:
                assert change.entry is not None
                state[change.path] = change.entry
        return state

    @staticmethod
    def _is_observed_newer(observed: DirEntry, scanned_entry: DirEntry) -> bool:
        """Whether *observed* reflects a state newer than the scan's entry.

        Modification time is the freshness signal. An observed entry strictly
        ahead of the scan was recorded after the scan's point-in-time view and
        must not be overwritten. When the scan's mtime is equal or newer --
        including a type replacement the scan directly observed, which always
        carries a fresh mtime -- the scan is authoritative for that path.
        """
        return observed.mtime_ns > scanned_entry.mtime_ns

    def _read_changes_after(self, seq: int) -> list[ChangeRecord]:
        """Read committed raw changes with sequence greater than *seq*."""
        with self._store._read_tx() as conn:  # noqa: SLF001 - same package collaboration
            rows = conn.execute(
                "SELECT seq, operation, path, entry_type, size, mtime_ns, source "
                "FROM changes WHERE seq > ? ORDER BY seq",
                (seq,),
            ).fetchall()
        return [_row_to_record(row) for row in rows]


def converge_scan(
    store: SnapshotStore,
    *,
    max_rounds: int = 5,
    scanner: Callable[[str], Mapping[str, DirEntry]] | None = None,
) -> ReconcileResult:
    """Convenience wrapper constructing and running a :class:`Reconciler`."""
    return Reconciler(store, max_rounds=max_rounds, scanner=scanner).run()


__all__ = [
    "ReconcileResult",
    "Reconciler",
    "converge_scan",
]
