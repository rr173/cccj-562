"""Persistent directory snapshots and durable change views.

This package adds a crash-safe persistence layer on top of watchdog's recursive
directory monitoring:

* :mod:`watchdog.persistence.scanner`
    Recursive directory scans that only capture relative paths, entry type,
    size and modification time -- never file contents.
* :mod:`watchdog.persistence.store`
    A SQLite-backed store holding a current directory state, immutable named
    snapshots, an append-only change log and per-consumer views with their own
    acknowledgement positions.
* :mod:`watchdog.persistence.reconcile`
    Reconciliation of the persisted state against the live tree after an
    :class:`~watchdog.events.EventsLostEvent`, with protection against stale
    scan results overwriting fresher observed state.
* :mod:`watchdog.persistence.watcher`
    A high-level service wiring an in-memory watchdog observer to the store,
    including background reconciliation and database maintenance.
* :mod:`watchdog.persistence.inspection`
    Inspection batches over a fixed sub-directory view, per-file textual
    verdicts with conflict detection, staleness detection against the durable
    change history, continuation of a stale batch with valid results carried
    over, and immutable published reports.

The storage guarantees are:

* Views are fixed directory-state views identified by name; they can be closed
  and reopened (including after the database itself is closed and reopened)
  until explicitly released.
* Every view owns an independent acknowledgement position. Unacknowledged
  changes are never reclaimed, even when another consumer is far ahead.
* Every write is a single SQLite transaction with ``synchronous=FULL`` on a
  WAL database, so a process exit in the middle of a batch never leaves a
  partially applied batch visible and never loses previously committed work.
* Inspection staleness and carry-over decisions use a per-path change marker
  written in the same transaction as every change, so they stay correct after
  the change log was reclaimed.
"""

from __future__ import annotations

from watchdog.persistence.batch_hold import (
    BATCH_HELD,
    BATCH_RETURNING,
    BATCH_RETURNED,
    BATCH_WITHHOLDING,
    BatchHold,
    BatchHoldConflict,
    BatchHoldController,
    BatchHoldCrossDevice,
    BatchHoldError,
    BatchHoldManager,
    BatchHoldNotFound,
    BatchHoldService,
    BatchHoldValidationError,
    BatchReturnConflict,
    BatchService,
    BatchWithholdController,
    HoldController,
    HoldError,
    HoldFile,
    HoldRequestNotFound,
    HoldRequestVerdict,
    HoldManager,
    PathConflict,
    WithholdController,
    batch_hold_to_dict,
    canonical_paths,
    conflict_for_target,
    normalize_hold_path,
    rename_noreplace,
    request_fingerprint,
    require_request_id,
)
from watchdog.persistence.cluster import SwitchController, SwitchOutcome
from watchdog.persistence.inspection import (
    BatchManifest,
    BatchStale,
    CarryOver,
    InspectionAlreadyPublished,
    InspectionBatchInfo,
    InspectionBatchNotFound,
    InspectionConflict,
    InspectionController,
    InspectionError,
    InspectionReport,
    InspectionReportNotFound,
    InspectedFile,
    MissingResults,
    PublishStatus,
)
from watchdog.persistence.reconcile import Reconciler, ReconcileResult
from watchdog.persistence.replication import IndexHttpClient, Replicator
from watchdog.persistence.scanner import DirEntry, scan_tree
from watchdog.persistence.service import IndexService
from watchdog.persistence.store import (
    ChangeRecord,
    RequestWriteResult,
    SnapshotInfo,
    SnapshotStore,
    ViewHandle,
    ViewInfo,
)
from watchdog.persistence.watcher import PersistentDirectoryWatcher

__all__ = [
    "BATCH_HELD",
    "BATCH_RETURNING",
    "BATCH_RETURNED",
    "BATCH_WITHHOLDING",
    "BatchHold",
    "BatchHoldConflict",
    "BatchHoldController",
    "BatchHoldCrossDevice",
    "BatchHoldError",
    "BatchHoldManager",
    "BatchHoldNotFound",
    "BatchHoldService",
    "BatchHoldValidationError",
    "BatchManifest",
    "BatchReturnConflict",
    "BatchService",
    "BatchStale",
    "BatchWithholdController",
    "CarryOver",
    "ChangeRecord",
    "DirEntry",
    "HoldController",
    "HoldError",
    "HoldFile",
    "HoldManager",
    "HoldRequestNotFound",
    "HoldRequestVerdict",
    "IndexHttpClient",
    "IndexService",
    "InspectionAlreadyPublished",
    "InspectionBatchInfo",
    "InspectionBatchNotFound",
    "InspectionConflict",
    "InspectionController",
    "InspectionError",
    "InspectionReport",
    "InspectionReportNotFound",
    "InspectedFile",
    "MissingResults",
    "PathConflict",
    "PersistentDirectoryWatcher",
    "PublishStatus",
    "ReconcileResult",
    "Reconciler",
    "Replicator",
    "RequestWriteResult",
    "SnapshotInfo",
    "SnapshotStore",
    "SwitchController",
    "SwitchOutcome",
    "ViewHandle",
    "ViewInfo",
    "WithholdController",
    "batch_hold_to_dict",
    "canonical_paths",
    "conflict_for_target",
    "normalize_hold_path",
    "rename_noreplace",
    "request_fingerprint",
    "require_request_id",
    "scan_tree",
]
