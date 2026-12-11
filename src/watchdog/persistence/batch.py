"""Compatibility alias module for :mod:`watchdog.persistence.batch_hold`.

The batch withhold/return interface lives in
:mod:`watchdog.persistence.batch_hold`; this module re-exports its public
surface so ``from watchdog.persistence.batch import BatchHoldController``
(and the other documented names) resolves to the same implementation.
"""

from __future__ import annotations

from watchdog.persistence.batch_hold import *  # noqa: F401,F403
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
    BatchHoldValidationError,
    BatchReturnConflict,
    BatchService,
    BatchWithholdController,
    HoldController,
    HoldError,
    HoldFile,
    HoldRequestNotFound,
    HoldRequestVerdict,
    PathConflict,
    batch_hold_to_dict,
    canonical_paths,
    conflict_for_target,
    normalize_hold_path,
    rename_noreplace,
    request_fingerprint,
    require_request_id,
)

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
    "BatchHoldValidationError",
    "BatchReturnConflict",
    "BatchService",
    "BatchWithholdController",
    "HoldController",
    "HoldError",
    "HoldFile",
    "HoldRequestNotFound",
    "HoldRequestVerdict",
    "PathConflict",
    "batch_hold_to_dict",
    "canonical_paths",
    "conflict_for_target",
    "normalize_hold_path",
    "rename_noreplace",
    "request_fingerprint",
    "require_request_id",
]
