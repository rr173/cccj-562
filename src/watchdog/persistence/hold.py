"""Alias module for :mod:`watchdog.persistence.batch_hold` (batch hold API)."""

from __future__ import annotations

from watchdog.persistence.batch_hold import *  # noqa: F401,F403
from watchdog.persistence.batch_hold import (  # noqa: F401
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
    BatchHoldService,
    HoldController,
    HoldError,
    HoldFile,
    HoldRequestNotFound,
    HoldRequestVerdict,
    PathConflict,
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
    "BatchHoldService",
    "BatchHoldValidationError",
    "BatchReturnConflict",
    "HoldController",
    "HoldError",
    "HoldFile",
    "HoldRequestNotFound",
    "HoldRequestVerdict",
    "PathConflict",
]
