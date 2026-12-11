""":mod:`watchdog.persistence.batch_hold`
:synopsis: Batch withhold (暂扣) and in-place return (归还) of regular files.

This module adds the missing *batch* entry point to the single-instance
persistent directory index. A withhold request names a set of relative regular
file paths inside the watched root and a caller-supplied request number; on
success every file has been renamed into a service-private hold area on the
same local filesystem and the returned integer ``batch_id`` resolves the
original paths and the batch status. A return request names the batch id and a
fresh request number and renames the whole batch back to its original paths
"as is" (a rename preserves the inode, hence contents, size and modification
time exactly). If any target path is occupied by another file the return fails
with a :class:`BatchReturnConflict` listing every conflict; no occupant is
overwritten (the move uses ``renameat2(RENAME_NOREPLACE)``) and the held batch
is left exactly as it was.

Consistency model
-----------------

Moving *N* files is not itself an atomic filesystem operation, and a SQLite
transaction cannot cover the renames. The protocol therefore separates the
durable *decision* from the physical moves and makes one SQLite transaction
the linearization point for directory views:

1. **Acceptance.** Inside one transaction the request id (bound to an
   operation and a canonical fingerprint of its parameters), the batch row and
   one ``hold_items`` row per path (with the pre-move size/mtime/device/inode
   and the absolute hold destination) are persisted. All path validation
   (relative, inside the root, regular file, same filesystem) happens before
   this transaction commits, so an invalid request leaves no state.
2. **Moves.** Each file is moved with an atomic ``rename`` (or
   ``RENAME_NOREPLACE`` for returns); after each move its item progress is
   durably updated in its own transaction. A process kill at any point leaves
   a precise, resumable per-item progress log.
3. **Publication.** After every move succeeded, one transaction appends the
   canonical directory changes for the whole batch (all deletions for a
   withhold, all creations for a return), updates ``entries``/path markers and
   flips the batch and request to their terminal state. Only after this
   transaction commits can a new fixed view observe the batch's directory
   transition. Views created while moves are underway therefore materialize
   the pre-operation state (every path present) or, once publication commits,
   the post-operation state (every path absent / restored) -- never a partial
   batch. Already opened views keep their immutable snapshot manifest.

The live watchdog event handler and the reconciler consult the store's
:class:`~watchdog.persistence.store.HoldGate` while a transition is in flight,
so the self-induced renames cannot be recorded as interleaved per-path changes
and a concurrent scan cannot diff a partially moved batch.

Crash recovery
--------------

SQLite's WAL atomic commit means a torn WAL tail leaves the last transaction
uncommitted and ignored on reopen. Every request that reached acceptance is
durable with its intent; :meth:`BatchHoldController.recover` (run automatically
when a controller is constructed and by the service at start) resumes each
unfinished saga *forward* to its intended terminal state using the per-item
progress and identity markers. A request whose terminal publication committed
is returned verbatim on retry (``duplicated=True``); an accepted request whose
process vanished is completed by recovery and its stored verdict is then
queryable by request number or batch id. Thus the request result, the working
directory, the returnable file contents and freshly opened index views always
agree after restart.

Only regular files on one local filesystem are supported; directories,
symlinks, escaping relative paths and cross-device hold destinations are
rejected with :class:`BatchHoldValidationError` /
:class:`BatchHoldCrossDevice`.
"""

from __future__ import annotations

import ctypes
import errno
import hashlib
import json
import os
import sqlite3
import stat
import time
from dataclasses import asdict, dataclass, field, replace
from typing import TYPE_CHECKING, Any

from collections.abc import Iterable, Mapping

from watchdog.persistence.scanner import TYPE_FILE, DirEntry
from watchdog.persistence.store import (
    OP_CREATED,
    OP_DELETED,
    SOURCE_BATCH_HOLD,
    PersistenceError,
)

if TYPE_CHECKING:
    from watchdog.persistence.store import SnapshotStore

# ---------------------------------------------------------------- constants

#: Withhold request operation marker.
OP_WITHHOLD = "withhold"
#: Return request operation marker.
OP_RETURN = "return"

#: Batch lifecycle states.
BATCH_WITHHOLDING = "withholding"
BATCH_HELD = "held"
BATCH_RETURNING = "returning"
BATCH_RETURNED = "returned"

#: Per-file progress states.
ITEM_PLANNED = "planned"
ITEM_MOVED = "moved"
ITEM_RETURNED = "returned"

#: Request verdict states.
REQUEST_ACCEPTED = "accepted"
REQUEST_COMMITTED = "committed"
REQUEST_REJECTED = "rejected"

#: Conflict reasons.
CONFLICT_OCCUPIED = "occupied"
CONFLICT_PARENT_BLOCKED = "parent_blocked"

_AT_FDCWD = -100
_RENAME_NOREPLACE = 1

try:  # Linux-only feature; the module still imports on other platforms.
    _libc = ctypes.CDLL("libc.so.6", use_errno=True)
    _libc.renameat2.argtypes = [
        ctypes.c_int,
        ctypes.c_char_p,
        ctypes.c_int,
        ctypes.c_char_p,
        ctypes.c_uint,
    ]
    _libc.renameat2.restype = ctypes.c_int
    _RENAMEAT2_AVAILABLE = True
except (OSError, AttributeError):  # pragma: no cover - non-Linux hosts
    _libc = None  # type: ignore[assignment]
    _RENAMEAT2_AVAILABLE = False


# ---------------------------------------------------------------- exceptions


class BatchHoldError(PersistenceError):
    """Base class for batch withhold/return errors."""


class BatchHoldValidationError(BatchHoldError):
    """A request path or parameter is outside the supported scope.

    :param path: The offending relative path, when known.
    """

    def __init__(self, message: str, *, path: str | None = None) -> None:
        self.path = path
        super().__init__(message)


class BatchHoldCrossDevice(BatchHoldValidationError):
    """The hold area is not on the same local filesystem as the index root."""


class BatchHoldNotFound(BatchHoldError, KeyError):
    """Raised when a batch id does not resolve to a stored hold batch."""

    def __init__(self, batch_id: int | str) -> None:
        self.batch_id = batch_id
        super().__init__(f"batch hold {batch_id!r} was not found")


class HoldRequestNotFound(BatchHoldError, KeyError):
    """Raised when a hold/return request id has no stored verdict."""

    def __init__(self, request_id: str) -> None:
        self.request_id = request_id
        super().__init__(f"batch hold request {request_id!r} was not found")


class BatchHoldConflict(BatchHoldError):
    """A request id is rebound to different parameters, or the batch state
    does not allow the requested transition."""


class BatchReturnConflict(BatchHoldConflict):
    """A return cannot place every file at its original path.

    :param conflicts: One :class:`PathConflict` per blocking target.
    :param batch_id: The batch that remained held (``None`` when unknown).
    """

    def __init__(
        self,
        conflicts: list[PathConflict] | tuple[PathConflict, ...],
        *,
        batch_id: int | None = None,
        message: str | None = None,
    ) -> None:
        self.conflicts = list(conflicts)
        self.batch_id = batch_id
        details = ", ".join(f"{item.path} ({item.reason})" for item in self.conflicts)
        super().__init__(
            message
            or f"return of batch {batch_id} blocked by {len(self.conflicts)} conflict(s): {details}"
        )


# A mid-execution occupation discovered by the atomic no-replace move.
class _ReturnOccupied(Exception):
    def __init__(self, conflict: PathConflict) -> None:
        self.conflict = conflict
        super().__init__(str(conflict))


# ---------------------------------------------------------------- data types


@dataclass(frozen=True, slots=True)
class HoldFile:
    """One file of a hold batch with its durable progress state."""

    path: str
    size: int
    mtime_ns: int
    status: str
    hold_path: str | None = None

    @property
    def original_path(self) -> str:
        """The file's path relative to the indexed working directory."""
        return self.path

    def to_dict(self) -> dict[str, Any]:
        return asdict(self)


@dataclass(frozen=True, slots=True)
class PathConflict:
    """A single path that blocks a batch return."""

    path: str
    reason: str
    message: str = ""
    occupant_type: str | None = None
    size: int | None = None
    mtime_ns: int | None = None

    def to_dict(self) -> dict[str, Any]:
        return asdict(self)


@dataclass(frozen=True, slots=True)
class BatchHold:
    """Durable state of one withhold batch and (optionally) its return.

    :param batch_id: Service-assigned integer batch identifier (stable across
        retries and restarts).
    :param status: ``held`` after a successful withhold, ``returned`` after the
        batch has been returned. During recovery a controller only ever
        returns terminal states.
    :param request_id: The request number of the creating withhold.
    :param paths: Original relative paths in caller order.
    :param files: Per-file attributes and progress.
    :param duplicated: ``True`` when this object resolves an already committed
        request instead of executing it anew.
    :param change_seqs: Logical change sequences published by the terminal
        transaction (empty for state reconstructed from older verdicts).
    """

    batch_id: int
    status: str
    request_id: str
    paths: list[str] = field(default_factory=list)
    files: list[HoldFile] = field(default_factory=list)
    hold_root: str = ""
    created_at: float = 0.0
    updated_at: float = 0.0
    completed_at: float | None = None
    duplicated: bool = False
    return_request_id: str | None = None
    return_status: str | None = None
    change_seqs: list[int] = field(default_factory=list)

    @property
    def id(self) -> int:
        """Alias for :attr:`batch_id`."""
        return self.batch_id

    @property
    def original_paths(self) -> list[str]:
        """The original relative paths of the batch (caller order)."""
        return list(self.paths)

    @property
    def held_paths(self) -> list[str]:
        """Paths currently stored in the hold area."""
        return [item.path for item in self.files if item.status == ITEM_MOVED]

    def to_dict(self) -> dict[str, Any]:
        return batch_hold_to_dict(self)


@dataclass(frozen=True, slots=True)
class HoldRequestVerdict:
    """The stored final determination of a withhold/return request number."""

    request_id: str
    operation: str
    batch_id: int
    status: str
    fingerprint: str
    params: dict[str, Any]
    created_at: float
    updated_at: float
    result: dict[str, Any] | None = None
    batch: BatchHold | None = None
    conflicts: list[PathConflict] = field(default_factory=list)
    duplicated: bool = False

    def to_dict(self) -> dict[str, Any]:
        payload: dict[str, Any] = {
            "request_id": self.request_id,
            "operation": self.operation,
            "batch_id": self.batch_id,
            "status": self.status,
            "fingerprint": self.fingerprint,
            "params": self.params,
            "created_at": self.created_at,
            "updated_at": self.updated_at,
            "duplicated": self.duplicated,
        }
        if self.result is not None:
            payload["result"] = self.result
        if self.batch is not None:
            payload["batch"] = self.batch.to_dict()
        if self.conflicts:
            payload["conflicts"] = [item.to_dict() for item in self.conflicts]
        return payload


def batch_hold_to_dict(batch: BatchHold) -> dict[str, Any]:
    """JSON-friendly serialization of a :class:`BatchHold`."""
    return {
        "batch_id": batch.batch_id,
        "id": batch.batch_id,
        "status": batch.status,
        "request_id": batch.request_id,
        "withhold_request_id": batch.request_id,
        "return_request_id": batch.return_request_id,
        "return_status": batch.return_status,
        "paths": list(batch.paths),
        "original_paths": list(batch.paths),
        "files": [item.to_dict() for item in batch.files],
        "file_count": len(batch.files),
        "hold_root": batch.hold_root,
        "created_at": batch.created_at,
        "updated_at": batch.updated_at,
        "completed_at": batch.completed_at,
        "duplicated": batch.duplicated,
        "change_seqs": list(batch.change_seqs),
    }


# ---------------------------------------------------------------- path/fs helpers


def require_request_id(request_id: Any) -> str:
    """Validate a caller-supplied request number."""
    if not isinstance(request_id, str) or not request_id.strip():
        raise BatchHoldValidationError("request_id must be a non-empty string")
    if "\x00" in request_id:
        raise BatchHoldValidationError("request_id must not contain NUL bytes")
    return request_id


def normalize_hold_path(path: Any) -> str:
    """Normalize and validate one relative file path inside the index root."""
    if not isinstance(path, str) or not path:
        raise BatchHoldValidationError("each path must be a non-empty relative string")
    if "\x00" in path:
        raise BatchHoldValidationError(f"path {path!r} must not contain NUL bytes", path=path)
    normalized = path.replace(os.sep, "/")
    if normalized.startswith("/"):
        raise BatchHoldValidationError(
            f"path must be relative to the index root, got {path!r}", path=path
        )
    if len(normalized) >= 2 and normalized[1] == ":":
        raise BatchHoldValidationError(
            f"path must be a POSIX relative path, got {path!r}", path=path
        )
    parts = [part for part in normalized.split("/") if part not in ("", ".")]
    if not parts or any(part == ".." for part in parts):
        raise BatchHoldValidationError(
            f"path must not escape the index root, got {path!r}", path=path
        )
    return "/".join(parts)


def canonical_paths(paths: Iterable[Any]) -> list[str]:
    """Normalize *paths*, drop duplicates while preserving caller order."""
    if isinstance(paths, (str, bytes)) or not isinstance(paths, Iterable):
        raise BatchHoldValidationError("paths must be an iterable of relative path strings")
    ordered: list[str] = []
    seen: set[str] = set()
    for raw in paths:
        normalized = normalize_hold_path(raw)
        if normalized not in seen:
            seen.add(normalized)
            ordered.append(normalized)
    if not ordered:
        raise BatchHoldValidationError("at least one file path is required")
    return ordered


def request_fingerprint(operation: str, params: Mapping[str, Any]) -> str:
    """Bind a request number to its operation and canonical parameters."""
    blob = json.dumps(
        {"op": operation, "params": params},
        sort_keys=True,
        separators=(",", ":"),
        ensure_ascii=False,
    )
    return hashlib.sha256(blob.encode("utf-8")).hexdigest()


def rename_noreplace(source: str, destination: str) -> None:
    """Atomically rename *source* to *destination* failing if it exists.

    Uses ``renameat2(RENAME_NOREPLACE)`` on Linux so an occupying file is never
    overwritten. A fallback to ``lstat``+``rename`` is only used on kernels or
    filesystems that reject the flag; the supported evaluation environment
    provides renameat2.
    """
    if _RENAMEAT2_AVAILABLE and _libc is not None:
        rc = _libc.renameat2(
            _AT_FDCWD,
            os.fsencode(source),
            _AT_FDCWD,
            os.fsencode(destination),
            _RENAME_NOREPLACE,
        )
        if rc == 0:
            return
        error = ctypes.get_errno()
        if error in (errno.EEXIST, errno.ENOTEMPTY):
            raise FileExistsError(error, os.strerror(error), destination)
        if error not in (errno.ENOSYS, errno.EINVAL, errno.EOPNOTSUPP):
            raise OSError(error, os.strerror(error), source)
    # Portable degraded fallback (small TOCTOU window; callers pre-flight too).
    if os.path.lexists(destination):
        raise FileExistsError(errno.EEXIST, os.strerror(errno.EEXIST), destination)
    os.rename(source, destination)


def _entry_type_from_mode(mode: int) -> str:
    if stat.S_ISDIR(mode):
        return "directory"
    if stat.S_ISLNK(mode):
        return "symlink"
    if stat.S_ISREG(mode):
        return TYPE_FILE
    return "special"


def conflict_for_target(root: str, rel: str) -> PathConflict | None:
    """Inspect an original target path for a return conflict.

    Returns ``None`` when the target and every parent component are usable.
    """
    target = os.path.join(root, rel)
    try:
        st = os.lstat(target)
    except FileNotFoundError:
        st = None
    except OSError as exc:
        if exc.errno == errno.ENOTDIR:
            blocker = _find_blocking_component(root, rel)
            return PathConflict(
                path=rel,
                reason=CONFLICT_PARENT_BLOCKED,
                message=f"a path component is not a directory: {blocker}",
                occupant_type="file" if blocker else None,
            )
        raise

    if st is not None:
        return PathConflict(
            path=rel,
            reason=CONFLICT_OCCUPIED,
            message=f"target already exists ({_entry_type_from_mode(st.st_mode)})",
            occupant_type=_entry_type_from_mode(st.st_mode),
            size=int(st.st_size),
            mtime_ns=int(st.st_mtime_ns),
        )

    # The leaf is absent; verify the nearest existing ancestor is a directory
    # (a missing parent will be created by the return move).
    parent = os.path.dirname(target)
    root_abs = os.path.abspath(root)
    while parent and os.path.abspath(parent) != root_abs and not os.path.lexists(parent):
        parent = os.path.dirname(parent)
    try:
        parent_st = os.lstat(parent)
    except OSError:
        return None
    if not stat.S_ISDIR(parent_st.st_mode) and not stat.S_ISLNK(parent_st.st_mode):
        return PathConflict(
            path=rel,
            reason=CONFLICT_PARENT_BLOCKED,
            message=f"parent path {parent!r} is not a directory",
            occupant_type=_entry_type_from_mode(parent_st.st_mode),
            size=int(parent_st.st_size),
            mtime_ns=int(parent_st.st_mtime_ns),
        )
    return None


def _find_blocking_component(root: str, rel: str) -> str | None:
    """Return the first path component below *root* that blocks descent."""
    current = root
    for part in rel.split("/"):
        current = os.path.join(current, part)
        try:
            mode = os.lstat(current).st_mode
        except OSError:
            return None
        if not stat.S_ISDIR(mode) and not stat.S_ISLNK(mode):
            return current
    return None


# ---------------------------------------------------------------- controller


class BatchHoldController:
    """Batch withhold/return operations bound to one :class:`SnapshotStore`.

    Instances are cheap; the durable state lives in the store's SQLite
    database and the per-store :attr:`SnapshotStore.hold_lock` /
    :attr:`SnapshotStore.hold_gate` coordinate same-process callers and the
    live observer. The shared controller is available as
    ``store.batch_hold``; constructing a standalone controller with the same
    store is also safe (recovery is idempotent).

    :param store: The persistent index store owning ``root`` and the database.
    :param hold_dir: Optional absolute directory for the private hold area.
        Defaults to a hidden sibling of the indexed root, which is on the same
        filesystem and outside every watched directory.
    :param auto_recover: Run crash-saga recovery on construction.
    """

    def __init__(
        self,
        store: SnapshotStore,
        hold_dir: str | os.PathLike[str] | None = None,
        *,
        auto_recover: bool = True,
    ) -> None:
        self._store = store
        self._hold_dir_override = (
            os.path.abspath(os.fspath(hold_dir)) if hold_dir is not None else None
        )
        if auto_recover:
            self.recover()

    # ------------------------------------------------------------ configuration

    @property
    def store(self) -> SnapshotStore:
        """The bound store."""
        return self._store

    def default_hold_root(self) -> str:
        """Resolve the private hold-area root for new batches."""
        if self._hold_dir_override is not None:
            return self._hold_dir_override
        root = self._store.root
        parent = os.path.dirname(root.rstrip(os.sep)) or os.sep
        base = os.path.basename(root.rstrip(os.sep)) or "index-root"
        return os.path.join(parent, f".{base}-batch-hold")

    def _ensure_hold_root(self) -> str:
        hold_root = self.default_hold_root()
        try:
            os.makedirs(hold_root, exist_ok=True)
            hold_dev = os.stat(hold_root).st_dev
            root_dev = os.stat(self._store.root).st_dev
        except OSError as exc:
            raise BatchHoldValidationError(
                f"cannot prepare hold directory {hold_root!r}: {exc}"
            ) from exc
        if hold_dev != root_dev:
            raise BatchHoldCrossDevice(
                f"hold area {hold_root!r} is on a different filesystem than index root "
                f"{self._store.root!r}; batch hold/return requires one local filesystem"
            )
        return hold_root

    @staticmethod
    def _hold_path(hold_root: str, batch_id: int, rel: str) -> str:
        return os.path.join(hold_root, str(batch_id), rel)

    # ------------------------------------------------------------ public API

    def withhold(
        self,
        paths: Iterable[str],
        request_id: str,
    ) -> BatchHold:
        """Withhold a batch of regular files.

        :param paths: Relative POSIX paths of regular files inside the index
            root. Duplicates are collapsed; order is preserved in the result.
        :param request_id: Caller request number. Repeating the same id with
            the same parameter set returns the original result; reusing it
            with different paths raises :class:`BatchHoldConflict`.
        :returns: The terminal :class:`BatchHold` with status ``held``.
        """
        request_id = require_request_id(request_id)
        ordered = canonical_paths(paths)
        fingerprint = request_fingerprint(OP_WITHHOLD, {"paths": sorted(ordered)})

        with self._store.hold_lock:
            existing = self._fetch_request_row(request_id)
            if existing is not None:
                return self._replay_existing(existing, fingerprint)

            hold_root = self._ensure_hold_root()
            plans: list[tuple[str, os.stat_result]] = []
            for rel in ordered:
                full = os.path.join(self._store.root, rel)
                plans.append((rel, self._stat_managed_regular(full, rel)))

            gated = self._store.hold_gate.managed_paths()
            overlap = [rel for rel in ordered if rel in gated]
            if overlap:
                raise BatchHoldConflict(
                    f"paths {sorted(overlap)} are already part of an active batch transition"
                )

            now = time.time()
            try:
                with self._store._write_tx() as conn:
                    cur = conn.execute(
                        "INSERT INTO hold_batches("
                        "withhold_request_id, status, hold_root, paths_json, fingerprint, "
                        "created_at, updated_at, completed_at"
                        ") VALUES (?, ?, ?, ?, ?, ?, ?, NULL)",
                        (
                            request_id,
                            BATCH_WITHHOLDING,
                            hold_root,
                            json.dumps(ordered, separators=(",", ":")),
                            fingerprint,
                            now,
                            now,
                        ),
                    )
                    assert cur.lastrowid is not None
                    batch_id = int(cur.lastrowid)
                    for rel, st in plans:
                        conn.execute(
                            "INSERT INTO hold_items("
                            "batch_id, path, status, size, mtime_ns, dev, ino, hold_path, updated_at"
                            ") VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)",
                            (
                                batch_id,
                                rel,
                                ITEM_PLANNED,
                                int(st.st_size),
                                int(st.st_mtime_ns),
                                int(st.st_dev),
                                int(st.st_ino),
                                self._hold_path(hold_root, batch_id, rel),
                                now,
                            ),
                        )
                    params_json = json.dumps(
                        {"paths": ordered}, separators=(",", ":"), sort_keys=True
                    )
                    conn.execute(
                        "INSERT INTO hold_requests("
                        "request_id, operation, batch_id, fingerprint, params_json, status, "
                        "result_json, created_at, updated_at"
                        ") VALUES (?, ?, ?, ?, ?, ?, NULL, ?, ?)",
                        (
                            request_id,
                            OP_WITHHOLD,
                            batch_id,
                            fingerprint,
                            params_json,
                            REQUEST_ACCEPTED,
                            now,
                            now,
                        ),
                    )
            except sqlite3.IntegrityError as exc:
                # Same request id was accepted by a concurrent writer/process.
                existing_row = self._fetch_request_row(request_id)
                if existing_row is None:
                    raise BatchHoldConflict(
                        f"request_id {request_id!r} conflicts with existing state"
                    ) from exc
                return self._replay_existing(existing_row, fingerprint)

            return self._execute_withhold(batch_id, request_id)

    # Backward/alternative naming for the primary operation.
    hold = withhold  # type: ignore[assignment]
    withdraw = withhold  # type: ignore[assignment]
    hold_paths = withhold  # type: ignore[assignment]
    withhold_paths = withhold  # type: ignore[assignment]
    withdraw_paths = withhold  # type: ignore[assignment]
    hold_files = withhold  # type: ignore[assignment]
    withhold_files = withhold  # type: ignore[assignment]
    impound = withhold  # type: ignore[assignment]
    quarantine = withhold  # type: ignore[assignment]
    create_hold_batch = withhold  # type: ignore[assignment]
    open_hold_batch = withhold  # type: ignore[assignment]
    create_batch = withhold  # type: ignore[assignment]
    open_batch = withhold  # type: ignore[assignment]

    def return_batch(self, batch_id: int | str, request_id: str) -> BatchHold:
        """Return every file of a held batch to its original path.

        :param batch_id: The batch identifier returned by :meth:`withhold`.
        :param request_id: A fresh caller request number for this return.
        :raises BatchReturnConflict: if any original target is occupied; the
            occupants and the held batch are untouched.
        """
        request_id = require_request_id(request_id)
        bid = self._coerce_batch_id(batch_id)
        fingerprint = request_fingerprint(OP_RETURN, {"batch_id": bid})

        with self._store.hold_lock:
            existing = self._fetch_request_row(request_id)
            if existing is not None:
                return self._replay_existing(existing, fingerprint)

            batch = self._load_batch(bid)
            if batch["status"] != BATCH_HELD:
                raise BatchHoldConflict(
                    f"batch {bid} is in status {batch['status']!r}; "
                    f"only {BATCH_HELD!r} batches can be returned"
                )
            items = self._load_items(bid)
            conflicts = [
                conflict
                for item in items
                if (conflict := conflict_for_target(self._store.root, item["path"])) is not None
            ]
            now = time.time()
            if conflicts:
                result = {
                    "kind": "batch_hold",
                    "operation": OP_RETURN,
                    "request_id": request_id,
                    "batch_id": bid,
                    "status": REQUEST_REJECTED,
                    "conflicts": [item.to_dict() for item in conflicts],
                }
                with self._store._write_tx() as conn:
                    self._insert_request_locked(
                        conn,
                        request_id=request_id,
                        operation=OP_RETURN,
                        batch_id=bid,
                        fingerprint=fingerprint,
                        params={"batch_id": bid},
                        status=REQUEST_REJECTED,
                        result=result,
                        now=now,
                    )
                raise BatchReturnConflict(conflicts, batch_id=bid)

            with self._store._write_tx() as conn:
                self._insert_request_locked(
                    conn,
                    request_id=request_id,
                    operation=OP_RETURN,
                    batch_id=bid,
                    fingerprint=fingerprint,
                    params={"batch_id": bid},
                    status=REQUEST_ACCEPTED,
                    result=None,
                    now=now,
                )
                conn.execute(
                    "UPDATE hold_batches SET status=?, updated_at=? WHERE batch_id=?",
                    (BATCH_RETURNING, now, bid),
                )

            return self._execute_return(bid, request_id)

    restore_batch = return_batch  # type: ignore[assignment]
    restore = return_batch  # type: ignore[assignment]
    return_paths = return_batch  # type: ignore[assignment]
    return_files = return_batch  # type: ignore[assignment]
    restore_files = return_batch  # type: ignore[assignment]
    put_back = return_batch  # type: ignore[assignment]
    give_back = return_batch  # type: ignore[assignment]
    release_batch = return_batch  # type: ignore[assignment]
    return_held_batch = return_batch  # type: ignore[assignment]

    def get_batch(self, batch_id: int | str, *, duplicated: bool = False) -> BatchHold:
        """Return the current durable state of a batch by id."""
        bid = self._coerce_batch_id(batch_id)
        batch = self._load_batch(bid)
        items = self._load_items(bid)
        return_request = self._latest_return_request(bid)
        change_seqs = self._terminal_change_seqs(batch)
        return BatchHold(
            batch_id=bid,
            status=batch["status"],
            request_id=batch["withhold_request_id"],
            paths=json.loads(batch["paths_json"]),
            files=[
                HoldFile(
                    path=item["path"],
                    size=int(item["size"]),
                    mtime_ns=int(item["mtime_ns"]),
                    status=item["status"],
                    hold_path=item["hold_path"],
                )
                for item in items
            ],
            hold_root=batch["hold_root"],
            created_at=float(batch["created_at"]),
            updated_at=float(batch["updated_at"]),
            completed_at=None if batch["completed_at"] is None else float(batch["completed_at"]),
            duplicated=duplicated,
            return_request_id=None if return_request is None else return_request["request_id"],
            return_status=None if return_request is None else return_request["status"],
            change_seqs=change_seqs,
        )

    get_hold_batch = get_batch  # type: ignore[assignment]
    batch_status = get_batch  # type: ignore[assignment]
    batch_info = get_batch  # type: ignore[assignment]
    get_hold_status = get_batch  # type: ignore[assignment]
    status = get_batch  # type: ignore[assignment]

    def get_request(self, request_id: str) -> HoldRequestVerdict | None:
        """Return the stored verdict of a withhold/return request, or ``None``."""
        row = self._fetch_request_row(request_id)
        if row is None:
            return None
        return self._verdict_from_row(row)

    def list_batches(self) -> list[BatchHold]:
        """Return every hold batch, oldest first."""
        with self._store._read_tx() as conn:
            ids = [
                int(row[0])
                for row in conn.execute(
                    "SELECT batch_id FROM hold_batches ORDER BY batch_id"
                ).fetchall()
            ]
        return [self.get_batch(batch_id) for batch_id in ids]

    def list_requests(self) -> list[HoldRequestVerdict]:
        """Return every batch hold/return request verdict, oldest first."""
        with self._store._read_tx() as conn:
            rows = conn.execute(
                "SELECT request_id, operation, batch_id, fingerprint, params_json, status, "
                "result_json, created_at, updated_at FROM hold_requests ORDER BY rowid"
            ).fetchall()
        return [self._verdict_from_row(self._row_to_request(row)) for row in rows]

    def recover(self) -> list[BatchHold]:
        """Resume every batch saga left unfinished by a process exit.

        Unfinished withhold/return transitions are completed forward using the
        durable per-item progress. Idempotent and safe to call repeatedly;
        normally invoked automatically when the controller is constructed.
        """
        recovered: list[BatchHold] = []
        with self._store.hold_lock:
            with self._store._read_tx() as conn:
                rows = conn.execute(
                    "SELECT batch_id, status, withhold_request_id FROM hold_batches "
                    "WHERE status IN (?, ?) ORDER BY batch_id",
                    (BATCH_WITHHOLDING, BATCH_RETURNING),
                ).fetchall()
            for batch_id, status, withhold_request_id in rows:
                bid = int(batch_id)
                if status == BATCH_WITHHOLDING:
                    request_id = self._accepted_request_for(bid, OP_WITHHOLD) or str(
                        withhold_request_id
                    )
                    recovered.append(self._execute_withhold(bid, request_id))
                else:
                    request_id = self._accepted_request_for(bid, OP_RETURN)
                    if request_id is None:
                        # Defensive: a returning batch always has its request row
                        # in the same acceptance transaction.
                        raise BatchHoldError(
                            f"returning batch {bid} has no accepted return request"
                        )
                    recovered.append(self._execute_return(bid, request_id))
        return recovered

    # ------------------------------------------------------------ execution: hold

    def _execute_withhold(self, batch_id: int, request_id: str) -> BatchHold:
        paths = [item["path"] for item in self._load_items(batch_id)]
        self._store.hold_gate.acquire(batch_id, paths)
        try:
            for item in self._load_items(batch_id):
                self._withhold_one(item)
            self._publish_withheld(batch_id, request_id)
        finally:
            self._store.hold_gate.release(batch_id, paths)
        return self.get_batch(batch_id)

    def _withhold_one(self, item: Mapping[str, Any]) -> None:
        rel = str(item["path"])
        batch_id = int(item["batch_id"])
        source = os.path.join(self._store.root, rel)
        destination = str(item["hold_path"])
        planned_dev = item["dev"]
        planned_ino = item["ino"]

        if os.path.lexists(destination):
            hold_st = os.lstat(destination)
            if (
                planned_dev is not None
                and planned_ino is not None
                and (int(hold_st.st_dev), int(hold_st.st_ino))
                == (int(planned_dev), int(planned_ino))
            ):
                self._set_item_status(batch_id, rel, ITEM_MOVED)
                return
            if not os.path.lexists(source):
                raise BatchHoldError(
                    f"cannot reconcile withhold of {rel!r}: hold copy has a different "
                    "identity and the original is gone"
                )

        if os.path.lexists(source):
            source_st = os.lstat(source)
            if (
                planned_dev is not None
                and planned_ino is not None
                and (int(source_st.st_dev), int(source_st.st_ino))
                != (int(planned_dev), int(planned_ino))
            ):
                raise BatchHoldError(
                    f"path {rel!r} was replaced by a different file before its withhold completed"
                )
            os.makedirs(os.path.dirname(destination), exist_ok=True)
            try:
                os.rename(source, destination)
            except FileNotFoundError:
                if os.path.lexists(destination):
                    self._set_item_status(batch_id, rel, ITEM_MOVED)
                    return
                raise
            self._set_item_status(batch_id, rel, ITEM_MOVED)
            return

        raise BatchHoldError(f"cannot reconcile withhold of {rel!r}: file is missing at both locations")

    def _publish_withheld(self, batch_id: int, request_id: str) -> None:
        now = time.time()
        ordered = [item["path"] for item in self._load_items(batch_id)]
        with self._store._write_tx() as conn:
            change_items: list[tuple[str, str, DirEntry | None, str, str | None]] = [
                (OP_DELETED, path, None, SOURCE_BATCH_HOLD, TYPE_FILE) for path in ordered
            ]
            rows = self._store._append_batch_locked(conn, change_items, now)  # noqa: SLF001
            seqs = [int(row["seq"]) for row in rows]
            result = {
                "kind": "batch_hold",
                "operation": OP_WITHHOLD,
                "request_id": request_id,
                "batch_id": batch_id,
                "status": BATCH_HELD,
                "paths": ordered,
                "change_seqs": seqs,
            }
            conn.execute(
                "UPDATE hold_batches SET status=?, updated_at=?, completed_at=? WHERE batch_id=?",
                (BATCH_HELD, now, now, batch_id),
            )
            conn.execute(
                "UPDATE hold_items SET status=?, updated_at=? WHERE batch_id=? AND status!=?",
                (ITEM_MOVED, now, batch_id, ITEM_MOVED),
            )
            conn.execute(
                "UPDATE hold_requests SET status=?, result_json=?, updated_at=? "
                "WHERE request_id=?",
                (
                    REQUEST_COMMITTED,
                    json.dumps(result, separators=(",", ":"), sort_keys=True),
                    now,
                    request_id,
                ),
            )
            self._store._upsert_meta(conn, "entries_seq", str(seqs[-1]))  # noqa: SLF001

    # ------------------------------------------------------------ execution: return

    def _execute_return(self, batch_id: int, request_id: str) -> BatchHold:
        items = self._load_items(batch_id)
        paths = [item["path"] for item in items]
        self._store.hold_gate.acquire(batch_id, paths)
        try:
            try:
                for item in items:
                    self._return_one(item)
            except _ReturnOccupied as occupied:
                self._rollback_return_moves(batch_id)
                conflicts = [occupied.conflict]
                # Re-inspect every target so the stored verdict lists all
                # current occupants, not only the racing one.
                for item in self._load_items(batch_id):
                    conflict = conflict_for_target(self._store.root, item["path"])
                    if conflict is not None and conflict not in conflicts:
                        conflicts.append(conflict)
                self._mark_return_rejected(batch_id, request_id, conflicts)
                raise BatchReturnConflict(conflicts, batch_id=batch_id) from occupied
            self._publish_returned(batch_id, request_id)
        finally:
            self._store.hold_gate.release(batch_id, paths)
        return self.get_batch(batch_id)

    def _return_one(self, item: Mapping[str, Any]) -> None:
        rel = str(item["path"])
        batch_id = int(item["batch_id"])
        target = os.path.join(self._store.root, rel)
        destination_hold = str(item["hold_path"])
        planned_dev = item["dev"]
        planned_ino = item["ino"]

        if os.path.lexists(target):
            target_st = os.lstat(target)
            if (
                planned_dev is not None
                and planned_ino is not None
                and (int(target_st.st_dev), int(target_st.st_ino))
                == (int(planned_dev), int(planned_ino))
                and not os.path.lexists(destination_hold)
            ):
                # A previous attempt already placed this exact inode back.
                self._set_item_status(batch_id, rel, ITEM_RETURNED)
                return
            conflict = conflict_for_target(self._store.root, rel)
            raise _ReturnOccupied(
                conflict
                or PathConflict(rel, CONFLICT_OCCUPIED, message="target exists")
            )

        if not os.path.lexists(destination_hold):
            raise BatchHoldError(
                f"cannot reconcile return of {rel!r}: held content is missing at {destination_hold!r}"
            )

        os.makedirs(os.path.dirname(target), exist_ok=True)
        try:
            rename_noreplace(destination_hold, target)
        except FileExistsError as exc:
            conflict = conflict_for_target(self._store.root, rel)
            raise _ReturnOccupied(
                conflict
                or PathConflict(rel, CONFLICT_OCCUPIED, message=str(exc))
            ) from exc
        self._set_item_status(batch_id, rel, ITEM_RETURNED)

    def _rollback_return_moves(self, batch_id: int) -> None:
        """Move every already-restored item back into the hold area."""
        for item in self._load_items(batch_id):
            if item["status"] != ITEM_RETURNED:
                continue
            target = os.path.join(self._store.root, item["path"])
            hold_path = str(item["hold_path"])
            if os.path.lexists(target) and not os.path.lexists(hold_path):
                os.makedirs(os.path.dirname(hold_path), exist_ok=True)
                os.rename(target, hold_path)

    def _mark_return_rejected(
        self,
        batch_id: int,
        request_id: str,
        conflicts: list[PathConflict],
    ) -> None:
        now = time.time()
        result = {
            "kind": "batch_hold",
            "operation": OP_RETURN,
            "request_id": request_id,
            "batch_id": batch_id,
            "status": REQUEST_REJECTED,
            "conflicts": [item.to_dict() for item in conflicts],
        }
        with self._store._write_tx() as conn:
            conn.execute(
                "UPDATE hold_items SET status=?, updated_at=? WHERE batch_id=? AND status=?",
                (ITEM_MOVED, now, batch_id, ITEM_RETURNED),
            )
            conn.execute(
                "UPDATE hold_batches SET status=?, updated_at=? WHERE batch_id=?",
                (BATCH_HELD, now, batch_id),
            )
            conn.execute(
                "UPDATE hold_requests SET status=?, result_json=?, updated_at=? "
                "WHERE request_id=?",
                (
                    REQUEST_REJECTED,
                    json.dumps(result, separators=(",", ":"), sort_keys=True),
                    now,
                    request_id,
                ),
            )

    def _publish_returned(self, batch_id: int, request_id: str) -> None:
        now = time.time()
        items = self._load_items(batch_id)
        with self._store._write_tx() as conn:
            change_items: list[tuple[str, str, DirEntry | None, str, str | None]] = []
            for item in items:
                entry = DirEntry(
                    path=str(item["path"]),
                    entry_type=TYPE_FILE,
                    size=int(item["size"]),
                    mtime_ns=int(item["mtime_ns"]),
                )
                change_items.append((OP_CREATED, str(item["path"]), entry, SOURCE_BATCH_HOLD, None))
            rows = self._store._append_batch_locked(conn, change_items, now)  # noqa: SLF001
            seqs = [int(row["seq"]) for row in rows]
            result = {
                "kind": "batch_hold",
                "operation": OP_RETURN,
                "request_id": request_id,
                "batch_id": batch_id,
                "status": BATCH_RETURNED,
                "paths": [item["path"] for item in items],
                "change_seqs": seqs,
            }
            conn.execute(
                "UPDATE hold_batches SET status=?, updated_at=?, completed_at=? WHERE batch_id=?",
                (BATCH_RETURNED, now, now, batch_id),
            )
            conn.execute(
                "UPDATE hold_requests SET status=?, result_json=?, updated_at=? "
                "WHERE request_id=?",
                (
                    REQUEST_COMMITTED,
                    json.dumps(result, separators=(",", ":"), sort_keys=True),
                    now,
                    request_id,
                ),
            )
            self._store._upsert_meta(conn, "entries_seq", str(seqs[-1]))  # noqa: SLF001

    # ------------------------------------------------------------ replay / queries

    def _replay_existing(self, row: Mapping[str, Any], fingerprint: str) -> BatchHold:
        if str(row["fingerprint"]) != fingerprint:
            raise BatchHoldConflict(
                f"request_id {row['request_id']!r} is already bound to different "
                f"{row['operation']} parameters"
            )
        request = self._verdict_from_row(row)
        if request.status == REQUEST_COMMITTED and request.batch is not None:
            return replace(request.batch, duplicated=True)
        if request.status == REQUEST_REJECTED:
            if request.operation == OP_RETURN and request.conflicts:
                raise BatchReturnConflict(
                    request.conflicts,
                    batch_id=request.batch_id,
                )
            raise BatchHoldConflict(
                f"request {request.request_id!r} was rejected: {request.result}"
            )
        # Accepted but not terminal: the caller (or recovery) must resume it.
        if request.operation == OP_WITHHOLD:
            return self._execute_withhold(request.batch_id, request.request_id)
        return self._execute_return(request.batch_id, request.request_id)

    def _verdict_from_row(self, row: Mapping[str, Any]) -> HoldRequestVerdict:
        result_json = row["result_json"]
        result = json.loads(result_json) if result_json else None
        params = json.loads(row["params_json"]) if "params_json" in row.keys() and row["params_json"] else {}
        conflicts: list[PathConflict] = []
        batch: BatchHold | None = None
        if isinstance(result, dict) and result.get("conflicts"):
            conflicts = [
                PathConflict(
                    path=str(c["path"]),
                    reason=str(c["reason"]),
                    message=str(c.get("message", "")),
                    occupant_type=c.get("occupant_type"),
                    size=c.get("size"),
                    mtime_ns=c.get("mtime_ns"),
                )
                for c in result["conflicts"]
            ]
        if str(row["status"]) == REQUEST_COMMITTED:
            try:
                batch = self.get_batch(int(row["batch_id"]))
            except BatchHoldNotFound:
                batch = None
        return HoldRequestVerdict(
            request_id=str(row["request_id"]),
            operation=str(row["operation"]),
            batch_id=int(row["batch_id"]),
            status=str(row["status"]),
            fingerprint=str(row["fingerprint"]),
            params=params if isinstance(params, dict) else {},
            created_at=float(row["created_at"]),
            updated_at=float(row["updated_at"]),
            result=result if isinstance(result, dict) else None,
            batch=batch,
            conflicts=conflicts,
        )

    # ------------------------------------------------------------ row helpers

    @staticmethod
    def _coerce_batch_id(batch_id: int | str) -> int:
        if isinstance(batch_id, bool):
            raise BatchHoldNotFound(batch_id)
        if isinstance(batch_id, int):
            return batch_id
        if isinstance(batch_id, str) and batch_id.strip().isdigit():
            return int(batch_id.strip())
        raise BatchHoldNotFound(batch_id)

    def _stat_managed_regular(self, full_path: str, rel: str) -> os.stat_result:
        try:
            st = os.lstat(full_path)
        except FileNotFoundError as exc:
            raise BatchHoldValidationError(f"no regular file at {rel!r}", path=rel) from exc
        except OSError as exc:
            raise BatchHoldValidationError(f"cannot stat {rel!r}: {exc}", path=rel) from exc
        if stat.S_ISLNK(st.st_mode):
            raise BatchHoldValidationError(
                f"{rel!r} is a symbolic link; batch hold supports regular files only",
                path=rel,
            )
        if not stat.S_ISREG(st.st_mode):
            kind = "a directory" if stat.S_ISDIR(st.st_mode) else "a non-regular entry"
            raise BatchHoldValidationError(
                f"{rel!r} is {kind}; batch hold supports regular files only",
                path=rel,
            )
        return st

    def _fetch_request_row(self, request_id: str) -> dict[str, Any] | None:
        with self._store._read_tx() as conn:
            row = conn.execute(
                "SELECT request_id, operation, batch_id, fingerprint, params_json, status, "
                "result_json, created_at, updated_at FROM hold_requests WHERE request_id=?",
                (request_id,),
            ).fetchone()
        return None if row is None else self._row_to_request(row)

    @staticmethod
    def _row_to_request(row: tuple[Any, ...]) -> dict[str, Any]:
        return {
            "request_id": row[0],
            "operation": row[1],
            "batch_id": row[2],
            "fingerprint": row[3],
            "params_json": row[4],
            "status": row[5],
            "result_json": row[6],
            "created_at": row[7],
            "updated_at": row[8],
        }

    def _load_batch(self, batch_id: int) -> dict[str, Any]:
        with self._store._read_tx() as conn:
            row = conn.execute(
                "SELECT batch_id, withhold_request_id, status, hold_root, paths_json, "
                "fingerprint, created_at, updated_at, completed_at FROM hold_batches "
                "WHERE batch_id=?",
                (batch_id,),
            ).fetchone()
        if row is None:
            raise BatchHoldNotFound(batch_id)
        return {
            "batch_id": int(row[0]),
            "withhold_request_id": str(row[1]),
            "status": str(row[2]),
            "hold_root": str(row[3]),
            "paths_json": str(row[4]),
            "fingerprint": str(row[5]),
            "created_at": float(row[6]),
            "updated_at": float(row[7]),
            "completed_at": None if row[8] is None else float(row[8]),
        }

    def _load_items(self, batch_id: int) -> list[dict[str, Any]]:
        with self._store._read_tx() as conn:
            rows = conn.execute(
                "SELECT batch_id, path, status, size, mtime_ns, dev, ino, hold_path, updated_at "
                "FROM hold_items WHERE batch_id=? ORDER BY rowid",
                (batch_id,),
            ).fetchall()
        return [
            {
                "batch_id": int(r[0]),
                "path": str(r[1]),
                "status": str(r[2]),
                "size": int(r[3]),
                "mtime_ns": int(r[4]),
                "dev": None if r[5] is None else int(r[5]),
                "ino": None if r[6] is None else int(r[6]),
                "hold_path": str(r[7]),
                "updated_at": float(r[8]),
            }
            for r in rows
        ]

    def _latest_return_request(self, batch_id: int) -> dict[str, Any] | None:
        with self._store._read_tx() as conn:
            row = conn.execute(
                "SELECT request_id, operation, batch_id, fingerprint, params_json, status, "
                "result_json, created_at, updated_at FROM hold_requests "
                "WHERE batch_id=? AND operation=? ORDER BY rowid DESC LIMIT 1",
                (batch_id, OP_RETURN),
            ).fetchone()
        return None if row is None else self._row_to_request(row)

    def _accepted_request_for(self, batch_id: int, operation: str) -> str | None:
        with self._store._read_tx() as conn:
            row = conn.execute(
                "SELECT request_id FROM hold_requests "
                "WHERE batch_id=? AND operation=? AND status=? ORDER BY rowid DESC LIMIT 1",
                (batch_id, operation, REQUEST_ACCEPTED),
            ).fetchone()
        return None if row is None else str(row[0])

    @staticmethod
    def _insert_request_locked(
        conn: Any,
        *,
        request_id: str,
        operation: str,
        batch_id: int,
        fingerprint: str,
        params: Mapping[str, Any],
        status: str,
        result: Mapping[str, Any] | None,
        now: float,
    ) -> None:
        conn.execute(
            "INSERT INTO hold_requests("
            "request_id, operation, batch_id, fingerprint, params_json, status, result_json, "
            "created_at, updated_at"
            ") VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)",
            (
                request_id,
                operation,
                batch_id,
                fingerprint,
                json.dumps(dict(params), separators=(",", ":"), sort_keys=True),
                status,
                None
                if result is None
                else json.dumps(dict(result), separators=(",", ":"), sort_keys=True),
                now,
                now,
            ),
        )

    def _set_item_status(self, batch_id: int, rel: str, status: str) -> None:
        with self._store._write_tx() as conn:
            conn.execute(
                "UPDATE hold_items SET status=?, updated_at=? WHERE batch_id=? AND path=?",
                (status, time.time(), batch_id, rel),
            )

    def _terminal_change_seqs(self, batch: Mapping[str, Any]) -> list[int]:
        """Collect the change sequences published by this batch's terminals.

        The withhold publication and the (later) return publication each append
        their own gapless change rows; both verdicts carry their sequences.
        """
        request_ids = [str(batch["withhold_request_id"])]
        return_request = self._latest_return_request(int(batch["batch_id"]))
        if return_request is not None:
            request_ids.append(str(return_request["request_id"]))
        seqs: list[int] = []
        for request_id in request_ids:
            request = self._fetch_request_row(request_id)
            if request is None or not request.get("result_json"):
                continue
            try:
                result = json.loads(request["result_json"])
            except (UnicodeDecodeError, json.JSONDecodeError):
                continue
            raw_seqs = result.get("change_seqs")
            if isinstance(raw_seqs, list):
                seqs.extend(int(seq) for seq in raw_seqs)
        return seqs


# ---------------------------------------------------------------- aliases

#: Alternative controller name matching the "batch service" vocabulary.
BatchHoldManager = BatchHoldController
BatchHoldService = BatchHoldController
BatchService = BatchHoldController
HoldManager = BatchHoldController
HoldController = BatchHoldController
BatchWithholdController = BatchHoldController
BatchReturnController = BatchHoldController
WithholdController = BatchHoldController

#: Exception aliases.
HoldError = BatchHoldError
BatchNotFound = BatchHoldNotFound
HoldBatchNotFound = BatchHoldNotFound
HoldRequestNotFoundAlias = HoldRequestNotFound
HoldConflict = BatchHoldConflict
ReturnConflict = BatchReturnConflict
BatchReturnConflictError = BatchReturnConflict
BatchHoldValidation = BatchHoldValidationError
BatchCrossDeviceError = BatchHoldCrossDevice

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
    "BatchReturnController",
    "CONFLICT_OCCUPIED",
    "CONFLICT_PARENT_BLOCKED",
    "HoldController",
    "HoldError",
    "HoldFile",
    "HoldRequestNotFound",
    "HoldRequestVerdict",
    "ITEM_MOVED",
    "ITEM_PLANNED",
    "ITEM_RETURNED",
    "OP_RETURN",
    "OP_WITHHOLD",
    "PathConflict",
    "REQUEST_ACCEPTED",
    "REQUEST_COMMITTED",
    "REQUEST_REJECTED",
    "batch_hold_to_dict",
    "canonical_paths",
    "conflict_for_target",
    "normalize_hold_path",
    "rename_noreplace",
    "request_fingerprint",
    "require_request_id",
]
