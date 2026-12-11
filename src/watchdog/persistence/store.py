""":mod:`watchdog.persistence.store`
:synopsis: SQLite-backed durable directory snapshots, change log and views.

The store is the durable heart of the persistence layer. One SQLite database
(WAL mode, ``synchronous=FULL``) holds:

``entries``
    The latest known directory state: relative path, type, size and
    modification time. File contents are never stored.
``snapshots`` / ``snapshot_entries``
    Immutable, named directory-state views. A snapshot materializes the
    current state at a sequence number and is retained while any view opened
    against it still exists.
``changes``
    An append-only change log. Every row carries a monotonic gapless sequence
    number, an operation (``created`` / ``modified`` / ``deleted``), the
    relative path and the resulting entry attributes.
``views``
    Named consumer views. Each view points at a snapshot (its fixed starting
    state) and stores its own acknowledgement sequence.

Crash safety
------------

Every logical batch (event application, reconciliation, snapshot creation,
acknowledgement) is committed in *one* SQLite transaction. SQLite's WAL commit
is atomic: a process killed while frames or the database header are being
written leaves either a fully committed transaction or no transaction at all.
On open, :meth:`SnapshotStore._recover` validates the database and rebuilds the
derived ``entries`` table from the append-only log if their high-water marks
ever disagree, so a torn status page can neither expose a half-applied batch
nor roll back previously committed work.

Reclamation
-----------

Change-log rows and snapshot rows are only reclaimed up to the minimum
acknowledgement of all live views. A slow consumer's unacknowledged changes
(and the snapshot its reads fold from) are therefore never deleted.
"""

from __future__ import annotations

import contextlib
import json
import os
import sqlite3
import threading
import time
import uuid
from collections.abc import Iterator
from contextlib import contextmanager
from dataclasses import dataclass
from typing import TYPE_CHECKING, Any

from watchdog.persistence.scanner import TYPE_FILE, DirEntry

if TYPE_CHECKING:
    from collections.abc import Iterable, Mapping

    from watchdog.persistence.inspection import (
        BatchManifest,
        CarryOver,
        InspectionBatchInfo,
        InspectionController,
        InspectionReport,
        PublishStatus,
    )

#: Change operation markers.
OP_CREATED = "created"
OP_MODIFIED = "modified"
OP_DELETED = "deleted"

#: Origin markers stored on each change row.
SOURCE_WATCH = "watch"
SOURCE_RECONCILE = "reconcile"
#: Origin for changes submitted through an idempotent caller request.
SOURCE_REQUEST = "request"
#: Origin for the atomic state transition published by a batch hold/return.
SOURCE_BATCH_HOLD = "batch_hold"

#: Prefix for snapshots that back named views.
_VIEW_SNAPSHOT_PREFIX = "__view__:"

_SCHEMA_VERSION = "3"

#: Inspection batch lifecycle markers.
INSPECTION_OPEN = "open"
INSPECTION_PUBLISHED = "published"

#: Cluster roles persisted in ``meta['cluster_role']``.
ROLE_ACTIVE = "active"
ROLE_STANDBY = "standby"
ROLE_RETIRED = "retired"

_SCHEMA = """
CREATE TABLE IF NOT EXISTS entries (
    path       TEXT PRIMARY KEY,
    entry_type TEXT NOT NULL,
    size       INTEGER NOT NULL,
    mtime_ns   INTEGER NOT NULL
);

CREATE TABLE IF NOT EXISTS snapshots (
    snapshot_id   INTEGER PRIMARY KEY AUTOINCREMENT,
    name          TEXT UNIQUE,
    baseline_seq  INTEGER NOT NULL,
    created_at    REAL NOT NULL
);

CREATE TABLE IF NOT EXISTS snapshot_entries (
    snapshot_id INTEGER NOT NULL REFERENCES snapshots(snapshot_id) ON DELETE CASCADE,
    path        TEXT NOT NULL,
    entry_type  TEXT NOT NULL,
    size        INTEGER NOT NULL,
    mtime_ns    INTEGER NOT NULL,
    PRIMARY KEY (snapshot_id, path)
);

CREATE TABLE IF NOT EXISTS changes (
    seq        INTEGER PRIMARY KEY,
    operation  TEXT NOT NULL,
    path       TEXT NOT NULL,
    entry_type TEXT,
    size       INTEGER,
    mtime_ns   INTEGER,
    source     TEXT NOT NULL,
    created_at REAL NOT NULL
);

CREATE TABLE IF NOT EXISTS views (
    view_id     INTEGER PRIMARY KEY AUTOINCREMENT,
    name        TEXT UNIQUE NOT NULL,
    snapshot_id INTEGER NOT NULL REFERENCES snapshots(snapshot_id),
    ack_seq     INTEGER NOT NULL,
    created_at  REAL NOT NULL
);

CREATE TABLE IF NOT EXISTS meta (
    key   TEXT PRIMARY KEY,
    value TEXT NOT NULL
);

-- Durable per-path change evidence, maintained in the same transaction as
-- every change batch. ``generation`` increments on every committed change that
-- affects the path, and ``last_op`` / ``last_seq`` describe the newest one.
-- Rows survive change-log reclamation, and a deletion leaves a tombstone, so an
-- inspection batch can always tell whether a path changed since its creation
-- even after the ordinary consumers acknowledged the history away.
CREATE TABLE IF NOT EXISTS path_versions (
    path        TEXT PRIMARY KEY,
    generation  INTEGER NOT NULL,
    last_op     TEXT NOT NULL,
    last_seq    INTEGER NOT NULL,
    entry_type  TEXT NOT NULL,
    delete_seq  INTEGER,
    delete_type TEXT
);

-- Inspection batches opened over a relative sub-directory. A batch is anchored
-- at the change-log sequence and its state generation visible when it was
-- created; both are needed because reclamation can remove log rows.
CREATE TABLE IF NOT EXISTS inspection_batches (
    batch_id        INTEGER PRIMARY KEY AUTOINCREMENT,
    directory       TEXT NOT NULL,
    anchor_seq      INTEGER NOT NULL,
    state_generation INTEGER NOT NULL,
    previous_batch  INTEGER,
    created_at      REAL NOT NULL
);

-- Frozen file manifest of a batch (directories are not inspected).
CREATE TABLE IF NOT EXISTS inspection_files (
    batch_id  INTEGER NOT NULL REFERENCES inspection_batches(batch_id) ON DELETE CASCADE,
    path      TEXT NOT NULL,
    size      INTEGER NOT NULL,
    mtime_ns  INTEGER NOT NULL,
    PRIMARY KEY (batch_id, path)
);

-- One textual verdict per listed file. The verdict is bound to the attributes
-- the file had when it was listed.
CREATE TABLE IF NOT EXISTS inspection_results (
    batch_id  INTEGER NOT NULL REFERENCES inspection_batches(batch_id) ON DELETE CASCADE,
    path      TEXT NOT NULL,
    size      INTEGER NOT NULL,
    mtime_ns  INTEGER NOT NULL,
    result    TEXT NOT NULL,
    updated_at REAL NOT NULL,
    PRIMARY KEY (batch_id, path)
);

-- Published inspection reports. A report materializes its own copy of the
-- manifest and the results so it is immutable and reclaimable, and the
-- ``publish_key`` makes a retried publication resolve to the same report.
CREATE TABLE IF NOT EXISTS inspection_reports (
    report_id    INTEGER PRIMARY KEY AUTOINCREMENT,
    batch_id     INTEGER NOT NULL,
    directory    TEXT NOT NULL,
    publish_key  TEXT NOT NULL UNIQUE,
    file_count   INTEGER NOT NULL,
    published_at REAL NOT NULL
);

CREATE TABLE IF NOT EXISTS inspection_report_files (
    report_id INTEGER NOT NULL REFERENCES inspection_reports(report_id) ON DELETE CASCADE,
    path      TEXT NOT NULL,
    size      INTEGER NOT NULL,
    mtime_ns  INTEGER NOT NULL,
    result    TEXT NOT NULL,
    PRIMARY KEY (report_id, path)
);

-- Gapless global commit log used by logical replication. Exactly one row is
-- written in the same transaction as every replicated local commit (change
-- batch, snapshot, view lifecycle, acknowledgement or idempotent request).
-- Its ``position`` is the durable commit position handed to a standby.
CREATE TABLE IF NOT EXISTS replication_journal (
    position   INTEGER PRIMARY KEY,
    kind       TEXT NOT NULL,
    payload    TEXT NOT NULL,
    created_at REAL NOT NULL
);

-- Caller request ids with their committed verdict. The primary records the
-- result of every request-id write atomically with its change; a standby
-- applies the same rows, so a retried or queried request resolves identically
-- after a switch and can never take effect twice.
CREATE TABLE IF NOT EXISTS committed_requests (
    request_id  TEXT PRIMARY KEY,
    operation   TEXT NOT NULL,
    path        TEXT NOT NULL,
    seq         INTEGER NOT NULL,
    result_json TEXT NOT NULL,
    position    INTEGER NOT NULL,
    created_at  REAL NOT NULL
);

-- Batch withhold/return (batch hold) state. A withhold request moves a set of
-- regular files out of the watched root into a service-private hold area on
-- the same filesystem; a return request moves the whole batch back. The batch
-- transition of the indexed directory state (entries + changes) is published
-- in one transaction only after every filesystem move has been durably
-- recorded, so a fixed view can only observe the paths jointly before or
-- after the operation. ``hold_items`` is the write-ahead per-file progress
-- log used by crash recovery: a killed process leaves a resumable saga, never
-- a half-applied batch visible to views.
CREATE TABLE IF NOT EXISTS hold_batches (
    batch_id           INTEGER PRIMARY KEY AUTOINCREMENT,
    withhold_request_id TEXT NOT NULL UNIQUE,
    status             TEXT NOT NULL,
    hold_root          TEXT NOT NULL,
    paths_json         TEXT NOT NULL,
    fingerprint        TEXT NOT NULL,
    created_at         REAL NOT NULL,
    updated_at         REAL NOT NULL,
    completed_at       REAL
);

CREATE TABLE IF NOT EXISTS hold_items (
    batch_id   INTEGER NOT NULL REFERENCES hold_batches(batch_id) ON DELETE CASCADE,
    path       TEXT NOT NULL,
    status     TEXT NOT NULL,
    size       INTEGER NOT NULL,
    mtime_ns   INTEGER NOT NULL,
    dev        INTEGER,
    ino        INTEGER,
    hold_path  TEXT NOT NULL,
    updated_at REAL NOT NULL,
    PRIMARY KEY (batch_id, path)
);

CREATE TABLE IF NOT EXISTS hold_requests (
    request_id  TEXT PRIMARY KEY,
    operation   TEXT NOT NULL,
    batch_id    INTEGER NOT NULL,
    fingerprint TEXT NOT NULL,
    params_json TEXT NOT NULL,
    status      TEXT NOT NULL,
    result_json TEXT,
    created_at  REAL NOT NULL,
    updated_at  REAL NOT NULL
);
"""


class PersistenceError(RuntimeError):
    """Base class for persistence-layer errors."""


class ViewNotFound(PersistenceError, KeyError):
    """Raised when a view name does not resolve to a live view."""


class SnapshotNotFound(PersistenceError, KeyError):
    """Raised when a snapshot name/id does not resolve to a stored snapshot."""


class InvalidAcknowledgement(PersistenceError):
    """Raised when an acknowledgement sequence is not monotonic."""


class LogicalIdentityMismatch(PersistenceError):
    """Raised when two instances claim different logical-root identities.

    A logical directory tree keeps one identity (a stable UUID) even when its
    local mount path differs between containers. Two databases that replicate
    the same tree must agree on that identity.
    """


class ReplicationGap(PersistenceError):
    """Raised when a replication stream skips a commit position."""


class ReplicationDivergence(PersistenceError):
    """Raised when a replicated row disagrees with the same local identity."""


class NodeFenced(PersistenceError):
    """Raised when a node has been fenced out of accepting new commits.

    After a switch commit the old active instance persists a retired role and
    sets a write fence. Any late write (including an observer event that raced
    the fence) is rejected; callers must retry against the new active node.
    """


class HoldGate:
    """In-process marker for relative paths inside an active batch transition.

    The SQLite tables are the durable record of batch state; this gate only
    coordinates live in-process observers and reconciliation scans while a
    batch's filesystem moves are in flight. Watcher events for gated paths are
    suppressed and scans are re-anchored to the store's current state for those
    paths, so the one atomic batch publication remains the single linearization
    point for fixed views. The gate never participates in view creation: views
    read ``entries``/snapshots, which only change inside the publishing
    transaction.
    """

    __slots__ = ("_lock", "_managed")

    def __init__(self) -> None:
        self._lock = threading.RLock()
        # Relative path -> batch id owning the active transition.
        self._managed: dict[str, int] = {}

    def acquire(self, batch_id: int, paths: Iterable[str]) -> None:
        """Mark *paths* as managed by the transition of *batch_id*."""
        with self._lock:
            for path in paths:
                self._managed[path] = int(batch_id)

    def release(self, batch_id: int, paths: Iterable[str] | None = None) -> None:
        """Clear markers owned by *batch_id* (all its paths when *paths* is None)."""
        with self._lock:
            if paths is None:
                for path, owner in list(self._managed.items()):
                    if owner == int(batch_id):
                        del self._managed[path]
            else:
                for path in paths:
                    if self._managed.get(path) == int(batch_id):
                        del self._managed[path]

    def is_managed(self, path: str) -> bool:
        """Whether *path* currently belongs to an in-process batch transition."""
        with self._lock:
            return path in self._managed

    def managed_paths(self) -> dict[str, int]:
        """Return a copy of the path -> batch id marker map."""
        with self._lock:
            return dict(self._managed)


@dataclass(frozen=True, slots=True)
class ChangeRecord:
    """One change delivered to a view after folding.

    :param seq: The change-log sequence number.
    :param operation: :data:`OP_CREATED`, :data:`OP_MODIFIED` or
        :data:`OP_DELETED`.
    :param path: Relative path of the affected entry.
    :param entry: The resulting entry for ``created``/``modified``; ``None``
        for ``deleted``.
    :param source: Where the change originated (``watch`` or ``reconcile``).
    """

    seq: int
    operation: str
    path: str
    entry: DirEntry | None
    source: str

    def __repr__(self) -> str:
        return (
            f"ChangeRecord(seq={self.seq}, operation={self.operation!r}, path={self.path!r}, "
            f"entry={self.entry!r}, source={self.source!r})"
        )


@dataclass(frozen=True, slots=True)
class SnapshotInfo:
    """Metadata describing a stored snapshot."""

    snapshot_id: int
    name: str | None
    baseline_seq: int
    created_at: float


@dataclass(frozen=True, slots=True)
class ViewInfo:
    """Metadata describing a stored view."""

    view_id: int
    name: str
    snapshot_id: int
    ack_seq: int
    created_at: float


@dataclass(frozen=True, slots=True)
class RequestWriteResult:
    """Outcome of an idempotent caller-requested write.

    :param request_id: Caller-supplied request identifier.
    :param seq: Logical change sequence assigned to the request's change.
    :param operation: The committed operation.
    :param path: Relative path affected.
    :param record: The canonical change record (``None`` only for a deletion
        whose record is still reconstructed on read).
    :param duplicated: ``True`` when this call resolved an already committed
        request instead of applying it again.
    :param position: Replication commit position of the request transaction.
    """

    request_id: str
    seq: int
    operation: str
    path: str
    record: ChangeRecord | None
    duplicated: bool
    position: int


class ViewHandle:
    """A named, reopenable consumer view.

    Handles are cheap per-process objects; the durable view state lives in the
    ``views`` table. Reopening a database and calling
    :meth:`SnapshotStore.open_view` with the same name yields a new handle over
    the same acknowledgement position and snapshot.

    Instances are intended for single-threaded consumption; the store itself
    serializes all access.
    """

    def __init__(self, store: SnapshotStore, info: ViewInfo) -> None:
        self._store = store
        self._info = info
        # Per-process read position. The durable position is ``ack_seq``; after
        # a restart reading resumes at ack_seq + 1 (at-least-once redelivery).
        self._read_cursor: int | None = None
        # Incremental folder holding per-path episode state across reads.
        self._folder: ViewFolder | None = None
        # Folded records already produced but held back by a read limit. They
        # are offered again before any newer record is considered.
        self._deferred: list[ChangeRecord] = []

    def _defer_unread(self, records: list[ChangeRecord]) -> None:
        if records:
            self._deferred.extend(records)

    def _drain_deferred(self, limit: int | None) -> list[ChangeRecord]:
        if not self._deferred:
            return []
        if limit is None:
            page = self._deferred
            self._deferred = []
            return page
        page = self._deferred[:limit]
        self._deferred = self._deferred[limit:]
        return page

    @property
    def name(self) -> str:
        """The durable view name."""
        return self._info.name

    @property
    def view_id(self) -> int:
        """The primary key of the view."""
        return self._info.view_id

    @property
    def snapshot_id(self) -> int:
        """The snapshot this view is anchored to."""
        return self._info.snapshot_id

    @property
    def ack_seq(self) -> int:
        """The latest durable acknowledgement sequence."""
        return self._store.get_view(self.name).ack_seq

    def read_changes(self, limit: int | None = None) -> list[ChangeRecord]:
        """Return folded changes not yet read in this process.

        Repeated modifications of the same path are merged into one record.
        A deletion followed by a recreation is always returned as distinct
        records and can never collapse into "unchanged".

        :param limit: Optional maximum number of *folded* records to return.
        :returns: Folded changes in sequence order.
        """
        return self._store.read_view_changes(self, limit)

    def ack(self, seq: int) -> None:
        """Durably acknowledge every change up to and including *seq*.

        Acknowledged changes become eligible for reclamation once every other
        live view has also passed them.
        """
        self._store.ack_view(self.name, seq)
        if self._read_cursor is not None:
            self._read_cursor = max(self._read_cursor, seq)

    def release(self) -> None:
        """Permanently release the view. Its name can then be reused."""
        self._store.release_view(self.name)
        self._read_cursor = None
        self._folder = None
        self._deferred.clear()

    def snapshot_entries(self) -> dict[str, DirEntry]:
        """Return the immutable snapshot state backing this view."""
        return self._store.get_snapshot_entries(self.snapshot_id)

    def __repr__(self) -> str:
        return f"ViewHandle(name={self.name!r}, view_id={self.view_id}, snapshot_id={self.snapshot_id})"


class SnapshotStore:
    """Durable store for directory snapshots, changes and consumer views.

    :param db_path: Path to the SQLite database file.
    :param root: Absolute path of the monitored directory. Stored on first
        creation and verified on reopen.
    """

    def __init__(
        self,
        db_path: str,
        root: str,
        *,
        logical_root_id: str | None = None,
        node_id: str | None = None,
    ) -> None:
        self.db_path = db_path
        self.root = os.path.abspath(root)
        self._lock = threading.RLock()
        self._closed = False
        # In-memory write fence for switch-over. Once set, every ordinary write
        # transaction is rejected even if a caller still holds a reference.
        self._write_fenced = False
        # Coordination state for batch withhold/return sagas. The gate is read
        # by the live watcher/reconciler; the lock serializes batch transitions
        # in this process (the SQLite lock serializes their transactions).
        self.hold_gate = HoldGate()
        self.hold_lock = threading.RLock()
        self._batch_hold_controller: Any = None
        self._conn = self._connect(db_path)
        with self._write_tx() as conn:
            conn.executescript(_SCHEMA)
            existing = conn.execute("SELECT value FROM meta WHERE key='root'").fetchone()
            if existing is not None and existing[0] != self.root:
                raise PersistenceError(
                    f"root mismatch: database was created for {existing[0]!r}, got {self.root!r}"
                )
            self._upsert_meta(conn, "root", self.root)
            self._upsert_meta(conn, "schema_version", _SCHEMA_VERSION)

            # Logical root identity is independent of the local mount path.
            # The same id is configured on every container of one logical tree
            # and is carried by the replication stream.
            stored_lid = conn.execute(
                "SELECT value FROM meta WHERE key='logical_root_id'"
            ).fetchone()
            if stored_lid is None:
                lid = logical_root_id or uuid.uuid4().hex
                self._upsert_meta(conn, "logical_root_id", lid)
            else:
                lid = stored_lid[0]
                if logical_root_id is not None and logical_root_id != lid:
                    raise LogicalIdentityMismatch(
                        f"logical root identity mismatch: database has {lid!r}, "
                        f"requested {logical_root_id!r}"
                    )
            self._logical_root_id = lid

            stored_nid = conn.execute("SELECT value FROM meta WHERE key='node_id'").fetchone()
            if stored_nid is None:
                nid = node_id or uuid.uuid4().hex
                self._upsert_meta(conn, "node_id", nid)
            else:
                nid = stored_nid[0]
                if node_id is not None and node_id != nid:
                    raise LogicalIdentityMismatch(
                        f"node identity mismatch: database has {nid!r}, requested {node_id!r}"
                    )
            self._node_id = nid
        self._recover()

    @property
    def logical_root_id(self) -> str:
        """Stable identity of the logical directory tree this store belongs to."""
        return self._logical_root_id

    @property
    def node_id(self) -> str:
        """Stable identity of this SQLite instance (one container/process)."""
        return self._node_id

    # ------------------------------------------------------------------ open/close

    @staticmethod
    def _connect(db_path: str) -> sqlite3.Connection:
        conn = sqlite3.connect(db_path, check_same_thread=False, timeout=30.0)
        # WAL gives readers a stable view while a writer commits; FULL makes
        # every commit durable before it is reported (no torn batch can become
        # visible after a power loss / kill -9).
        conn.execute("PRAGMA journal_mode=WAL")
        conn.execute("PRAGMA synchronous=FULL")
        conn.execute("PRAGMA foreign_keys=ON")
        conn.execute("PRAGMA busy_timeout=30000")
        return conn

    @contextmanager
    def _write_tx(self, *, allow_fence: bool = False) -> Iterator[sqlite3.Connection]:
        """Serialize writers and commit one atomic batch.

        Ordinary write transactions are rejected while the node is write-fenced
        during a switch. The switch-commit transaction itself uses
        ``allow_fence=True`` so the fence record and the final journal position
        commit atomically.
        """
        conn = self._conn
        with self._lock:
            if self._closed:
                raise PersistenceError("store is closed")
            if self._write_fenced and not allow_fence:
                raise NodeFenced("this instance has been fenced after a switch; retry on the active instance")
            try:
                conn.execute("BEGIN IMMEDIATE")
                yield conn
            except BaseException:
                conn.rollback()
                raise
            else:
                conn.commit()

    @contextmanager
    def _read_tx(self) -> Iterator[sqlite3.Connection]:
        with self._lock:
            if self._closed:
                raise PersistenceError("store is closed")
            yield self._conn

    # ------------------------------------------------------------------ meta / cluster

    def get_meta(self, key: str, default: str | None = None) -> str | None:
        """Read one durable ``meta`` value."""
        with self._read_tx() as conn:
            row = conn.execute("SELECT value FROM meta WHERE key=?", (key,)).fetchone()
        return row[0] if row is not None else default

    def set_meta(self, key: str, value: str) -> None:
        """Upsert one durable ``meta`` value in its own transaction."""
        with self._write_tx() as conn:
            self._upsert_meta(conn, key, value)

    def mark_write_fence(self) -> None:
        """Block all subsequent ordinary writes on this store.

        Called by the switch controller before the final switch commit. The
        store lock is held while flipping the flag, so any transaction already
        in progress is allowed to finish first; every later write sees the
        fence.
        """
        with self._lock:
            self._write_fenced = True

    def is_write_fenced(self) -> bool:
        """Whether ordinary writes are currently rejected."""
        return self._write_fenced

    def init_cluster_role(self, role: str, epoch: int = 0) -> str:
        """Seed the cluster role on a fresh database and return the durable role.

        The persisted role is authoritative across restarts (a promoted node
        must come back as active and a retired primary must stay fenced); the
        configured ``role`` only seeds a database that has never had one.
        """
        with self._write_tx() as conn:
            current = conn.execute("SELECT value FROM meta WHERE key='cluster_role'").fetchone()
            if current is None:
                self._upsert_meta(conn, "cluster_role", role)
                self._upsert_meta(conn, "cluster_epoch", str(epoch))
                return role
            return str(current[0])

    def cluster_state(self) -> dict[str, Any]:
        """Return durable cluster/fence metadata."""
        with self._read_tx() as conn:
            rows = dict(conn.execute("SELECT key, value FROM meta").fetchall())
        return {
            "role": rows.get("cluster_role", ROLE_ACTIVE),
            "epoch": int(rows.get("cluster_epoch", "0") or "0"),
            "switch_id": rows.get("active_switch_id"),
            "last_switch_id": rows.get("last_switch_id"),
            "last_switch_position": int(rows.get("last_switch_position", "0") or "0"),
            "fenced": self._write_fenced or rows.get("cluster_role") == ROLE_RETIRED,
        }

    def commit_switch(self, switch_id: str, epoch: int) -> int:
        """Atomically fence this node and append the final switch event.

        The ``switch_commit`` journal event is the last replicated commit at
        cut-over. Its position is the exact boundary: a standby that has
        applied through this position holds every committed change of the old
        active instance. Returns the journal position.
        """
        with self._write_tx(allow_fence=True) as conn:
            position = self._append_journal_locked(
                conn,
                "switch_commit",
                {"switch_id": switch_id, "epoch": epoch, "node_id": self._node_id},
            )
            self._upsert_meta(conn, "cluster_role", ROLE_RETIRED)
            self._upsert_meta(conn, "cluster_epoch", str(epoch))
            self._upsert_meta(conn, "last_switch_id", switch_id)
            self._upsert_meta(conn, "last_switch_position", str(position))
        self._write_fenced = True
        return position

    def promote_node(self, switch_id: str, epoch: int) -> int:
        """Mark this replica as the new active instance after verified catch-up.

        The caller (switch controller) must first verify that the replicated
        position reaches the old node's switch-commit position.

        :returns: The current journal end position of the promoted store.
        """
        with self._write_tx() as conn:
            self._upsert_meta(conn, "cluster_role", ROLE_ACTIVE)
            self._upsert_meta(conn, "cluster_epoch", str(epoch))
            self._upsert_meta(conn, "active_switch_id", switch_id)
        self._write_fenced = False
        return self.journal_end()

    def close(self) -> None:
        """Flush and close the database connection."""
        with self._lock:
            if self._closed:
                return
            self._conn.close()
            self._closed = True

    @classmethod
    def reopen(cls, db_path: str, root: str) -> SnapshotStore:
        """Open a previously created database.

        :raises PersistenceError: if *root* does not match the stored root.
        """
        return cls(db_path, root)

    def __enter__(self) -> SnapshotStore:
        return self

    def __exit__(self, *_exc: object) -> None:
        self.close()

    @property
    def closed(self) -> bool:
        """Whether :meth:`close` has been called."""
        return self._closed

    # ------------------------------------------------------------------ meta / recovery

    @staticmethod
    def _upsert_meta(conn: sqlite3.Connection, key: str, value: str) -> None:
        conn.execute(
            "INSERT INTO meta(key, value) VALUES (?, ?) "
            "ON CONFLICT(key) DO UPDATE SET value=excluded.value",
            (key, value),
        )

    @staticmethod
    def _advance_seq_hwm(conn: sqlite3.Connection, seq: int) -> None:
        """Move the monotonic sequence allocator high-water forward."""
        row = conn.execute("SELECT value FROM meta WHERE key='change_seq_hwm'").fetchone()
        current = int(row[0]) if row is not None else 0
        if int(seq) > current:
            SnapshotStore._upsert_meta(conn, "change_seq_hwm", str(int(seq)))

    @staticmethod
    def _adopt_batch_generations(conn: sqlite3.Connection, rows: list[dict[str, Any]]) -> None:
        """Move the path-generation watermark past replicated change rows.

        The per-path history of a replicated row is written by
        :meth:`_apply_change_row_locked` with the primary-assigned sequence, so
        only the durable ``state_generation`` watermark needs to follow.
        """
        table_max = int(
            conn.execute("SELECT COALESCE(MAX(generation), 0) FROM path_versions").fetchone()[0]
        )
        meta_row = conn.execute("SELECT value FROM meta WHERE key='state_generation'").fetchone()
        meta_hwm = int(meta_row[0]) if meta_row is not None else 0
        latest = max(table_max, meta_hwm)
        for row in rows:
            latest = max(latest, int(row.get("seq") or 0))
        SnapshotStore._upsert_meta(conn, "state_generation", str(latest))

    @staticmethod
    def _append_journal_locked(
        conn: sqlite3.Connection,
        kind: str,
        payload: Mapping[str, Any],
        *,
        now: float | None = None,
        position: int | None = None,
    ) -> int:
        """Append one gapless replication journal row inside an open tx.

        The journal row commits atomically with the business data that produced
        it, so a crash can never leave a committed change without its
        replication event or an event without its change.
        """
        timestamp = time.time() if now is None else now
        if position is None:
            position = int(
                conn.execute("SELECT COALESCE(MAX(position), 0) FROM replication_journal").fetchone()[0]
            ) + 1
        conn.execute(
            "INSERT INTO replication_journal(position, kind, payload, created_at) VALUES (?, ?, ?, ?)",
            (position, kind, json.dumps(payload, separators=(",", ":"), sort_keys=True), timestamp),
        )
        return position

    def journal_end(self) -> int:
        """Highest committed replication position (``0`` for a fresh log)."""
        with self._read_tx() as conn:
            row = conn.execute("SELECT COALESCE(MAX(position), 0) FROM replication_journal").fetchone()
        return int(row[0])

    def journal_events_after(
        self, after: int, limit: int = 500
    ) -> list[dict[str, Any]]:
        """Return journal events with ``position > after`` in order.

        Payloads are decoded JSON objects. Used by the primary replication
        endpoint.
        """
        with self._read_tx() as conn:
            rows = conn.execute(
                "SELECT position, kind, payload, created_at FROM replication_journal "
                "WHERE position > ? ORDER BY position LIMIT ?",
                (after, limit),
            ).fetchall()
        events: list[dict[str, Any]] = []
        for position, kind, payload, created_at in rows:
            events.append(
                {
                    "position": int(position),
                    "kind": kind,
                    "payload": json.loads(payload),
                    "created_at": float(created_at),
                }
            )
        return events

    def applied_position(self) -> int:
        """Replication position already applied by this (replica) store."""
        value = self.get_meta("repl_applied_position")
        return int(value or "0")

    def is_bootstrapped(self) -> bool:
        """Whether this replica has received its initial full dump."""
        return self.get_meta("repl_bootstrapped") == "1"

    @classmethod
    def _path_version_values(cls, row: Mapping[str, Any]) -> tuple[int, str, int, str, int | None, str | None]:
        """Return the marker columns for one change row."""
        op = str(row["operation"])
        etype = str(row.get("entry_type") or TYPE_FILE)
        seq = int(row["seq"])
        return (
            seq,
            op,
            seq,
            etype,
            seq if op == OP_DELETED else None,
            etype if op == OP_DELETED else None,
        )

    @staticmethod
    def _backfill_path_versions(conn: sqlite3.Connection) -> None:
        """Rebuild the per-path history markers from the retained change log.

        The markers are the durable evidence an inspection batch uses to decide
        whether a result is still valid. Older databases (and a torn derived
        marker table) are healed from the retained, gapless log; reclamation
        may have removed older rows, but the newest change of every path that
        was ever committed after the reclamation floor is still present.
        """
        generation_row = conn.execute(
            "SELECT value FROM meta WHERE key='state_generation'"
        ).fetchone()
        generation = int(generation_row[0]) if generation_row is not None else 0
        conn.execute("DELETE FROM path_versions")
        rows = conn.execute(
            "SELECT seq, operation, path, entry_type FROM changes ORDER BY seq"
        ).fetchall()
        for seq, operation, path, entry_type in rows:
            values = SnapshotStore._path_version_values(
                {"seq": seq, "operation": operation, "entry_type": entry_type}
            )
            conn.execute(
                "INSERT INTO path_versions(path, generation, last_op, last_seq, entry_type, "
                "delete_seq, delete_type) VALUES (?, ?, ?, ?, ?, ?, ?) "
                "ON CONFLICT(path) DO UPDATE SET "
                "generation=excluded.generation, last_op=excluded.last_op, "
                "last_seq=excluded.last_seq, entry_type=excluded.entry_type, "
                "delete_seq=COALESCE(excluded.delete_seq, path_versions.delete_seq), "
                "delete_type=COALESCE(excluded.delete_type, path_versions.delete_type)",
                (path, *values),
            )
        if rows:
            generation = max(generation, int(rows[-1][0]))
        hwm_row = conn.execute("SELECT value FROM meta WHERE key='change_seq_hwm'").fetchone()
        if hwm_row is not None:
            generation = max(generation, int(hwm_row[0] or 0))
        SnapshotStore._upsert_meta(conn, "state_generation", str(generation))

    def path_versions(self) -> dict[str, dict[str, Any]]:
        """Return every path's durable change evidence.

        Each value has ``generation``, ``last_op``, ``last_seq``,
        ``entry_type``, ``delete_seq`` and ``delete_type``. The evidence
        survives change-log reclamation and is what inspection batches use to
        decide whether a recorded result still applies.
        """
        with self._read_tx() as conn:
            rows = conn.execute(
                "SELECT path, generation, last_op, last_seq, entry_type, delete_seq, delete_type "
                "FROM path_versions"
            ).fetchall()
        return {
            row[0]: {
                "generation": int(row[1]),
                "last_op": str(row[2]),
                "last_seq": int(row[3]),
                "entry_type": str(row[4]),
                "delete_seq": None if row[5] is None else int(row[5]),
                "delete_type": row[6],
            }
            for row in rows
        }


    def state_generation(self) -> int:
        """Highest path-generation committed so far (``0`` for a fresh store)."""
        value = self.get_meta("state_generation")
        return int(value or "0")

    def _recover(self) -> None:
        """Validate on-disk state and self-heal derived tables.

        SQLite already guarantees transaction atomicity; the extra work here
        defends against a partially written status page or external corruption:

        * ``PRAGMA integrity_check`` must report ``ok``;
        * retained sequence numbers must be a contiguous suffix: garbage
          collection may have reclaimed a prefix up to
          ``changes_reclaimed_through``, but no hole may remain inside the
          retained log;
        * ``entries`` is maintained transactionally with every change and is
          authoritative. It is rebuilt from the retained log only when its
          watermark lags the log (the torn-derived-table case); reclamation
          that makes the log shorter than ``entries_seq`` is normal and must
          not wipe the current state.
        """
        with self._write_tx() as conn:
            check = conn.execute("PRAGMA integrity_check").fetchone()
            if not check or check[0] != "ok":
                raise PersistenceError(f"database integrity check failed: {check!r}")

            rows = conn.execute("SELECT seq FROM changes ORDER BY seq").fetchall()
            seqs = [row[0] for row in rows]
            reclaimed_row = conn.execute(
                "SELECT value FROM meta WHERE key='changes_reclaimed_through'"
            ).fetchone()
            reclaimed_through = int(reclaimed_row[0]) if reclaimed_row else 0
            if seqs:
                expected_start = reclaimed_through + 1
                expected = list(range(expected_start, expected_start + len(seqs)))
                if seqs != expected:
                    raise PersistenceError(
                        "change log is not a contiguous suffix after reclamation "
                        f"floor {reclaimed_through}: expected {expected[:3]}..., got {seqs[:3]}..."
                    )

            watermark_row = conn.execute("SELECT value FROM meta WHERE key='entries_seq'").fetchone()
            entries_watermark = int(watermark_row[0]) if watermark_row else 0
            log_watermark = seqs[-1] if seqs else 0
            if entries_watermark < log_watermark:
                self._rebuild_entries(conn)
                self._upsert_meta(conn, "entries_seq", str(log_watermark))

            if self._needs_version_backfill(conn):
                self._backfill_path_versions(conn)

    @staticmethod
    def _needs_version_backfill(conn: sqlite3.Connection) -> bool:
        """Whether the per-path change markers must be rebuilt from the log."""
        if conn.execute("SELECT 1 FROM path_versions LIMIT 1").fetchone() is None:
            # An empty marker table is normal only when no change was ever made.
            return bool(conn.execute("SELECT 1 FROM changes LIMIT 1").fetchone())
        row = conn.execute(
            "SELECT value FROM meta WHERE key='state_generation'"
        ).fetchone()
        marker_max = int(
            conn.execute("SELECT COALESCE(MAX(generation), 0) FROM path_versions").fetchone()[0]
        )
        if row is None:
            return True
        return int(row[0] or 0) < marker_max

    @staticmethod
    def _rebuild_entries(conn: sqlite3.Connection) -> None:
        """Recompute ``entries`` by replaying the whole append-only log."""
        conn.execute("DELETE FROM entries")
        rows = conn.execute(
            "SELECT operation, path, entry_type, size, mtime_ns FROM changes ORDER BY seq"
        ).fetchall()
        for operation, path, entry_type, size, mtime_ns in rows:
            if operation == OP_DELETED:
                conn.execute("DELETE FROM entries WHERE path=?", (path,))
            else:
                conn.execute(
                    "INSERT INTO entries(path, entry_type, size, mtime_ns) VALUES (?, ?, ?, ?) "
                    "ON CONFLICT(path) DO UPDATE SET "
                    "entry_type=excluded.entry_type, size=excluded.size, mtime_ns=excluded.mtime_ns",
                    (path, entry_type, size, mtime_ns),
                )

    # ------------------------------------------------------------------ current state

    def current_entries(self) -> dict[str, DirEntry]:
        """Return a copy of the latest known directory state."""
        with self._read_tx() as conn:
            rows = conn.execute("SELECT path, entry_type, size, mtime_ns FROM entries").fetchall()
        return {row[0]: DirEntry.from_tuple(row) for row in rows}

    def high_watermark(self) -> int:
        """Highest committed change sequence (``0`` when the log is empty)."""
        with self._read_tx() as conn:
            row = conn.execute("SELECT COALESCE(MAX(seq), 0) FROM changes").fetchone()
        return int(row[0])

    def journal_mode(self) -> str:
        """Return the active SQLite journal mode (``wal`` expected)."""
        with self._read_tx() as conn:
            return str(conn.execute("PRAGMA journal_mode").fetchone()[0]).lower()

    # ------------------------------------------------------------------ snapshots

    def create_snapshot(
        self,
        name: str | None = None,
        *,
        state: Mapping[str, DirEntry] | None = None,
    ) -> SnapshotInfo:
        """Materialize a fixed directory-state view.

        :param name: Optional unique name. Snapshots backing views are named
            internally; an explicitly named snapshot can be inspected directly.
        :param state: Explicit state to freeze. Defaults to the current state.
        :returns: Metadata of the created snapshot.
        :raises PersistenceError: if *name* already exists.
        """
        created_at = time.time()
        with self._write_tx() as conn:
            baseline = conn.execute("SELECT COALESCE(MAX(seq), 0) FROM changes").fetchone()[0]
            try:
                cur = conn.execute(
                    "INSERT INTO snapshots(name, baseline_seq, created_at) VALUES (?, ?, ?)",
                    (name, baseline, created_at),
                )
            except sqlite3.IntegrityError as exc:
                raise PersistenceError(f"snapshot name {name!r} already exists") from exc
            assert cur.lastrowid is not None
            snapshot_id = int(cur.lastrowid)
            if state is None:
                conn.execute(
                    "INSERT INTO snapshot_entries(snapshot_id, path, entry_type, size, mtime_ns) "
                    "SELECT ?, path, entry_type, size, mtime_ns FROM entries",
                    (snapshot_id,),
                )
            else:
                conn.executemany(
                    "INSERT INTO snapshot_entries(snapshot_id, path, entry_type, size, mtime_ns) "
                    "VALUES (?, ?, ?, ?, ?)",
                    [(snapshot_id, e.path, e.entry_type, e.size, e.mtime_ns) for e in state.values()],
                )
            row = conn.execute(
                "SELECT snapshot_id, name, baseline_seq, created_at FROM snapshots WHERE snapshot_id=?",
                (snapshot_id,),
            ).fetchone()
            entry_rows = conn.execute(
                "SELECT path, entry_type, size, mtime_ns FROM snapshot_entries WHERE snapshot_id=? "
                "ORDER BY path",
                (snapshot_id,),
            ).fetchall()
            self._append_journal_locked(
                conn,
                "snapshot",
                {
                    "snapshot": {
                        "snapshot_id": int(row[0]),
                        "name": row[1],
                        "baseline_seq": int(row[2]),
                        "created_at": float(row[3]),
                    },
                    "entries": [
                        {
                            "path": er[0],
                            "entry_type": er[1],
                            "size": int(er[2]),
                            "mtime_ns": int(er[3]),
                        }
                        for er in entry_rows
                    ],
                },
            )
        return SnapshotInfo(*row)

    def list_snapshots(self) -> list[SnapshotInfo]:
        """Return all retained snapshots, oldest first."""
        with self._read_tx() as conn:
            rows = conn.execute(
                "SELECT snapshot_id, name, baseline_seq, created_at FROM snapshots ORDER BY snapshot_id"
            ).fetchall()
        return [SnapshotInfo(*row) for row in rows]

    def get_snapshot(self, name_or_id: str | int) -> SnapshotInfo:
        """Resolve a snapshot by name or id."""
        with self._read_tx() as conn:
            if isinstance(name_or_id, int):
                row = conn.execute(
                    "SELECT snapshot_id, name, baseline_seq, created_at FROM snapshots WHERE snapshot_id=?",
                    (name_or_id,),
                ).fetchone()
            else:
                row = conn.execute(
                    "SELECT snapshot_id, name, baseline_seq, created_at FROM snapshots WHERE name=?",
                    (name_or_id,),
                ).fetchone()
        if row is None:
            raise SnapshotNotFound(name_or_id)
        return SnapshotInfo(*row)

    def get_snapshot_entries(self, snapshot_id: int) -> dict[str, DirEntry]:
        """Return the frozen entries of a snapshot as a path mapping."""
        with self._read_tx() as conn:
            rows = conn.execute(
                "SELECT path, entry_type, size, mtime_ns FROM snapshot_entries WHERE snapshot_id=?",
                (snapshot_id,),
            ).fetchall()
        return {row[0]: DirEntry.from_tuple(row) for row in rows}

    # ------------------------------------------------------------------ views

    def create_view(self, name: str) -> ViewHandle:
        """Create and open a new named view anchored at the current state.

        The current state is materialized as a dedicated snapshot inside the
        same transaction, so the view's fixed starting state can never change.
        """
        now = time.time()
        with self._write_tx() as conn:
            if conn.execute("SELECT 1 FROM views WHERE name=?", (name,)).fetchone() is not None:
                raise PersistenceError(f"view name {name!r} already exists")
            baseline = conn.execute("SELECT COALESCE(MAX(seq), 0) FROM changes").fetchone()[0]
            # Snapshot names are unique; include the view name and a timestamp so
            # the name can be reused after the previous view is released and its
            # snapshot garbage collected.
            cur = conn.execute(
                "INSERT INTO snapshots(name, baseline_seq, created_at) VALUES (?, ?, ?)",
                (f"{_VIEW_SNAPSHOT_PREFIX}{name}:{now:.6f}", baseline, now),
            )
            assert cur.lastrowid is not None
            snapshot_id = int(cur.lastrowid)
            conn.execute(
                "INSERT INTO snapshot_entries(snapshot_id, path, entry_type, size, mtime_ns) "
                "SELECT ?, path, entry_type, size, mtime_ns FROM entries",
                (snapshot_id,),
            )
            conn.execute(
                "INSERT INTO views(name, snapshot_id, ack_seq, created_at) VALUES (?, ?, 0, ?)",
                (name, snapshot_id, now),
            )
            view_row = conn.execute(
                "SELECT view_id, name, snapshot_id, ack_seq, created_at FROM views WHERE name=?",
                (name,),
            ).fetchone()
            snap_row = conn.execute(
                "SELECT snapshot_id, name, baseline_seq, created_at FROM snapshots WHERE snapshot_id=?",
                (snapshot_id,),
            ).fetchone()
            snap_entries = conn.execute(
                "SELECT path, entry_type, size, mtime_ns FROM snapshot_entries WHERE snapshot_id=? "
                "ORDER BY path",
                (snapshot_id,),
            ).fetchall()
            self._append_journal_locked(
                conn,
                "view_create",
                {
                    "view": {
                        "view_id": int(view_row[0]),
                        "name": view_row[1],
                        "snapshot_id": int(view_row[2]),
                        "ack_seq": int(view_row[3]),
                        "created_at": float(view_row[4]),
                    },
                    "snapshot": {
                        "snapshot_id": int(snap_row[0]),
                        "name": snap_row[1],
                        "baseline_seq": int(snap_row[2]),
                        "created_at": float(snap_row[3]),
                    },
                    "entries": [
                        {
                            "path": er[0],
                            "entry_type": er[1],
                            "size": int(er[2]),
                            "mtime_ns": int(er[3]),
                        }
                        for er in snap_entries
                    ],
                },
            )
        return ViewHandle(self, ViewInfo(*view_row))

    def open_view(self, name: str) -> ViewHandle:
        """Reopen an existing view by its durable name.

        Works after :meth:`close` and process restart as long as the view has
        not been :meth:`~ViewHandle.release`-d. Reading resumes just past the
        last durable acknowledgement.
        """
        return ViewHandle(self, self.get_view(name))

    def get_view(self, name: str) -> ViewInfo:
        """Return durable metadata for the view called *name*."""
        with self._read_tx() as conn:
            row = conn.execute(
                "SELECT view_id, name, snapshot_id, ack_seq, created_at FROM views WHERE name=?",
                (name,),
            ).fetchone()
        if row is None:
            raise ViewNotFound(name)
        return ViewInfo(*row)

    def list_views(self) -> list[ViewInfo]:
        """Return all live views."""
        with self._read_tx() as conn:
            rows = conn.execute(
                "SELECT view_id, name, snapshot_id, ack_seq, created_at FROM views ORDER BY view_id"
            ).fetchall()
        return [ViewInfo(*row) for row in rows]

    def release_view(self, name: str) -> None:
        """Delete a view. Its backing snapshot becomes eligible for cleanup."""
        with self._write_tx() as conn:
            cur = conn.execute("DELETE FROM views WHERE name=?", (name,))
            if cur.rowcount == 0:
                raise ViewNotFound(name)
            self._append_journal_locked(conn, "view_release", {"name": name})

    # ------------------------------------------------------------------ change log

    def record_change(
        self,
        operation: str,
        path: str,
        entry: DirEntry | None = None,
        *,
        source: str = SOURCE_WATCH,
        entry_type: str | None = None,
    ) -> int:
        """Append one change and update the current state atomically.

        :param operation: :data:`OP_CREATED`, :data:`OP_MODIFIED` or
            :data:`OP_DELETED`.
        :param path: Relative path.
        :param entry: Resulting entry for create/modify. For deletion it may be
            omitted; the type is then taken from the current state.
        :param source: Origin marker (``watch`` / ``reconcile``).
        :returns: The assigned sequence number.
        """
        return self.append_changes([(operation, path, entry, source, entry_type)])

    def append_changes(
        self,
        batch: Iterable[tuple[str, str, DirEntry | None, str, str | None]],
    ) -> int:
        """Append a batch of changes as a single atomic transaction.

        Each item is ``(operation, path, entry, source, delete_entry_type)``.
        Either the whole batch is visible after commit or none of it is. The
        batch is also recorded as one replication journal event, so a standby
        can apply the exact same gapless logical sequence.
        """
        items = list(batch)
        if not items:
            return self.high_watermark()
        now = time.time()
        with self._write_tx() as conn:
            rows = self._append_batch_locked(conn, items, now)
            self._upsert_meta(conn, "entries_seq", str(rows[-1]["seq"]))
            self._append_journal_locked(conn, "changes", {"rows": rows}, now=now)
            watermark = rows[-1]["seq"]
        return watermark

    def _append_batch_locked(
        self,
        conn: sqlite3.Connection,
        items: list[tuple[str, str, DirEntry | None, str, str | None]],
        now: float,
    ) -> list[dict[str, Any]]:
        """Assign consecutive sequences and write change + state rows.

        Must run inside an open write transaction. Returns the canonical
        serialized change rows (which double as replication payload).
        """
        # Sequence numbers are the global logical sequence identity and must
        # never restart at 1 after garbage collection reclaimed the prefix.
        # The durable ``change_seq_hwm`` therefore outlives reclamation.
        table_max = int(conn.execute("SELECT COALESCE(MAX(seq), 0) FROM changes").fetchone()[0])
        hwm_row = conn.execute("SELECT value FROM meta WHERE key='change_seq_hwm'").fetchone()
        meta_hwm = int(hwm_row[0]) if hwm_row is not None else 0
        next_seq = max(table_max, meta_hwm)
        rows: list[dict[str, Any]] = []
        for operation, path, entry, source, delete_type in items:
            next_seq += 1
            if operation == OP_DELETED:
                etype = delete_type
                if etype is None:
                    row = conn.execute("SELECT entry_type FROM entries WHERE path=?", (path,)).fetchone()
                    etype = row[0] if row else TYPE_FILE
                conn.execute("DELETE FROM entries WHERE path=?", (path,))
                conn.execute(
                    "INSERT INTO changes(seq, operation, path, entry_type, size, mtime_ns, source, created_at) "
                    "VALUES (?, ?, ?, ?, NULL, NULL, ?, ?)",
                    (next_seq, operation, path, etype, source, now),
                )
                rows.append(
                    {
                        "seq": next_seq,
                        "operation": operation,
                        "path": path,
                        "entry_type": etype,
                        "size": None,
                        "mtime_ns": None,
                        "source": source,
                        "created_at": now,
                    }
                )
            else:
                if entry is None:
                    raise PersistenceError(f"{operation} change for {path!r} requires an entry")
                conn.execute(
                    "INSERT INTO entries(path, entry_type, size, mtime_ns) VALUES (?, ?, ?, ?) "
                    "ON CONFLICT(path) DO UPDATE SET "
                    "entry_type=excluded.entry_type, size=excluded.size, mtime_ns=excluded.mtime_ns",
                    (path, entry.entry_type, entry.size, entry.mtime_ns),
                )
                conn.execute(
                    "INSERT INTO changes(seq, operation, path, entry_type, size, mtime_ns, source, created_at) "
                    "VALUES (?, ?, ?, ?, ?, ?, ?, ?)",
                    (
                        next_seq,
                        operation,
                        path,
                        entry.entry_type,
                        entry.size,
                        entry.mtime_ns,
                        source,
                        now,
                    ),
                )
                rows.append(
                    {
                        "seq": next_seq,
                        "operation": operation,
                        "path": path,
                        "entry_type": entry.entry_type,
                        "size": int(entry.size),
                        "mtime_ns": int(entry.mtime_ns),
                        "source": source,
                        "created_at": now,
                    }
                )
        # Durable per-path evidence, written in the same transaction as the
        # change rows. ``generation`` is the assignment sequence of the newest
        # change of that path, so it is globally comparable and survives the
        # reclamation of the change log itself. ``delete_seq`` remembers the
        # last committed deletion of the path so that a later recreation is
        # recognizable as a replacement even after the log row was reclaimed.
        for row in rows:
            conn.execute(
                "INSERT INTO path_versions(path, generation, last_op, last_seq, entry_type, "
                "delete_seq, delete_type) VALUES (?, ?, ?, ?, ?, ?, ?) "
                "ON CONFLICT(path) DO UPDATE SET "
                "generation=excluded.generation, last_op=excluded.last_op, "
                "last_seq=excluded.last_seq, entry_type=excluded.entry_type, "
                "delete_seq=COALESCE(excluded.delete_seq, path_versions.delete_seq), "
                "delete_type=COALESCE(excluded.delete_type, path_versions.delete_type)",
                (row["path"], *SnapshotStore._path_version_values(row)),
            )
        if rows:
            self._upsert_meta(conn, "state_generation", str(int(rows[-1]["seq"])))
        self._upsert_meta(conn, "change_seq_hwm", str(next_seq))
        return rows

    @staticmethod
    def _apply_change_row_locked(conn: sqlite3.Connection, row: Mapping[str, Any]) -> None:
        """Insert one replicated change with its original logical sequence.

        Re-applying an already applied row is a no-op when the content matches;
        a conflicting row means the two instances diverged and must fail loud.
        """
        seq = int(row["seq"])
        existing = conn.execute(
            "SELECT operation, path, entry_type, size, mtime_ns, source, created_at "
            "FROM changes WHERE seq=?",
            (seq,),
        ).fetchone()
        values = (
            row["operation"],
            row["path"],
            row.get("entry_type"),
            row.get("size"),
            row.get("mtime_ns"),
            row.get("source", SOURCE_WATCH),
            float(row.get("created_at") or time.time()),
        )
        if existing is not None:
            if tuple(existing) != values:
                raise ReplicationDivergence(
                    f"change seq {seq} already exists with different content: "
                    f"local={tuple(existing)!r} replicated={values!r}"
                )
            return
        conn.execute(
            "INSERT INTO changes(seq, operation, path, entry_type, size, mtime_ns, source, created_at) "
            "VALUES (?, ?, ?, ?, ?, ?, ?, ?)",
            (seq, *values),
        )
        if row["operation"] == OP_DELETED:
            conn.execute("DELETE FROM entries WHERE path=?", (row["path"],))
        else:
            conn.execute(
                "INSERT INTO entries(path, entry_type, size, mtime_ns) VALUES (?, ?, ?, ?) "
                "ON CONFLICT(path) DO UPDATE SET "
                "entry_type=excluded.entry_type, size=excluded.size, mtime_ns=excluded.mtime_ns",
                (row["path"], row["entry_type"], int(row["size"]), int(row["mtime_ns"])),
            )
        conn.execute(
            "INSERT INTO path_versions(path, generation, last_op, last_seq, entry_type, "
            "delete_seq, delete_type) VALUES (?, ?, ?, ?, ?, ?, ?) ON CONFLICT(path) DO UPDATE SET "
            "generation=excluded.generation, last_op=excluded.last_op, "
            "last_seq=excluded.last_seq, entry_type=excluded.entry_type, "
            "delete_seq=COALESCE(excluded.delete_seq, path_versions.delete_seq), "
            "delete_type=COALESCE(excluded.delete_type, path_versions.delete_type)",
            (row["path"], *SnapshotStore._path_version_values(row)),
        )

    def reconcile(
        self,
        scanned: Mapping[str, DirEntry],
        *,
        source: str = SOURCE_RECONCILE,
    ) -> list[ChangeRecord]:
        """Diff *scanned* against the current state and append the difference.

        The whole diff is one atomic batch. Type changes are represented as a
        deletion followed by a creation, so "recreated after deletion" can
        never be confused with "unchanged".

        :param scanned: State observed by a directory scan.
        :returns: The appended changes, in sequence order.
        """
        old = self.current_entries()
        diff = diff_states(old, scanned)
        batch: list[tuple[str, str, DirEntry | None, str, str | None]] = []
        for path in sorted(diff.deleted - diff.created):
            batch.append((OP_DELETED, path, None, source, old[path].entry_type))
        for path in sorted(diff.created):
            if path in diff.deleted:
                # Type change: deletion of the old entry, then recreation.
                batch.append((OP_DELETED, path, None, source, old[path].entry_type))
            batch.append((OP_CREATED, path, scanned[path], source, None))
        for path in sorted(diff.modified):
            batch.append((OP_MODIFIED, path, scanned[path], source, None))
        if not batch:
            return []
        start_seq = self.high_watermark() + 1
        self.append_changes(batch)
        with self._read_tx() as conn:
            rows = conn.execute(
                "SELECT seq, operation, path, entry_type, size, mtime_ns, source "
                "FROM changes WHERE seq >= ? ORDER BY seq",
                (start_seq,),
            ).fetchall()
        return [_row_to_record(row) for row in rows]

    # ------------------------------------------------------------------ reading / ack

    def read_view_changes(self, handle: ViewHandle, limit: int | None = None) -> list[ChangeRecord]:
        """Read folded changes for *handle*, advancing its process cursor.

        Only changes strictly after the view's snapshot baseline are eligible;
        the snapshot itself is the fixed starting state and must not be
        replayed as changes.

        The handle's :class:`ViewFolder` keeps per-path episode state across
        reads, so a change read on one call still folds correctly against later
        changes (deletion after a delivered modification, type changes split
        across reads, and so on) without redelivering already seen records.
        """
        with self._write_tx() as conn:
            view = conn.execute(
                "SELECT v.snapshot_id, v.ack_seq, s.baseline_seq "
                "FROM views v JOIN snapshots s ON s.snapshot_id = v.snapshot_id "
                "WHERE v.view_id=?",
                (handle.view_id,),
            ).fetchone()
            if view is None:
                raise ViewNotFound(handle.name)
            snapshot_id, ack_seq, baseline_seq = view
            if handle._read_cursor is None:
                # Fresh handle (including after a restart): resume just past
                # the durable acknowledgement, but never before the baseline.
                handle._read_cursor = max(ack_seq, baseline_seq)
            fetch_after = max(baseline_seq, handle._read_cursor)
            rows = conn.execute(
                "SELECT seq, operation, path, entry_type, size, mtime_ns, source "
                "FROM changes WHERE seq > ? ORDER BY seq",
                (fetch_after,),
            ).fetchall()
            baseline_rows = conn.execute(
                "SELECT path, entry_type, size, mtime_ns FROM snapshot_entries WHERE snapshot_id=?",
                (snapshot_id,),
            ).fetchall()

        baseline = {row[0]: DirEntry.from_tuple(row) for row in baseline_rows}
        if handle._folder is None:
            handle._folder = ViewFolder(baseline)

        records = [_row_to_record(row) for row in rows]
        # Feed every fetched row so per-path episode state stays consistent;
        # the folder only returns newly observable net records.
        emitted = handle._folder.feed(records)
        if rows:
            handle._read_cursor = rows[-1][0]

        # Records held back by a previous limit are offered first.
        pending = handle._drain_deferred(None) + emitted
        if limit is None:
            return pending
        page = pending[:limit]
        handle._defer_unread(pending[limit:])
        return page

    def ack_view(self, name: str, seq: int) -> None:
        """Persist that view *name* acknowledged through *seq*."""
        if seq < 0:
            raise InvalidAcknowledgement(f"ack sequence must be >= 0, got {seq}")
        with self._write_tx() as conn:
            row = conn.execute("SELECT ack_seq FROM views WHERE name=?", (name,)).fetchone()
            if row is None:
                raise ViewNotFound(name)
            if seq < row[0]:
                raise InvalidAcknowledgement(
                    f"ack sequence moved backwards: {seq} < {row[0]} for view {name!r}"
                )
            if seq == row[0]:
                # Idempotent replay of the same acknowledgement: no new commit
                # position and no replication event.
                return
            conn.execute("UPDATE views SET ack_seq=? WHERE name=?", (seq, name))
            self._append_journal_locked(conn, "view_ack", {"name": name, "ack_seq": seq})

    # ------------------------------------------------------------------ request ids / replication

    def submit_request_write(
        self,
        request_id: str,
        operation: str,
        path: str,
        entry: DirEntry | None = None,
        *,
        source: str = SOURCE_REQUEST,
        entry_type: str | None = None,
    ) -> RequestWriteResult:
        """Commit a caller-numbered write exactly once.

        The request id is the idempotency key. If the same *request_id* was
        already committed (including by a previous attempt whose acknowledgement
        was lost), the stored verdict is returned without applying the change
        again. A new request appends its change, records the verdict in
        ``committed_requests`` and writes one ``request_write`` journal event,
        all in a single transaction.
        """
        if not request_id or not isinstance(request_id, str):
            raise PersistenceError("request_id must be a non-empty string")
        now = time.time()
        with self._write_tx() as conn:
            existing = conn.execute(
                "SELECT result_json, seq, position FROM committed_requests WHERE request_id=?",
                (request_id,),
            ).fetchone()
            if existing is not None:
                verdict = json.loads(existing[0])
                record = _row_to_record(
                    (
                        int(verdict["seq"]),
                        verdict["operation"],
                        verdict["path"],
                        (verdict.get("entry") or {}).get("entry_type")
                        if verdict.get("entry")
                        else (entry_type or (TYPE_FILE if operation == OP_DELETED else None)),
                        (verdict.get("entry") or {}).get("size") if verdict.get("entry") else None,
                        (verdict.get("entry") or {}).get("mtime_ns") if verdict.get("entry") else None,
                        verdict.get("source", source),
                    )
                )
                return RequestWriteResult(
                    request_id=request_id,
                    seq=int(existing[1]),
                    operation=verdict["operation"],
                    path=verdict["path"],
                    record=record,
                    duplicated=True,
                    position=int(existing[2]),
                )

            rows = self._append_batch_locked(
                conn,
                [(operation, path, entry, source, entry_type)],
                now,
            )
            row = rows[0]
            position = self._append_journal_locked(
                conn,
                "request_write",
                {"request_id": request_id, "rows": rows},
                now=now,
            )
            verdict = {
                "request_id": request_id,
                "seq": row["seq"],
                "operation": operation,
                "path": path,
                "source": source,
                "entry": (
                    None
                    if operation == OP_DELETED or entry is None
                    else {
                        "path": entry.path,
                        "entry_type": entry.entry_type,
                        "size": entry.size,
                        "mtime_ns": entry.mtime_ns,
                    }
                ),
            }
            conn.execute(
                "INSERT INTO committed_requests(request_id, operation, path, seq, result_json, position, created_at) "
                "VALUES (?, ?, ?, ?, ?, ?, ?)",
                (
                    request_id,
                    operation,
                    path,
                    row["seq"],
                    json.dumps(verdict, separators=(",", ":"), sort_keys=True),
                    position,
                    now,
                ),
            )
            self._upsert_meta(conn, "entries_seq", str(row["seq"]))
        record = _row_to_record(
            (
                row["seq"],
                row["operation"],
                row["path"],
                row["entry_type"],
                row["size"],
                row["mtime_ns"],
                row["source"],
            )
        )
        return RequestWriteResult(
            request_id=request_id,
            seq=row["seq"],
            operation=operation,
            path=path,
            record=record,
            duplicated=False,
            position=position,
        )

    def get_committed_request(self, request_id: str) -> dict[str, Any] | None:
        """Return the stored verdict for a request id, or ``None`` if unknown."""
        with self._read_tx() as conn:
            row = conn.execute(
                "SELECT result_json, position, created_at FROM committed_requests WHERE request_id=?",
                (request_id,),
            ).fetchone()
        if row is None:
            return None
        verdict = json.loads(row[0])
        verdict["position"] = int(row[1])
        verdict["created_at"] = float(row[2])
        return verdict

    def list_committed_requests(self) -> list[dict[str, Any]]:
        """Return all committed request verdicts (audit/verification helper)."""
        with self._read_tx() as conn:
            rows = conn.execute(
                "SELECT result_json, position, created_at FROM committed_requests ORDER BY rowid"
            ).fetchall()
        result = []
        for result_json, position, created_at in rows:
            verdict = json.loads(result_json)
            verdict["position"] = int(position)
            verdict["created_at"] = float(created_at)
            result.append(verdict)
        return result

    # ------------------------------------------------------- replication apply

    def bootstrap_dump(self) -> dict[str, Any]:
        """Build a consistent full logical dump for a fresh standby.

        The dump is taken inside one read transaction so every table and the
        journal high-water mark describe the same committed point.
        """
        with self._lock:
            if self._closed:
                raise PersistenceError("store is closed")
            conn = self._conn
            try:
                conn.execute("BEGIN")
                journal_end = int(
                    conn.execute("SELECT COALESCE(MAX(position), 0) FROM replication_journal").fetchone()[0]
                )
                meta = {
                    key: value for key, value in conn.execute("SELECT key, value FROM meta").fetchall()
                }
                dump: dict[str, Any] = {
                    "format": "watchdog-persistence-bootstrap/2",
                    "logical_root_id": meta.get("logical_root_id", self._logical_root_id),
                    "primary_node_id": meta.get("node_id", self._node_id),
                    "journal_end": journal_end,
                    "meta": meta,
                    "entries": [list(r) for r in conn.execute(
                        "SELECT path, entry_type, size, mtime_ns FROM entries ORDER BY path"
                    ).fetchall()],
                    "snapshots": [list(r) for r in conn.execute(
                        "SELECT snapshot_id, name, baseline_seq, created_at FROM snapshots ORDER BY snapshot_id"
                    ).fetchall()],
                    "snapshot_entries": [list(r) for r in conn.execute(
                        "SELECT snapshot_id, path, entry_type, size, mtime_ns "
                        "FROM snapshot_entries ORDER BY snapshot_id, path"
                    ).fetchall()],
                    "views": [list(r) for r in conn.execute(
                        "SELECT view_id, name, snapshot_id, ack_seq, created_at FROM views ORDER BY view_id"
                    ).fetchall()],
                    "changes": [list(r) for r in conn.execute(
                        "SELECT seq, operation, path, entry_type, size, mtime_ns, source, created_at "
                        "FROM changes ORDER BY seq"
                    ).fetchall()],
                    "requests": [list(r) for r in conn.execute(
                        "SELECT request_id, operation, path, seq, result_json, position, created_at "
                        "FROM committed_requests ORDER BY request_id"
                    ).fetchall()],
                    "path_versions": [list(r) for r in conn.execute(
                        "SELECT path, generation, last_op, last_seq, entry_type, delete_seq, delete_type "
                        "FROM path_versions ORDER BY path"
                    ).fetchall()],
                    "inspection_batches": [list(r) for r in conn.execute(
                        "SELECT batch_id, directory, anchor_seq, state_generation, previous_batch, "
                        "created_at FROM inspection_batches ORDER BY batch_id"
                    ).fetchall()],
                    "inspection_files": [list(r) for r in conn.execute(
                        "SELECT batch_id, path, size, mtime_ns FROM inspection_files "
                        "ORDER BY batch_id, path"
                    ).fetchall()],
                    "inspection_results": [list(r) for r in conn.execute(
                        "SELECT batch_id, path, size, mtime_ns, result, updated_at "
                        "FROM inspection_results ORDER BY batch_id, path"
                    ).fetchall()],
                    "inspection_reports": [list(r) for r in conn.execute(
                        "SELECT report_id, batch_id, directory, publish_key, file_count, published_at "
                        "FROM inspection_reports ORDER BY report_id"
                    ).fetchall()],
                    "inspection_report_files": [list(r) for r in conn.execute(
                        "SELECT report_id, path, size, mtime_ns, result "
                        "FROM inspection_report_files ORDER BY report_id, path"
                    ).fetchall()],
                    "journal": [list(r) for r in conn.execute(
                        "SELECT position, kind, payload, created_at FROM replication_journal ORDER BY position"
                    ).fetchall()],
                }
                conn.execute("ROLLBACK")
            except BaseException:
                with contextlib.suppress(sqlite3.Error):
                    conn.execute("ROLLBACK")
                raise
        return dump

    def apply_bootstrap(self, dump: Mapping[str, Any]) -> int:
        """Load a primary bootstrap dump into a fresh replica, atomically.

        All primary-assigned identities (change ``seq``, ``snapshot_id``,
        ``view_id``, journal ``position`` and request ids) are preserved, so
        the standby's sequence space is the same logical sequence space rather
        than a second local numbering.

        :returns: The journal position covered by the dump (the marker the
            incremental stream resumes after).
        """
        dump_lid = str(dump.get("logical_root_id") or "")
        if dump_lid and dump_lid != self._logical_root_id:
            raise LogicalIdentityMismatch(
                f"refusing bootstrap for logical root {dump_lid!r} into store identity {self._logical_root_id!r}"
            )
        with self._write_tx() as conn:
            # A bootstrap is only valid for a replica that has not applied any
            # stream yet. Wipe any partial contents so a retried bootstrap is
            # also safe.
            for table in (
                "inspection_report_files",
                "inspection_reports",
                "inspection_results",
                "inspection_files",
                "inspection_batches",
                "path_versions",
                "replication_journal",
                "committed_requests",
                "changes",
                "snapshot_entries",
                "views",
                "snapshots",
                "entries",
            ):
                conn.execute(f"DELETE FROM {table}")

            conn.executemany(
                "INSERT INTO entries(path, entry_type, size, mtime_ns) VALUES (?, ?, ?, ?)",
                [tuple(r) for r in dump.get("entries", [])],
            )
            conn.executemany(
                "INSERT INTO snapshots(snapshot_id, name, baseline_seq, created_at) VALUES (?, ?, ?, ?)",
                [tuple(r) for r in dump.get("snapshots", [])],
            )
            conn.executemany(
                "INSERT INTO snapshot_entries(snapshot_id, path, entry_type, size, mtime_ns) "
                "VALUES (?, ?, ?, ?, ?)",
                [tuple(r) for r in dump.get("snapshot_entries", [])],
            )
            conn.executemany(
                "INSERT INTO views(view_id, name, snapshot_id, ack_seq, created_at) "
                "VALUES (?, ?, ?, ?, ?)",
                [tuple(r) for r in dump.get("views", [])],
            )
            for row in dump.get("changes", []):
                seq, operation, path, entry_type, size, mtime_ns, source, created_at = tuple(row)
                conn.execute(
                    "INSERT INTO changes(seq, operation, path, entry_type, size, mtime_ns, source, created_at) "
                    "VALUES (?, ?, ?, ?, ?, ?, ?, ?)",
                    (seq, operation, path, entry_type, size, mtime_ns, source, created_at),
                )
                if operation != OP_DELETED:
                    conn.execute(
                        "INSERT INTO entries(path, entry_type, size, mtime_ns) VALUES (?, ?, ?, ?) "
                        "ON CONFLICT(path) DO UPDATE SET "
                        "entry_type=excluded.entry_type, size=excluded.size, mtime_ns=excluded.mtime_ns",
                        (path, entry_type, size, mtime_ns),
                    )
            conn.executemany(
                "INSERT INTO committed_requests(request_id, operation, path, seq, result_json, position, created_at) "
                "VALUES (?, ?, ?, ?, ?, ?, ?)",
                [tuple(r) for r in dump.get("requests", [])],
            )
            conn.executemany(
                "INSERT INTO path_versions(path, generation, last_op, last_seq, entry_type, "
                "delete_seq, delete_type) VALUES (?, ?, ?, ?, ?, ?, ?)",
                [tuple(r) for r in dump.get("path_versions", [])],
            )
            if not dump.get("path_versions"):
                # Older dumps carry no markers: derive them from the retained
                # change log so the replica can serve inspection batches.
                self._backfill_path_versions(conn)
            conn.executemany(
                "INSERT INTO inspection_batches(batch_id, directory, anchor_seq, state_generation, "
                "previous_batch, created_at) VALUES (?, ?, ?, ?, ?, ?)",
                [tuple(r) for r in dump.get("inspection_batches", [])],
            )
            conn.executemany(
                "INSERT INTO inspection_files(batch_id, path, size, mtime_ns) VALUES (?, ?, ?, ?)",
                [tuple(r) for r in dump.get("inspection_files", [])],
            )
            conn.executemany(
                "INSERT INTO inspection_results(batch_id, path, size, mtime_ns, result, updated_at) "
                "VALUES (?, ?, ?, ?, ?, ?)",
                [tuple(r) for r in dump.get("inspection_results", [])],
            )
            conn.executemany(
                "INSERT INTO inspection_reports(report_id, batch_id, directory, publish_key, file_count, "
                "published_at) VALUES (?, ?, ?, ?, ?, ?)",
                [tuple(r) for r in dump.get("inspection_reports", [])],
            )
            conn.executemany(
                "INSERT INTO inspection_report_files(report_id, path, size, mtime_ns, result) "
                "VALUES (?, ?, ?, ?, ?)",
                [tuple(r) for r in dump.get("inspection_report_files", [])],
            )
            for position, kind, payload, created_at in dump.get("journal", []):
                conn.execute(
                    "INSERT INTO replication_journal(position, kind, payload, created_at) VALUES (?, ?, ?, ?)",
                    (int(position), kind, payload, created_at),
                )

            journal_end = int(dump.get("journal_end") or 0)
            max_change = int(conn.execute("SELECT COALESCE(MAX(seq), 0) FROM changes").fetchone()[0])
            dump_meta = dump.get("meta") or {}
            hwm = int(dump_meta.get("change_seq_hwm") or max_change)
            reclaimed = int(dump_meta.get("changes_reclaimed_through") or 0)
            self._upsert_meta(conn, "logical_root_id", self._logical_root_id)
            self._upsert_meta(conn, "entries_seq", str(max_change))
            self._upsert_meta(conn, "change_seq_hwm", str(max(hwm, max_change)))
            self._upsert_meta(conn, "changes_reclaimed_through", str(reclaimed))
            dump_state_generation = int(dump_meta.get("state_generation") or 0)
            marker_max = int(
                conn.execute("SELECT COALESCE(MAX(generation), 0) FROM path_versions").fetchone()[0]
            )
            self._upsert_meta(
                conn,
                "state_generation",
                str(max(dump_state_generation, marker_max, max_change)),
            )
            self._upsert_meta(conn, "repl_bootstrapped", "1")
            self._upsert_meta(conn, "repl_applied_position", str(journal_end))
        return journal_end

    def apply_journal_event(
        self,
        position: int,
        kind: str,
        payload: Mapping[str, Any],
        *,
        created_at: float | None = None,
    ) -> bool:
        """Apply one replicated journal event idempotently.

        The event's data, its journal row and the applied-position marker are
        committed in one transaction, so a process kill at any point leaves
        either the whole event applied with its marker or nothing. Re-applying
        a position at or below the marker is a no-op.

        :returns: ``True`` if the event was applied, ``False`` if it was
            already applied.
        """
        position = int(position)
        with self._write_tx() as conn:
            marker_row = conn.execute(
                "SELECT value FROM meta WHERE key='repl_applied_position'"
            ).fetchone()
            marker = int(marker_row[0]) if marker_row else 0
            if position <= marker:
                return False
            if position != marker + 1:
                raise ReplicationGap(
                    f"replication stream gap: next expected position {marker + 1}, got {position}"
                )
            self._apply_event_locked(conn, kind, payload, position)
            timestamp = time.time() if created_at is None else float(created_at)
            conn.execute(
                "INSERT OR IGNORE INTO replication_journal(position, kind, payload, created_at) "
                "VALUES (?, ?, ?, ?)",
                (position, kind, json.dumps(payload, separators=(",", ":"), sort_keys=True), timestamp),
            )
            self._upsert_meta(conn, "repl_applied_position", str(position))
        return True

    def apply_journal_events(self, events: list[Mapping[str, Any]]) -> int:
        """Apply an ordered batch of journal events in a single transaction.

        All events plus the final marker commit atomically. A crash mid-batch
        rolls the whole batch back; the replicator re-fetches it and every
        apply is idempotent, so nothing is duplicated or lost. Returns the
        number of newly applied events.
        """
        if not events:
            return 0
        applied = 0
        with self._write_tx() as conn:
            marker_row = conn.execute(
                "SELECT value FROM meta WHERE key='repl_applied_position'"
            ).fetchone()
            marker = int(marker_row[0]) if marker_row else 0
            for event in events:
                position = int(event["position"])
                kind = str(event["kind"])
                payload = event["payload"]
                if position <= marker:
                    continue
                if position != marker + 1:
                    raise ReplicationGap(
                        f"replication stream gap: next expected position {marker + 1}, got {position}"
                    )
                self._apply_event_locked(conn, kind, payload, position)
                timestamp = float(event.get("created_at") or time.time())
                conn.execute(
                    "INSERT OR IGNORE INTO replication_journal(position, kind, payload, created_at) "
                    "VALUES (?, ?, ?, ?)",
                    (
                        position,
                        kind,
                        json.dumps(payload, separators=(",", ":"), sort_keys=True),
                        timestamp,
                    ),
                )
                marker = position
                applied += 1
            if applied:
                self._upsert_meta(conn, "repl_applied_position", str(marker))
        return applied

    def _apply_event_locked(
        self,
        conn: sqlite3.Connection,
        kind: str,
        payload: Mapping[str, Any],
        position: int,
    ) -> None:
        """Apply the business effect of one journal event inside a tx."""
        if kind == "identity":
            lid = str(payload.get("logical_root_id") or "")
            if lid and lid != self._logical_root_id:
                raise LogicalIdentityMismatch(
                    f"replicated identity {lid!r} != local {self._logical_root_id!r}"
                )
            self._upsert_meta(conn, "logical_root_id", self._logical_root_id)
            return

        if kind == "changes":
            for row in payload["rows"]:
                self._apply_change_row_locked(conn, row)
            max_seq = int(conn.execute("SELECT COALESCE(MAX(seq), 0) FROM changes").fetchone()[0])
            self._upsert_meta(conn, "entries_seq", str(max_seq))
            self._advance_seq_hwm(conn, max_seq)
            self._adopt_batch_generations(conn, list(payload["rows"]))
            return

        if kind == "request_write":
            for row in payload["rows"]:
                self._apply_change_row_locked(conn, row)
            request_id = str(payload["request_id"])
            row = payload["rows"][0]
            verdict = {
                "request_id": request_id,
                "seq": int(row["seq"]),
                "operation": row["operation"],
                "path": row["path"],
                "source": row.get("source", SOURCE_REQUEST),
                "entry": (
                    None
                    if row["operation"] == OP_DELETED or row.get("entry_type") is None
                    else {
                        "path": row["path"],
                        "entry_type": row["entry_type"],
                        "size": row["size"],
                        "mtime_ns": row["mtime_ns"],
                    }
                ),
            }
            conn.execute(
                "INSERT INTO committed_requests(request_id, operation, path, seq, result_json, position, created_at) "
                "VALUES (?, ?, ?, ?, ?, ?, ?) "
                "ON CONFLICT(request_id) DO NOTHING",
                (
                    request_id,
                    row["operation"],
                    row["path"],
                    int(row["seq"]),
                    json.dumps(verdict, separators=(",", ":"), sort_keys=True),
                    position,
                    float(row.get("created_at") or time.time()),
                ),
            )
            max_seq = int(conn.execute("SELECT COALESCE(MAX(seq), 0) FROM changes").fetchone()[0])
            self._upsert_meta(conn, "entries_seq", str(max_seq))
            self._advance_seq_hwm(conn, max_seq)
            self._adopt_batch_generations(conn, list(payload["rows"]))
            return

        if kind == "snapshot":
            snap = payload["snapshot"]
            conn.execute(
                "INSERT INTO snapshots(snapshot_id, name, baseline_seq, created_at) "
                "VALUES (?, ?, ?, ?) ON CONFLICT(snapshot_id) DO NOTHING",
                (
                    int(snap["snapshot_id"]),
                    snap.get("name"),
                    int(snap["baseline_seq"]),
                    float(snap["created_at"]),
                ),
            )
            for entry in payload.get("entries", []):
                conn.execute(
                    "INSERT OR IGNORE INTO snapshot_entries(snapshot_id, path, entry_type, size, mtime_ns) "
                    "VALUES (?, ?, ?, ?, ?)",
                    (
                        int(snap["snapshot_id"]),
                        entry["path"],
                        entry["entry_type"],
                        int(entry["size"]),
                        int(entry["mtime_ns"]),
                    ),
                )
            return

        if kind == "view_create":
            snap = payload["snapshot"]
            conn.execute(
                "INSERT INTO snapshots(snapshot_id, name, baseline_seq, created_at) "
                "VALUES (?, ?, ?, ?) ON CONFLICT(snapshot_id) DO NOTHING",
                (
                    int(snap["snapshot_id"]),
                    snap.get("name"),
                    int(snap["baseline_seq"]),
                    float(snap["created_at"]),
                ),
            )
            for entry in payload.get("entries", []):
                conn.execute(
                    "INSERT OR IGNORE INTO snapshot_entries(snapshot_id, path, entry_type, size, mtime_ns) "
                    "VALUES (?, ?, ?, ?, ?)",
                    (
                        int(snap["snapshot_id"]),
                        entry["path"],
                        entry["entry_type"],
                        int(entry["size"]),
                        int(entry["mtime_ns"]),
                    ),
                )
            view = payload["view"]
            conn.execute(
                "INSERT INTO views(view_id, name, snapshot_id, ack_seq, created_at) "
                "VALUES (?, ?, ?, ?, ?) ON CONFLICT(view_id) DO UPDATE SET "
                "name=excluded.name, snapshot_id=excluded.snapshot_id, "
                "ack_seq=excluded.ack_seq, created_at=excluded.created_at",
                (
                    int(view["view_id"]),
                    view["name"],
                    int(view["snapshot_id"]),
                    int(view.get("ack_seq", 0)),
                    float(view["created_at"]),
                ),
            )
            return

        if kind == "view_ack":
            conn.execute(
                "UPDATE views SET ack_seq = CASE WHEN ack_seq < ? THEN ? ELSE ack_seq END WHERE name=?",
                (int(payload["ack_seq"]), int(payload["ack_seq"]), str(payload["name"])),
            )
            return

        if kind == "view_release":
            conn.execute("DELETE FROM views WHERE name=?", (str(payload["name"]),))
            return

        if kind == "switch_commit":
            self._upsert_meta(conn, "last_switch_id", str(payload.get("switch_id", "")))
            self._upsert_meta(conn, "last_switch_epoch", str(int(payload.get("epoch", 0))))
            self._upsert_meta(conn, "last_switch_position", str(position))
            return

        raise ReplicationDivergence(f"unknown replication journal kind: {kind!r}")

    def replication_lag(self) -> dict[str, int]:
        """Return ``{applied_position, journal_end, lag}`` for a replica."""
        applied = self.applied_position()
        end = self.journal_end()
        return {"applied_position": applied, "journal_end": end, "lag": max(0, end - applied)}

    # ------------------------------------------------------------------ maintenance

    def garbage_collect(self) -> int:
        """Reclaim log rows and snapshot rows no view can still need.

        The reclamation floor is the *minimum* acknowledgement across live
        views, so the slowest consumer's unacknowledged history is preserved.

        :returns: Number of change-log rows deleted.
        """
        with self._write_tx() as conn:
            floor_row = conn.execute("SELECT COALESCE(MIN(ack_seq), 0) FROM views").fetchone()
            floor = int(floor_row[0])
            deleted = int(conn.execute("DELETE FROM changes WHERE seq <= ?", (floor,)).rowcount)
            # Durable reclamation floor lets recovery validate the retained log
            # as a contiguous suffix and keeps sequence allocation monotonic.
            self._upsert_meta(conn, "changes_reclaimed_through", str(floor))
            # Auto snapshots of released views are no longer referenced.
            conn.execute(
                "DELETE FROM snapshots WHERE snapshot_id NOT IN (SELECT snapshot_id FROM views) "
                f"AND name LIKE '{_VIEW_SNAPSHOT_PREFIX}%'"
            )
        return deleted

    def drop_snapshot(self, name: str) -> None:
        """Delete an explicitly named, unreferenced snapshot."""
        with self._write_tx() as conn:
            cur = conn.execute(
                "DELETE FROM snapshots WHERE name=? "
                "AND snapshot_id NOT IN (SELECT snapshot_id FROM views)",
                (name,),
            )
            if cur.rowcount == 0:
                raise SnapshotNotFound(name)

    def checkpoint(self, mode: str = "TRUNCATE") -> tuple[int, int]:
        """Force a WAL checkpoint without touching any table contents.

        Open views keep returning identical results because their rows and the
        change log are immutable history.

        :returns: ``(busy, log_frames)`` as reported by SQLite.
        """
        # PRAGMA wal_checkpoint must run outside an explicit transaction.
        with self._lock:
            if self._closed:
                raise PersistenceError("store is closed")
            result = self._conn.execute(f"PRAGMA wal_checkpoint({mode})").fetchone()
        return int(result[0]), int(result[1])

    def vacuum(self) -> None:
        """Rewrite the whole database file to reclaim space.

        VACUUM preserves every row and primary key, so open views are
        unaffected. WAL mode is reasserted afterwards.
        """
        # VACUUM cannot run inside a transaction; commit any implicit state and
        # execute in autocommit while holding the store lock.
        with self._lock:
            if self._closed:
                raise PersistenceError("store is closed")
            self._conn.execute("VACUUM")
            self._conn.execute("PRAGMA journal_mode=WAL")
            self._conn.execute("PRAGMA synchronous=FULL")

    def change_count(self) -> int:
        """Number of change-log rows currently retained."""
        with self._read_tx() as conn:
            return int(conn.execute("SELECT COUNT(*) FROM changes").fetchone()[0])

    # ------------------------------------------------------------------ inspection

    @property
    def inspection(self) -> InspectionController:
        """Inspection batch/report interface bound to this store.

        The controller is stateless; returning a new one per access is cheap
        and every operation is a single atomic transaction on this database.
        """
        from watchdog.persistence.inspection import InspectionController

        return InspectionController(self)

    def open_inspection_batch(
        self,
        directory: str,
        *,
        publish_key: str | None = None,
    ) -> InspectionBatchInfo:
        """Open a batch over *directory* (a relative path) and its sub-directories.

        :param directory: Relative directory to inspect (``.`` for the root).
        :param publish_key: Optional idempotency key remembered for the
          eventual publication; ``publish`` uses it if no key is passed there.
        :returns: The new batch metadata.
        """
        return self.inspection.open_batch(directory, publish_key=publish_key)

    def record_inspection_result(self, batch_id: int, path: str, result: str) -> None:
        """Record a textual verdict for one file of a batch.

        Repeating the identical verdict succeeds; a different verdict raises
        :class:`~watchdog.persistence.inspection.InspectionConflict`.
        """
        self.inspection.record_result(batch_id, path, result)

    def publish_inspection_report(
        self,
        batch_id: int,
        publish_key: str | None = None,
    ) -> PublishStatus:
        """Publish a batch as an immutable report and return its report id.

        Retrying the same publication returns the original report id. A stale
        batch (its scope changed since creation) or a batch with files lacking
        results is rejected.
        """
        return self.inspection.publish(batch_id, publish_key)

    def get_inspection_report(self, report_id: int) -> InspectionReport:
        """Return an immutable published report by id."""
        return self.inspection.get_report(report_id)

    def get_inspection_batch(self, batch_id: int) -> InspectionBatchInfo:
        """Return metadata for an open or published batch."""
        return self.inspection.get_batch(batch_id)

    def inspection_manifest(self, batch_id: int) -> BatchManifest:
        """Return the fixed file manifest and recorded verdicts of a batch."""
        return self.inspection.manifest(batch_id)

    def reopen_inspection_batch(self, batch_id: int) -> CarryOver:
        """Start a new batch continuing a stale one, carrying valid verdicts."""
        return self.inspection.reopen_batch(batch_id)

    def find_inspection_report(self, publish_key: str) -> PublishStatus | None:
        """Resolve a publication by its idempotency key (``None`` if unknown)."""
        return self.inspection.find_report(publish_key)

    # ------------------------------------------------------------------ batch hold

    def batch_hold_controller(self, hold_dir: str | None = None) -> Any:
        """Return the process-shared :class:`~watchdog.persistence.batch_hold.BatchHoldController`.

        The controller owns the batch withhold/return filesystem saga and its
        durable request/batch tables. A custom *hold_dir* is only honored when
        the shared controller is created; later calls return the same instance.
        """
        if self._batch_hold_controller is None:
            from watchdog.persistence.batch_hold import BatchHoldController

            self._batch_hold_controller = BatchHoldController(self, hold_dir=hold_dir)
        return self._batch_hold_controller

    @property
    def batch_hold(self) -> Any:
        """The shared batch withhold/return controller bound to this store."""
        return self.batch_hold_controller()

    def withhold_batch(
        self,
        paths: Iterable[str],
        request_id: str,
        *,
        hold_dir: str | None = None,
    ) -> Any:
        """Withhold a set of regular files (see
        :meth:`watchdog.persistence.batch_hold.BatchHoldController.withhold`)."""
        return self.batch_hold_controller(hold_dir).withhold(paths, request_id)

    def hold_batch(
        self,
        paths: Iterable[str],
        request_id: str,
        *,
        hold_dir: str | None = None,
    ) -> Any:
        """Alias for :meth:`withhold_batch`."""
        return self.withhold_batch(paths, request_id, hold_dir=hold_dir)

    def return_held_batch(self, batch_id: int, request_id: str) -> Any:
        """Return a held batch in place (see
        :meth:`watchdog.persistence.batch_hold.BatchHoldController.return_batch`)."""
        return self.batch_hold.return_batch(batch_id, request_id)

    def return_batch(self, batch_id: int, request_id: str) -> Any:
        """Alias for :meth:`return_held_batch`."""
        return self.return_held_batch(batch_id, request_id)

    def get_hold_batch(self, batch_id: int) -> Any:
        """Return durable metadata and item state for a hold batch."""
        return self.batch_hold.get_batch(batch_id)

    def get_batch_hold(self, batch_id: int) -> Any:
        """Alias for :meth:`get_hold_batch`."""
        return self.get_hold_batch(batch_id)

    def get_hold_request(self, request_id: str) -> Any | None:
        """Return the stored final verdict of a batch hold/return request."""
        return self.batch_hold.get_request(request_id)

    def recover_batch_holds(self) -> list[Any]:
        """Converge any batch saga interrupted by a process exit."""
        return self.batch_hold.recover()


# ---------------------------------------------------------------------- helpers


@dataclass(frozen=True, slots=True)
class StateDiff:
    """Result of comparing two directory states."""

    created: frozenset[str]
    deleted: frozenset[str]
    modified: frozenset[str]


def diff_states(old: Mapping[str, DirEntry], new: Mapping[str, DirEntry]) -> StateDiff:
    """Compute the change set turning *old* state into *new* state.

    * paths only in *new* are created;
    * paths only in *old* are deleted;
    * paths in both with identical type/size/mtime are unchanged;
    * differing size/mtime with the same type is a modification;
    * a type change is a deletion plus a creation.
    """
    created: set[str] = set()
    deleted: set[str] = set()
    modified: set[str] = set()

    for path, new_entry in new.items():
        old_entry = old.get(path)
        if old_entry is None:
            created.add(path)
        elif old_entry.entry_type != new_entry.entry_type:
            deleted.add(path)
            created.add(path)
        elif old_entry.size != new_entry.size or old_entry.mtime_ns != new_entry.mtime_ns:
            modified.add(path)

    for path in old:
        if path not in new:
            deleted.add(path)

    return StateDiff(frozenset(created), frozenset(deleted), frozenset(modified))


def _row_to_record(row: tuple[Any, ...]) -> ChangeRecord:
    seq, operation, path, entry_type, size, mtime_ns, source = row
    entry: DirEntry | None = None
    if operation != OP_DELETED and entry_type is not None:
        entry = DirEntry(path=path, entry_type=entry_type, size=int(size), mtime_ns=int(mtime_ns))
    return ChangeRecord(seq=int(seq), operation=operation, path=path, entry=entry, source=source)




def fold_changes(baseline: Mapping[str, DirEntry], changes: list[ChangeRecord]) -> list[ChangeRecord]:
    """One-shot fold of *changes* against *baseline* (stateless helper).

    Equivalent to feeding all changes through a fresh :class:`ViewFolder`.
    """
    folder = ViewFolder(dict(baseline))
    return folder.feed(changes)


def _with_operation(record: ChangeRecord, operation: str) -> ChangeRecord:
    return ChangeRecord(
        seq=record.seq,
        operation=operation,
        path=record.path,
        entry=record.entry,
        source=record.source,
    )


class ViewFolder:
    """Incremental, per-view folder with persistent per-path state.

    A view owns one folder for its whole process lifetime. Raw rows are fed in
    sequence order across potentially many reads. :meth:`feed` only returns net
    changes that became observable since the previous call, so a record already
    delivered in-process is never delivered again; after a restart the folder
    is rebuilt empty at the durable acknowledgement, redelivering
    unacknowledged changes (at-least-once semantics).

    At the end of each read, :meth:`flush` delivers buffered alive episodes.
    State is retained afterwards, which is what lets a later raw row (e.g. a
    deletion following an already delivered modification, or a type change
    split across reads) fold correctly against the episode's real type.
    """

    __slots__ = ("_baseline", "_last_seq", "_paths")

    def __init__(self, baseline: Mapping[str, DirEntry]) -> None:
        self._baseline: dict[str, DirEntry] = dict(baseline)
        self._paths: dict[str, _PathFolder] = {}
        self._last_seq: int = 0

    def feed(self, changes: list[ChangeRecord]) -> list[ChangeRecord]:
        """Fold *changes* and return newly observable net records in order.

        Open buffered alive episodes are flushed at the end, so a one-shot fold
        returns the same result as an incremental read ending here.
        """
        emitted: list[ChangeRecord] = []
        for change in changes:
            folder = self._paths.get(change.path)
            if folder is None:
                folder = _PathFolder(self._baseline.get(change.path))
                self._paths[change.path] = folder
            emitted.extend(folder.apply(change))
            self._last_seq = max(self._last_seq, change.seq)
        for folder in self._paths.values():
            emitted.extend(folder.flush())
        emitted.sort(key=lambda record: record.seq)
        return emitted

    def flush(self) -> list[ChangeRecord]:
        """Deliver open buffered alive episodes; call once per read."""
        emitted: list[ChangeRecord] = []
        for folder in self._paths.values():
            emitted.extend(folder.flush())
        emitted.sort(key=lambda record: record.seq)
        return emitted

    def reset(self, baseline: Mapping[str, DirEntry]) -> None:
        """Clear all path state and install a fresh snapshot baseline."""
        self._baseline = dict(baseline)
        self._paths.clear()
        self._last_seq = 0

    @property
    def last_seq(self) -> int:
        """Highest sequence fed to the folder."""
        return self._last_seq


class _PathFolder:
    """Fold one path's raw stream into incremental net changes.

    State:

    ``alive``
        Whether the path currently exists.
    ``episode_type``
        The entry type of the current alive episode (``None`` while absent).
    ``buffered``
        The single record accumulated for the open alive episode, or ``None``
        while the path is absent or has no un-emitted alive change.
    ``buffered_delivered``
        Whether ``buffered`` has already been returned to the consumer.
    ``observed``
        Whether the consumer has ever received a record for the path.

    The rules give the required semantics:

    * repeated same-type alive updates merge into one buffered record;
    * create-then-delete of a path absent in the baseline cancels to nothing;
    * deleting a path the consumer knew about (baseline or earlier delivery)
      always yields a deletion; a later recreation always yields a creation, so
      recreation is never confused with "unchanged";
    * an in-place type change yields a deletion followed by a creation.
    """

    __slots__ = ("alive", "buffered", "buffered_delivered", "episode_type", "observed")

    def __init__(self, baseline: DirEntry | None) -> None:
        self.alive: bool = baseline is not None
        self.episode_type: str | None = baseline.entry_type if baseline else None
        self.buffered: ChangeRecord | None = None
        self.buffered_delivered: bool = False
        # A baseline entry is knowledge the consumer already holds; treat it as
        # observed so the first change is a modification, not a creation.
        self.observed: bool = baseline is not None

    def apply(self, change: ChangeRecord) -> list[ChangeRecord]:
        if change.operation == OP_DELETED:
            return self._apply_deletion(change)
        return self._apply_alive(change)

    def _apply_deletion(self, change: ChangeRecord) -> list[ChangeRecord]:
        if not self.alive:
            # Redundant deletion while already absent: nothing observable.
            return []
        out: list[ChangeRecord] = []
        if self.buffered is not None and not self.buffered_delivered:
            if not self.observed:
                # Brand-new path whose creation was still buffered: the whole
                # create+delete episode cancels out.
                self._enter_absent()
                return []
            # A baseline-known path with an undelivered modification: that
            # modification happened before the deletion and is itself
            # observable, so deliver it first.
            out.append(self.buffered)
        self._enter_absent()
        out.append(change)
        self.observed = True
        return out

    def _enter_absent(self) -> None:
        self.alive = False
        self.episode_type = None
        self.buffered = None
        self.buffered_delivered = False

    def _apply_alive(self, change: ChangeRecord) -> list[ChangeRecord]:
        assert change.entry is not None
        entry_type = change.entry.entry_type
        if not self.alive:
            # Recreation after an absence: always a fresh creation.
            self.alive = True
            self.episode_type = entry_type
            self.buffered = _with_operation(change, OP_CREATED)
            if self.observed:
                # A prior deletion (or baseline knowledge) was delivered, so the
                # recreation is immediately observable.
                self.buffered_delivered = True
                return [self.buffered]
            # Brand-new path: keep buffering until flush or a later deletion.
            self.buffered_delivered = False
            return []

        if self.episode_type != entry_type:
            # In-place type change while alive: deletion then creation.
            self.episode_type = entry_type
            self.buffered = _with_operation(change, OP_CREATED)
            self.buffered_delivered = True
            self.observed = True
            return [
                ChangeRecord(
                    seq=change.seq,
                    operation=OP_DELETED,
                    path=change.path,
                    entry=None,
                    source=change.source,
                ),
                self.buffered,
            ]

        # Same-type alive update.
        if self.buffered is None:
            # First change against a baseline entry the consumer knows.
            self.buffered = _with_operation(change, OP_MODIFIED)
            self.buffered_delivered = False
            return []

        # Merge into the buffered record, preserving its operation/type. The
        # consumer already holds a record for this alive episode, so a same-type
        # update only refreshes its sequence/contents and is not re-emitted;
        # after a restart the durable acknowledgement re-derives the net state.
        self.buffered = _with_operation(change, self.buffered.operation)
        return []

    def flush(self) -> list[ChangeRecord]:
        """Deliver a still-buffered alive episode at end of read."""
        if self.buffered is not None and not self.buffered_delivered:
            self.buffered_delivered = True
            self.observed = True
            return [self.buffered]
        return []
