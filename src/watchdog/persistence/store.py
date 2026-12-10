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

import os
import sqlite3
import threading
import time
from collections.abc import Iterator
from contextlib import contextmanager
from dataclasses import dataclass
from typing import TYPE_CHECKING, Any

from watchdog.persistence.scanner import DirEntry, TYPE_FILE

if TYPE_CHECKING:
    from collections.abc import Iterable, Mapping

#: Change operation markers.
OP_CREATED = "created"
OP_MODIFIED = "modified"
OP_DELETED = "deleted"

#: Origin markers stored on each change row.
SOURCE_WATCH = "watch"
SOURCE_RECONCILE = "reconcile"

#: Prefix for snapshots that back named views.
_VIEW_SNAPSHOT_PREFIX = "__view__:"

_SCHEMA_VERSION = "1"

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
"""


class PersistenceError(RuntimeError):
    """Base class for persistence-layer errors."""


class ViewNotFound(PersistenceError, KeyError):
    """Raised when a view name does not resolve to a live view."""


class SnapshotNotFound(PersistenceError, KeyError):
    """Raised when a snapshot name/id does not resolve to a stored snapshot."""


class InvalidAcknowledgement(PersistenceError):
    """Raised when an acknowledgement sequence is not monotonic."""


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

    def __init__(self, db_path: str, root: str) -> None:
        self.db_path = db_path
        self.root = os.path.abspath(root)
        self._lock = threading.RLock()
        self._closed = False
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
        self._recover()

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
    def _write_tx(self) -> Iterator[sqlite3.Connection]:
        """Serialize writers and commit one atomic batch."""
        conn = self._conn
        with self._lock:
            if self._closed:
                raise PersistenceError("store is closed")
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

    def _recover(self) -> None:
        """Validate on-disk state and self-heal derived tables.

        SQLite already guarantees transaction atomicity; the extra work here
        defends against a partially written status page or external corruption:

        * ``PRAGMA integrity_check`` must report ``ok``;
        * sequence numbers must be gapless;
        * ``entries`` must reflect every committed change. If its high-water
          mark disagrees with the log, the table is rebuilt by replaying the
          append-only log inside one transaction.
        """
        with self._write_tx() as conn:
            check = conn.execute("PRAGMA integrity_check").fetchone()
            if not check or check[0] != "ok":
                raise PersistenceError(f"database integrity check failed: {check!r}")

            rows = conn.execute("SELECT seq FROM changes ORDER BY seq").fetchall()
            seqs = [row[0] for row in rows]
            if seqs != list(range(1, len(seqs) + 1)):
                raise PersistenceError("change log has non-contiguous sequence numbers")

            watermark_row = conn.execute("SELECT value FROM meta WHERE key='entries_seq'").fetchone()
            entries_watermark = int(watermark_row[0]) if watermark_row else 0
            log_watermark = seqs[-1] if seqs else 0
            if entries_watermark != log_watermark:
                self._rebuild_entries(conn)
                self._upsert_meta(conn, "entries_seq", str(log_watermark))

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
        Either the whole batch is visible after commit or none of it is.
        """
        items = list(batch)
        if not items:
            return self.high_watermark()
        now = time.time()
        with self._write_tx() as conn:
            next_seq = int(conn.execute("SELECT COALESCE(MAX(seq), 0) FROM changes").fetchone()[0])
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
                        (next_seq, operation, path, entry.entry_type, entry.size, entry.mtime_ns, source, now),
                    )
            self._upsert_meta(conn, "entries_seq", str(next_seq))
            watermark = next_seq
        return watermark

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
            conn.execute("UPDATE views SET ack_seq=? WHERE name=?", (seq, name))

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

    __slots__ = ("_baseline", "_paths", "_last_seq")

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

    __slots__ = ("alive", "episode_type", "buffered", "buffered_delivered", "observed")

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
