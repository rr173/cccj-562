""":mod:`watchdog.persistence.inspection`
:synopsis: Inspection batches and immutable reports over a fixed sub-tree view.

The index already offers fixed directory-state views: a consumer can name a
view, read the files a relative sub-directory (and its nested sub-directories)
contained at that moment, and keep reading the changes committed afterwards.
What it did not offer was a place to *record* per-file work results and to
*publish* a complete report backed by exactly one state of that fixed view.

This module adds that layer on a single instance's
:class:`~watchdog.persistence.store.SnapshotStore`:

``open_batch(directory)``
    Start an inspection batch for a relative directory. The batch freeze-frames
    the current state of that directory and every nested sub-directory and
    exposes the regular files it contains (relative path, size and
    modification time; directories are not inspected).

``record_result(batch, path, text)``
    Attach one textual verdict to a listed file. Recording the identical
    verdict again is a successful no-op; a different verdict for the same file
    raises :class:`InspectionConflict`.

``publish(batch, publish_key)``
    Materialize an immutable report. Every listed file must have a verdict.
    The report copies its manifest and results, so later directory changes
    never alter it. Retrying the publication with the same ``publish_key``
    returns the original report id.

``reopen_batch(batch)``
    Continue past work after the batch went stale. A new batch is opened at the
    current index state and *carries over* results only where the file is still
    listed with the exact attributes that were inspected and no committed
    change touched its path since the original batch was created.

Staleness
---------

A batch is *stale* when any committed change since its creation affects its
scope: a listed file or any entry below the batch directory. Directory
metadata changes alone (a directory's own size/mtime) and changes outside the
scope never stale it. Every committed change also advances a durable per-path
generation marker (``path_versions``), written in the same transaction as the
change, so staleness and carry-over decisions stay correct even after the
ordinary consumers acknowledged the changes and the change log was reclaimed.
A deleted-and-recreated file, a file modified and then restored to identical
size/mtime, and a newly created file are all recognized as "changed since the
batch was created"; a removed file is simply absent from the new manifest.

Consistency
-----------
Batch creation, publication and continuation each run as a single SQLite
transaction, and a report's manifest/results are copied into report-private
tables. A process exit with a partially written WAL tail therefore exposes
either the whole operation or none of it: no half report and no half batch.
"""

from __future__ import annotations

import os
import sqlite3
import time
from dataclasses import dataclass, field
from typing import TYPE_CHECKING, Any

from watchdog.persistence.scanner import TYPE_DIRECTORY, TYPE_FILE, DirEntry

if TYPE_CHECKING:
    from collections.abc import Iterable, Mapping

    from watchdog.persistence.store import SnapshotStore


class InspectionError(RuntimeError):
    """Base class for inspection batch/report errors."""


class InspectionBatchNotFound(InspectionError, KeyError):
    """Raised when a batch id does not resolve to a stored batch."""


class InspectionReportNotFound(InspectionError, KeyError):
    """Raised when a report id does not resolve to a published report."""


class InspectionConflict(InspectionError):
    """Raised when a conflicting idempotency or verdict exists.

    For a verdict conflict, :attr:`path` is the affected relative path and
    :attr:`existing` is the verdict already stored. For a publication conflict,
    :attr:`path` names the conflicting key (``"publish-key"`` or ``"batch"``).
    """

    def __init__(self, subject: str, existing: str) -> None:
        self.path = subject
        self.existing = existing
        super().__init__(f"conflicting inspection state for {subject!r}: {existing}")


class BatchStale(InspectionError):
    """Raised when a batch is published after its scope changed.

    :param batch_id: The stale batch.
    :param paths: Up to ten changed paths that make the batch stale.
    """

    def __init__(self, batch_id: int, paths: list[str]) -> None:
        self.batch_id = int(batch_id)
        self.paths = list(paths)
        super().__init__(
            f"inspection batch {batch_id} is stale: committed changes since its "
            f"creation affect {', '.join(self.paths) or 'its scope'}"
        )


class MissingResults(InspectionError):
    """Raised when publishing a batch that still has files without verdicts.

    :param paths: The listed files that have no recorded result.
    """

    def __init__(self, paths: list[str]) -> None:
        self.paths = list(paths)
        super().__init__(
            f"cannot publish: {len(self.paths)} listed file(s) have no inspection result "
            f"({', '.join(self.paths[:5])})"
        )


class InspectionAlreadyPublished(InspectionError):
    """Raised when a batch is continued or modified after it was published.

    :param batch_id: The published batch.
    :param report_id: The report it was published as.
    """

    def __init__(self, batch_id: int, report_id: int) -> None:
        self.batch_id = int(batch_id)
        self.report_id = int(report_id)
        super().__init__(
            f"inspection batch {batch_id} is already published as report {report_id}"
        )


@dataclass(frozen=True, slots=True)
class InspectedFile:
    """One file of a batch's fixed manifest.

    :param path: Path relative to the index root, ``/`` separated.
    :param size: Size in bytes at batch creation.
    :param mtime_ns: Modification time in nanoseconds at batch creation.
    """

    path: str
    size: int
    mtime_ns: int

    @property
    def entry(self) -> DirEntry:
        """The file as a directory-state entry."""
        return DirEntry(path=self.path, entry_type=TYPE_FILE, size=self.size, mtime_ns=self.mtime_ns)


@dataclass(frozen=True, slots=True)
class InspectionBatchInfo:
    """Durable metadata of an inspection batch."""

    batch_id: int
    directory: str
    anchor_seq: int
    state_generation: int
    previous_batch: int | None
    created_at: float
    published_report_id: int | None = None
    status: str = "open"


@dataclass(frozen=True, slots=True)
class BatchManifest:
    """The fixed file list of a batch, ordered by path."""

    batch_id: int
    directory: str
    files: list[InspectedFile] = field(default_factory=list)
    results: dict[str, str] = field(default_factory=dict)

    @property
    def pending(self) -> list[str]:
        """Paths of listed files that still have no recorded result."""
        return [f.path for f in self.files if f.path not in self.results]


@dataclass(frozen=True, slots=True)
class PublishStatus:
    """Outcome of a publish request.

    :param report_id: The report identifier (stable across retries of the same
      publication).
    :param batch_id: The batch that was published.
    :param duplicated: ``True`` when this call resolved an already published
      batch instead of creating a new report.
    """

    report_id: int
    batch_id: int
    directory: str
    file_count: int
    published_at: float
    duplicated: bool


@dataclass(frozen=True, slots=True)
class InspectionReport:
    """A published, immutable report: manifest and results in one state."""

    report_id: int
    batch_id: int
    directory: str
    publish_key: str
    file_count: int
    published_at: float
    files: list[InspectedFile] = field(default_factory=list)
    results: dict[str, str] = field(default_factory=dict)

    def result_for(self, path: str) -> str:
        """Return the recorded verdict for *path*.

        :raises KeyError: if *path* is not in the report.
        """
        if path not in self.results:
            raise KeyError(path)
        return self.results[path]

    def __len__(self) -> int:
        return len(self.files)


@dataclass(frozen=True, slots=True)
class CarryOver:
    """Description of what a continued batch inherited from its predecessor.

    :param batch: The newly opened batch.
    :param carried: Paths whose old verdict was carried over.
    :param reset: Paths that must be inspected again, with the reason
      (``changed`` or ``replaced``).
    """

    batch: InspectionBatchInfo
    carried: list[str] = field(default_factory=list)
    reset: dict[str, str] = field(default_factory=dict)


# The publish idempotency key of a batch is remembered in ``meta`` under this
# prefix when the caller supplies one at batch creation.
_PUBLISH_KEY_META_PREFIX = "inspection_publish_key:"


def normalize_directory(directory: str) -> str:
    """Normalize and validate a batch's relative directory.

    The batch directory must be non-empty, relative and point at a directory
    (or at the whole index root, ``.``).
    """
    if not isinstance(directory, str) or not directory.strip():
        raise InspectionError("directory must be a non-empty relative path")
    normalized = directory.replace(os.sep, "/").strip().strip("/")
    if directory.startswith("/") or os.path.isabs(directory):
        raise InspectionError(f"directory must be relative, got {directory!r}")
    if normalized in ("", "."):
        return "."
    parts = [part for part in normalized.split("/") if part not in ("", ".")]
    if any(part == ".." for part in parts):
        raise InspectionError(f"directory must not escape the index root, got {directory!r}")
    return "/".join(parts)


def _in_scope(path: str, directory: str) -> bool:
    """Whether a relative entry path lies below *directory*."""
    if directory == ".":
        return True
    return path == directory or path.startswith(directory + "/")


def _scope_prefix(directory: str) -> str:
    return "" if directory == "." else directory + "/"


class InspectionController:
    """Inspection batches and reports bound to one store.

    Instances are lightweight and stateless: all durable state lives in the
    store's SQLite database and every operation is a single transaction, so
    concurrent readers and writers are serialized by the store itself.
    """

    def __init__(self, store: SnapshotStore) -> None:
        self._store = store

    # ------------------------------------------------------------------ batches

    def open_batch(
        self, directory: str, *, publish_key: str | None = None
    ) -> InspectionBatchInfo:
        """Open an inspection batch over *directory* and its sub-directories.

        The batch freezes the files currently in scope, including files in
        nested sub-directories. The returned batch is anchored at the current
        index sequence; later changes inside the scope mark it stale.

        :param directory: Relative directory (``.`` for the whole tree).
        :param publish_key: Optional idempotency key remembered for this
          batch's eventual publication, committed with the batch itself.
        :returns: Metadata of the new batch.
        """
        directory = normalize_directory(directory)
        now = time.time()
        with self._store._write_tx() as conn:  # noqa: SLF001 - same package collaboration
            entries = self._snapshot_entries(conn)
            prefix = _scope_prefix(directory)
            files: dict[str, DirEntry] = {}
            for path, entry in entries.items():
                if entry.entry_type != TYPE_FILE:
                    continue
                if directory != "." and not path.startswith(prefix):
                    # The scope directory itself is a container, not a file of
                    # its own inspection batch; only entries below it count.
                    continue
                files[path] = entry
            info = self._insert_batch(conn, directory, files, previous_batch=None, now=now)
            if publish_key is not None:
                if not str(publish_key):
                    raise InspectionError("publish_key must be a non-empty string")
                self._store._upsert_meta(  # noqa: SLF001
                    conn,
                    f"{_PUBLISH_KEY_META_PREFIX}{info.batch_id}",
                    str(publish_key),
                )
        return info

    def reopen_batch(self, batch_id: int) -> CarryOver:
        """Open a fresh batch that continues the work of a stale one.

        The new batch is anchored at the current index state. For each file in
        the new manifest, an existing verdict is carried over only when all of
        the following hold:

        * the file belonged to the old batch's manifest with the exact same
          size and modification time;
        * its path had no committed change since the old batch was created,
          including a deletion followed by a recreation.

        Replaced files (deleted and recreated under the same name), files
        modified and then restored to the identical attributes, and new files
        are left without a verdict; removed files are simply not listed. The
        original batch's manifest, verdicts and (if it was published) its
        report remain available unchanged.

        :param batch_id: Id of the batch to continue.
        :returns: The new batch and what was carried over / reset.
        """
        with self._store._write_tx() as conn:  # noqa: SLF001
            old = self._get_batch_row(conn, batch_id)
            entries = self._snapshot_entries(conn)
            prefix = _scope_prefix(old["directory"])
            old_files = self._batch_files(conn, batch_id)
            old_results = self._batch_results(conn, batch_id)
            changed = self._changed_paths(conn, old["directory"], old["anchor_seq"])
            now = time.time()
            new_files: dict[str, DirEntry] = {}
            for path, entry in entries.items():
                if entry.entry_type != TYPE_FILE:
                    continue
                if old["directory"] != "." and not path.startswith(prefix):
                    continue
                new_files[path] = entry
            carried: list[str] = []
            reset: dict[str, str] = {}
            to_write: list[tuple[str, str]] = []
            for path, entry in new_files.items():
                if path not in old_files:
                    continue
                wanted = (entry.size, entry.mtime_ns)
                had = (old_files[path].size, old_files[path].mtime_ns)
                if path in changed["paths"]:
                    reset[path] = "replaced" if path in changed["replaced"] else "changed"
                    continue
                if path not in old_results:
                    continue
                if wanted != had:
                    # Listed with fresh attributes but no committed change: the
                    # result belongs to the old attributes, not this file.
                    reset[path] = "changed"
                    continue
                carried.append(path)
                to_write.append((path, old_results[path]))
            info = self._insert_batch(
                conn,
                old["directory"],
                new_files,
                previous_batch=batch_id,
                now=now,
                seed_results=to_write,
            )
        return CarryOver(batch=info, carried=sorted(carried), reset=reset)

    def get_batch(self, batch_id: int) -> InspectionBatchInfo:
        """Return metadata for a batch (open or published)."""
        with self._store._read_tx() as conn:  # noqa: SLF001
            row = self._get_batch_row(conn, batch_id)
            report = conn.execute(
                "SELECT report_id FROM inspection_reports WHERE batch_id=?", (int(batch_id),)
            ).fetchone()
        return self._batch_info(row, int(report[0]) if report else None)

    def manifest(self, batch_id: int) -> BatchManifest:
        """Return the fixed manifest and current verdicts of a batch."""
        with self._store._read_tx() as conn:  # noqa: SLF001
            row = self._get_batch_row(conn, batch_id)
            files = self._batch_files(conn, batch_id)
            results = self._batch_results(conn, batch_id)
        return BatchManifest(
            batch_id=int(batch_id),
            directory=row["directory"],
            files=[InspectedFile(p, files[p].size, files[p].mtime_ns) for p in sorted(files)],
            results=results,
        )

    # ------------------------------------------------------------------ results

    def record_result(self, batch_id: int, path: str, result: str) -> None:
        """Record one textual verdict for a listed file.

        Recording the identical verdict again succeeds without changing
        anything. A different verdict for the same file raises
        :class:`InspectionConflict`, as does recording after publication.

        :param batch_id: The batch to record against.
        :param path: Relative path of a file in the batch manifest.
        :param result: The textual verdict.
        """
        if not isinstance(result, str):
            raise InspectionError("result must be a string")
        relative = normalize_directory(path)
        with self._store._write_tx() as conn:  # noqa: SLF001
            batch = self._get_batch_row(conn, batch_id)
            if batch["report_id"] is not None:
                raise InspectionAlreadyPublished(batch_id, int(batch["report_id"]))
            listed = conn.execute(
                "SELECT size, mtime_ns FROM inspection_files WHERE batch_id=? AND path=?",
                (int(batch_id), relative),
            ).fetchone()
            if listed is None:
                raise InspectionError(
                    f"{relative!r} is not part of inspection batch {batch_id}"
                )
            existing = conn.execute(
                "SELECT result, size, mtime_ns FROM inspection_results WHERE batch_id=? AND path=?",
                (int(batch_id), relative),
            ).fetchone()
            if existing is not None:
                if str(existing[0]) != result:
                    raise InspectionConflict(relative, str(existing[0]))
                if (int(existing[1]), int(existing[2])) == (int(listed[0]), int(listed[1])):
                    return
            conn.execute(
                "INSERT INTO inspection_results(batch_id, path, size, mtime_ns, result, updated_at) "
                "VALUES (?, ?, ?, ?, ?, ?) ON CONFLICT(batch_id, path) DO UPDATE SET "
                "result=excluded.result, size=excluded.size, mtime_ns=excluded.mtime_ns, "
                "updated_at=excluded.updated_at",
                (int(batch_id), relative, int(listed[0]), int(listed[1]), result, time.time()),
            )

    # ------------------------------------------------------------------ publish

    def publish(self, batch_id: int, publish_key: str | None = None) -> PublishStatus:
        """Publish a complete, immutable report for a batch.

        The batch must be fresh: no committed change since its creation may
        affect a file in scope or the scope's directory subtree. Every listed
        file must have a verdict. The report copies the manifest and results
        into report-owned tables inside one transaction, so nothing that
        happens later -- changes, reclamation, checkpoint or vacuum -- can
        alter it.

        Retrying with the same *publish_key* returns the originally created
        report id; a batch can be published exactly once.

        :param batch_id: The batch to publish.
        :param publish_key: Optional caller idempotency key. Defaults to a
          key derived from the batch id, so a retry of the same batch is
          idempotent even when the caller lost the first response.
        :raises BatchStale: when the batch scope changed since creation.
        :raises MissingResults: when a listed file has no verdict.
        """
        key = str(publish_key) if publish_key else self._default_publish_key(int(batch_id))
        if not key:
            raise InspectionError("publish_key must be a non-empty string")
        now = time.time()
        with self._store._write_tx() as conn:  # noqa: SLF001
            prior = conn.execute(
                "SELECT report_id, batch_id, directory, file_count, published_at "
                "FROM inspection_reports WHERE publish_key=?",
                (key,),
            ).fetchone()
            if prior is not None:
                if int(prior[1]) != int(batch_id):
                    raise InspectionConflict(
                        "publish-key",
                        f"already used by batch {prior[1]} as report {prior[0]}",
                    )
                return PublishStatus(
                    report_id=int(prior[0]),
                    batch_id=int(prior[1]),
                    directory=str(prior[2]),
                    file_count=int(prior[3]),
                    published_at=float(prior[4]),
                    duplicated=True,
                )
            batch = self._get_batch_row(conn, batch_id)
            report = conn.execute(
                "SELECT report_id, publish_key, directory, file_count, published_at "
                "FROM inspection_reports WHERE batch_id=?",
                (int(batch_id),),
            ).fetchone()
            if report is not None:
                # The batch has exactly one report. An explicit retry with the
                # same key (or with no key at all) resolves to it; a different
                # key is a caller error and must not create a second report.
                # (If the batch is also stale now, staleness is reported first
                # so the caller learns why the work cannot be reused.)
                if publish_key is not None and str(report[1]) != key:
                    self._raise_if_stale(conn, batch)
                    raise InspectionConflict(
                        "publish-key",
                        f"batch {batch_id} was published as report {report[0]} "
                        f"under publish key {report[1]!r}",
                    )
                return PublishStatus(
                    report_id=int(report[0]),
                    batch_id=int(batch_id),
                    directory=str(report[2]),
                    file_count=int(report[3]),
                    published_at=float(report[4]),
                    duplicated=True,
                )

            files = self._batch_files(conn, batch_id)
            results = self._batch_results(conn, batch_id)
            missing = sorted(path for path in files if path not in results)
            if missing:
                raise MissingResults(missing)
            self._raise_if_stale(conn, batch)

            cur = conn.execute(
                "INSERT INTO inspection_reports(batch_id, directory, publish_key, file_count, published_at) "
                "VALUES (?, ?, ?, ?, ?)",
                (int(batch_id), batch["directory"], key, len(files), now),
            )
            assert cur.lastrowid is not None
            report_id = int(cur.lastrowid)
            conn.executemany(
                "INSERT INTO inspection_report_files(report_id, path, size, mtime_ns, result) "
                "VALUES (?, ?, ?, ?, ?)",
                [
                    (report_id, path, files[path].size, files[path].mtime_ns, results[path])
                    for path in sorted(files)
                ],
            )
        return PublishStatus(
            report_id=report_id,
            batch_id=int(batch_id),
            directory=batch["directory"],
            file_count=len(files),
            published_at=now,
            duplicated=False,
        )

    def get_report(self, report_id: int) -> InspectionReport:
        """Return a published report by id (available after any later change)."""
        with self._store._read_tx() as conn:  # noqa: SLF001
            row = conn.execute(
                "SELECT report_id, batch_id, directory, publish_key, file_count, published_at "
                "FROM inspection_reports WHERE report_id=?",
                (int(report_id),),
            ).fetchone()
            if row is None:
                raise InspectionReportNotFound(report_id)
            files = conn.execute(
                "SELECT path, size, mtime_ns, result FROM inspection_report_files "
                "WHERE report_id=? ORDER BY path",
                (int(report_id),),
            ).fetchall()
        return InspectionReport(
            report_id=int(row[0]),
            batch_id=int(row[1]),
            directory=str(row[2]),
            publish_key=str(row[3]),
            file_count=int(row[4]),
            published_at=float(row[5]),
            files=[InspectedFile(r[0], int(r[1]), int(r[2])) for r in files],
            results={r[0]: str(r[3]) for r in files},
        )

    def list_reports(self) -> list[InspectionReport]:
        """Return every published report, oldest first."""
        with self._store._read_tx() as conn:  # noqa: SLF001
            ids = [
                int(r[0])
                for r in conn.execute(
                    "SELECT report_id FROM inspection_reports ORDER BY report_id"
                ).fetchall()
            ]
        return [self.get_report(report_id) for report_id in ids]

    def find_report(self, publish_key: str) -> PublishStatus | None:
        """Resolve a publication by its key, or ``None`` if never published."""
        with self._store._read_tx() as conn:  # noqa: SLF001
            row = conn.execute(
                "SELECT report_id, batch_id, directory, file_count, published_at "
                "FROM inspection_reports WHERE publish_key=?",
                (str(publish_key),),
            ).fetchone()
        if row is None:
            return None
        return PublishStatus(
            report_id=int(row[0]),
            batch_id=int(row[1]),
            directory=str(row[2]),
            file_count=int(row[3]),
            published_at=float(row[4]),
            duplicated=False,
        )

    def is_stale(self, batch_id: int) -> bool:
        """Whether committed changes since batch creation affect its scope."""
        with self._store._read_tx() as conn:  # noqa: SLF001
            batch = self._get_batch_row(conn, batch_id)
            changed = self._changed_paths(conn, batch["directory"], batch["anchor_seq"])
        return bool(changed["paths"])

    def stale_paths(self, batch_id: int) -> list[str]:
        """Return changed scoped paths that make a batch stale (up to 10)."""
        with self._store._read_tx() as conn:  # noqa: SLF001
            batch = self._get_batch_row(conn, batch_id)
            changed = self._changed_paths(conn, batch["directory"], batch["anchor_seq"])
        return sorted(changed["paths"])[:10]

    # ------------------------------------------------------------------ internals

    def _default_publish_key(self, batch_id: int) -> str:
        """Resolve the default idempotency key of a batch.

        :meth:`~watchdog.persistence.store.SnapshotStore.open_inspection_batch`
        can remember a caller-supplied key for the batch's eventual publication;
        otherwise the key is derived from the batch id, which is itself stable
        across retries.
        """
        meta_key = f"{_PUBLISH_KEY_META_PREFIX}{int(batch_id)}"
        with self._store._read_tx() as conn:  # noqa: SLF001
            row = conn.execute("SELECT value FROM meta WHERE key=?", (meta_key,)).fetchone()
        return str(row[0]) if row is not None and row[0] else f"batch:{int(batch_id)}"

    def remember_publish_key(self, batch_id: int, publish_key: str) -> None:
        """Persist the idempotency key a batch should use at publication.

        Normally supplied when the batch is opened; this entry point exists for
        callers that decide the key later. It cannot change a published batch.
        """
        if not publish_key:
            raise InspectionError("publish_key must be a non-empty string")
        with self._store._write_tx() as conn:  # noqa: SLF001
            batch = self._get_batch_row(conn, batch_id)
            if batch["report_id"] is not None:
                raise InspectionAlreadyPublished(batch_id, int(batch["report_id"]))
            self._store._upsert_meta(  # noqa: SLF001
                conn,
                f"{_PUBLISH_KEY_META_PREFIX}{int(batch_id)}",
                str(publish_key),
            )

    def _snapshot_entries(self, conn: sqlite3.Connection) -> dict[str, DirEntry]:
        """Read the current state inside the caller's transaction."""
        rows = conn.execute("SELECT path, entry_type, size, mtime_ns FROM entries").fetchall()
        return {row[0]: DirEntry.from_tuple(row) for row in rows}

    def _insert_batch(
        self,
        conn: sqlite3.Connection,
        directory: str,
        files: Mapping[str, DirEntry],
        *,
        previous_batch: int | None,
        now: float,
        seed_results: Iterable[tuple[str, str]] = (),
    ) -> InspectionBatchInfo:
        # The anchor must be a durable monotonic watermark, not
        # ``MAX(changes.seq)``: reclamation may have emptied the retained log
        # while the sequence allocator (and the per-path markers) stayed far
        # ahead. Using the allocator high-water keeps a batch opened right
        # after reclamation fresh instead of re-flagging all reclaimed history.
        baseline = int(conn.execute("SELECT COALESCE(MAX(seq), 0) FROM changes").fetchone()[0])
        for meta_key in ("change_seq_hwm", "state_generation"):
            row = conn.execute("SELECT value FROM meta WHERE key=?", (meta_key,)).fetchone()
            if row is not None:
                baseline = max(baseline, int(row[0] or 0))
        generation = baseline
        cur = conn.execute(
            "INSERT INTO inspection_batches(directory, anchor_seq, state_generation, previous_batch, created_at) "
            "VALUES (?, ?, ?, ?, ?)",
            (directory, baseline, generation, previous_batch, now),
        )
        assert cur.lastrowid is not None
        batch_id = int(cur.lastrowid)
        conn.executemany(
            "INSERT INTO inspection_files(batch_id, path, size, mtime_ns) VALUES (?, ?, ?, ?)",
            [
                (batch_id, path, files[path].size, files[path].mtime_ns)
                for path in sorted(files)
            ],
        )
        seeds = [(path, value) for path, value in seed_results]
        if seeds:
            conn.executemany(
                "INSERT INTO inspection_results(batch_id, path, size, mtime_ns, result, updated_at) "
                "VALUES (?, ?, ?, ?, ?, ?)",
                [
                    (batch_id, path, files[path].size, files[path].mtime_ns, value, now)
                    for path, value in seeds
                ],
            )
        return InspectionBatchInfo(
            batch_id=batch_id,
            directory=directory,
            anchor_seq=baseline,
            state_generation=generation,
            previous_batch=previous_batch,
            created_at=now,
        )

    def _batch_info(self, row: Mapping[str, Any], report_id: int | None) -> InspectionBatchInfo:
        return InspectionBatchInfo(
            batch_id=int(row["batch_id"]),
            directory=str(row["directory"]),
            anchor_seq=int(row["anchor_seq"]),
            state_generation=int(row["state_generation"]),
            previous_batch=None if row["previous_batch"] is None else int(row["previous_batch"]),
            created_at=float(row["created_at"]),
            published_report_id=report_id,
            status="published" if report_id is not None else "open",
        )

    @staticmethod
    def _get_batch_row(conn: sqlite3.Connection, batch_id: int) -> dict[str, Any]:
        row = conn.execute(
            "SELECT batch_id, directory, anchor_seq, state_generation, previous_batch, created_at "
            "FROM inspection_batches WHERE batch_id=?",
            (int(batch_id),),
        ).fetchone()
        if row is None:
            raise InspectionBatchNotFound(batch_id)
        report = conn.execute(
            "SELECT report_id FROM inspection_reports WHERE batch_id=?", (int(batch_id),)
        ).fetchone()
        return {
            "batch_id": int(row[0]),
            "directory": str(row[1]),
            "anchor_seq": int(row[2]),
            "state_generation": int(row[3]),
            "previous_batch": None if row[4] is None else int(row[4]),
            "created_at": float(row[5]),
            "report_id": None if report is None else int(report[0]),
        }

    @staticmethod
    def _batch_files(conn: sqlite3.Connection, batch_id: int) -> dict[str, InspectedFile]:
        rows = conn.execute(
            "SELECT path, size, mtime_ns FROM inspection_files WHERE batch_id=?",
            (int(batch_id),),
        ).fetchall()
        return {row[0]: InspectedFile(row[0], int(row[1]), int(row[2])) for row in rows}

    @staticmethod
    def _batch_results(conn: sqlite3.Connection, batch_id: int) -> dict[str, str]:
        rows = conn.execute(
            "SELECT path, result, size, mtime_ns FROM inspection_results WHERE batch_id=?",
            (int(batch_id),),
        ).fetchall()
        # Only verdicts bound to the listed attributes are meaningful.
        listed = {
            r[0]: (int(r[1]), int(r[2]))
            for r in conn.execute(
                "SELECT path, size, mtime_ns FROM inspection_files WHERE batch_id=?",
                (int(batch_id),),
            ).fetchall()
        }
        results: dict[str, str] = {}
        for path, result, size, mtime_ns in rows:
            if listed.get(path) == (int(size), int(mtime_ns)):
                results[path] = str(result)
        return results

    def _changed_paths(
        self,
        conn: sqlite3.Connection,
        directory: str,
        anchor_seq: int,
    ) -> dict[str, Any]:
        """Find committed scope changes newer than a batch anchor.

        The per-path marker table is the evidence: its ``generation`` is the
        sequence of the newest committed change of that path and survives
        change-log reclamation. ``delete_seq`` remembers the newest committed
        deletion, so a path that was deleted and then recreated also counts as
        changed (and as replaced).

        A change to any file below the batch directory makes the batch stale,
        and so does the removal or replacement of a directory below it (a
        removed subtree can change the file set). Plain directory metadata
        (creation of an empty sub-directory or a modification of a directory's
        own size/mtime) and every change outside the scope are ignored.
        """
        prefix = _scope_prefix(directory)
        rows = conn.execute(
            "SELECT path, generation, last_op, entry_type, delete_seq, delete_type "
            "FROM path_versions WHERE generation > ?",
            (int(anchor_seq),),
        ).fetchall()
        changed: dict[str, Any] = {"paths": set(), "replaced": set()}
        for path, _generation, last_op, entry_type, delete_seq, delete_type in rows:
            if not _in_scope(path, directory):
                continue
            deleted_since = delete_seq is not None and int(delete_seq) > int(anchor_seq)
            if path == directory:
                # The scope directory itself is a container, not a target of
                # its own batch. Only its removal or replacement by a file can
                # change what lies below it; its own metadata cannot.
                if str(entry_type) != TYPE_DIRECTORY or deleted_since:
                    changed["paths"].add(path)
                continue
            if str(entry_type) == TYPE_DIRECTORY:
                # Directory metadata (and creation of an empty sub-directory)
                # is not a file change. Removal or replacement of a directory
                # can drop listed files, so it does stale the batch.
                if deleted_since:
                    changed["paths"].add(path)
                continue
            changed["paths"].add(path)
            if deleted_since:
                changed["replaced"].add(path)
        return changed

    def _raise_if_stale(self, conn: sqlite3.Connection, batch: Mapping[str, Any]) -> None:
        changed = self._changed_paths(conn, batch["directory"], batch["anchor_seq"])
        if changed["paths"]:
            paths = sorted(changed["paths"])[:10]
            raise BatchStale(int(batch["batch_id"]), paths)


__all__ = [
    "BatchManifest",
    "BatchStale",
    "CarryOver",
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
    "PublishStatus",
    "normalize_directory",
]
