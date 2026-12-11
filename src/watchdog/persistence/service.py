""":mod:`watchdog.persistence.service`
:synopsis: HTTP index service with replication endpoints and switch control.

:class:`IndexService` wires a :class:`~watchdog.persistence.store.SnapshotStore`
and an optional :class:`~watchdog.persistence.watcher.PersistentDirectoryWatcher`
to a stdlib HTTP server. It exposes:

* the consumer API (named views, paged folded reads, durable acknowledgements,
  named snapshots and idempotent request-id writes);
* the replication protocol used by a standby's
  :class:`~watchdog.persistence.replication.Replicator`
  (``/repl/v1/bootstrap`` and ``/repl/v1/journal``);
* the switch control plane (``/control/switch-commit`` and
  ``/control/promote``) implementing an exact fenced cut-over boundary.

The service is process-isolated in the verification topology: the primary and
standby run as independent OS processes with their own SQLite files and their
own local mount paths of the same logical tree. The same class is used
in-process by the fast pytest cluster tests over real loopback sockets.
"""

from __future__ import annotations

import json
import logging
import os
import threading
import time
import uuid
from dataclasses import asdict, dataclass
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from typing import Any
from urllib.parse import parse_qs, urlparse

from watchdog.persistence.replication import IndexHttpClient
from watchdog.persistence.batch_hold import (
    BatchHoldConflict,
    BatchHoldNotFound,
    BatchHoldValidationError,
    BatchReturnConflict,
    batch_hold_to_dict,
)
from watchdog.persistence.inspection import (
    BatchStale,
    InspectionAlreadyPublished,
    InspectionBatchNotFound,
    InspectionConflict,
    InspectionError,
    InspectionReportNotFound,
    MissingResults,
)
from watchdog.persistence.store import (
    OP_CREATED,
    OP_DELETED,
    OP_MODIFIED,
    ROLE_ACTIVE,
    ROLE_RETIRED,
    ROLE_STANDBY,
    ChangeRecord,
    InvalidAcknowledgement,
    NodeFenced,
    PersistenceError,
    SnapshotNotFound,
    SnapshotStore,
    ViewHandle,
    ViewNotFound,
)
from watchdog.persistence.watcher import PersistentDirectoryWatcher

logger = logging.getLogger(__name__)

VALID_WRITE_OPERATIONS = {OP_CREATED, OP_MODIFIED, OP_DELETED}


class ServiceHttpError(RuntimeError):
    """An HTTP error with a concrete status and JSON payload."""

    def __init__(self, status: int, payload: dict[str, Any]) -> None:
        self.status = status
        self.payload = payload
        super().__init__(f"HTTP {status}: {payload}")


@dataclass(slots=True)
class ReaderSession:
    """A server-side folded-read session bound to one durable view."""

    session_id: str
    view: ViewHandle
    lock: threading.Lock


def record_to_dict(record: ChangeRecord) -> dict[str, Any]:
    """Serialize a :class:`ChangeRecord` to a JSON-friendly dict."""
    return {
        "seq": record.seq,
        "operation": record.operation,
        "path": record.path,
        "source": record.source,
        "entry": None
        if record.entry is None
        else {
            "path": record.entry.path,
            "entry_type": record.entry.entry_type,
            "size": record.entry.size,
            "mtime_ns": record.entry.mtime_ns,
        },
    }


def view_info_dict(info: Any) -> dict[str, Any]:
    return asdict(info)


class IndexService:
    """Thread-safe HTTP index node hosting one store and optionally a watcher."""

    def __init__(
        self,
        *,
        db_path: str,
        root: str,
        logical_root_id: str | None = None,
        node_id: str | None = None,
        role: str = ROLE_ACTIVE,
        host: str = "127.0.0.1",
        port: int = 0,
        poll_interval: float = 0.05,
        maintenance_interval: float | None = 0.7,
        vacuum_wal_bytes: int = 64 * 1024,
        enable_observer: bool = True,
        observer: Any | None = None,
        bootstrap: bool = True,
        store: SnapshotStore | None = None,
        request_timeout: float = 15.0,
        hold_dir: str | None = None,
    ) -> None:
        self.db_path = db_path
        self.root = os.path.abspath(root)
        self.host = host
        self.configured_port = int(port)
        self.poll_interval = float(poll_interval)
        self.maintenance_interval = maintenance_interval
        self.vacuum_wal_bytes = int(vacuum_wal_bytes)
        self.enable_observer = enable_observer
        self.bootstrap = bootstrap
        self.request_timeout = request_timeout
        self.hold_dir = hold_dir

        if store is not None:
            self.store = store
        else:
            db_parent = os.path.dirname(os.path.abspath(db_path))
            if db_parent:
                os.makedirs(db_parent, exist_ok=True)
            self.store = SnapshotStore(
                db_path,
                self.root,
                logical_root_id=logical_root_id,
                node_id=node_id,
            )
        # Durable role wins across restarts; the configured role only seeds a
        # freshly created database.
        persisted_role = self.store.init_cluster_role(role, epoch=0)
        self.role = persisted_role if persisted_role in {ROLE_ACTIVE, ROLE_STANDBY, ROLE_RETIRED} else role
        self._epoch = self.store.cluster_state()["epoch"]

        self.watcher: PersistentDirectoryWatcher | None = None
        if enable_observer:
            if observer is None:
                from watchdog.observers.polling import PollingObserver

                observer = PollingObserver(timeout=self.poll_interval)
            self.watcher = PersistentDirectoryWatcher(
                self.root,
                store=self.store,
                observer=observer,
                bootstrap=bootstrap,
                maintenance_interval=maintenance_interval,
                vacuum_wal_bytes=vacuum_wal_bytes,
                ingest_enabled=(self.role == ROLE_ACTIVE),
            )

        # Batch withhold/return interface. Construction runs crash-saga recovery
        # before the HTTP server and observer start accepting/recording events.
        self.batch_holds = self.store.batch_hold_controller(hold_dir)
        # Keep the service's controller as the store-shared instance even when
        # the store property would otherwise construct its own default.
        self.store._batch_hold_controller = self.batch_holds  # noqa: SLF001

        self._sessions: dict[str, ReaderSession] = {}
        self._sessions_lock = threading.Lock()
        self._httpd: ThreadingHTTPServer | None = None
        self._server_thread: threading.Thread | None = None
        self._started = False
        self._stop_event = threading.Event()
        self._post_promote_thread: threading.Thread | None = None

    # ------------------------------------------------------------------ lifecycle

    @property
    def actual_port(self) -> int:
        if self._httpd is None:
            return self.configured_port
        return int(self._httpd.server_address[1])

    @property
    def base_url(self) -> str:
        return f"http://{self.host}:{self.actual_port}"

    def client(self) -> IndexHttpClient:
        return IndexHttpClient(self.base_url, timeout=self.request_timeout)

    def start(self) -> IndexService:
        """Start the watcher (if any) and the HTTP server."""
        if self._started:
            return self
        self._stop_event.clear()
        if self.watcher is not None:
            self.watcher.start()
            # An active instance that restarts missed filesystem events while its
            # process was down (the polling/inotify observer is in-process). Run
            # one reconciliation in the background so reload/restart converges.
            if self.role == ROLE_ACTIVE and self.store.high_watermark() > 0:
                self._spawn_post_promote_reconcile()
        handler = _make_handler(self)

        class _IndexHTTPServer(ThreadingHTTPServer):
            # The default accept backlog (5) is too small for the burst of
            # short-lived local connections from readers, request clients and
            # the replicator during fault/restart windows.
            request_queue_size = 256
            daemon_threads = True

        self._httpd = _IndexHTTPServer((self.host, self.configured_port), handler)
        self._server_thread = threading.Thread(
            target=self._httpd.serve_forever,
            name=f"index-http-{self.role}-{self.actual_port}",
            daemon=True,
        )
        self._server_thread.start()
        self._started = True
        logger.info(
            "index service up role=%s logical=%s node=%s url=%s",
            self.role,
            self.store.logical_root_id,
            self.store.node_id,
            self.base_url,
        )
        return self

    def stop(self) -> None:
        """Stop HTTP, watcher/background threads and close the store."""
        if not self._started and self._httpd is None:
            # Still allow cleanup of a constructed-but-unstarted service.
            if self.watcher is not None:
                self.watcher.close()
            else:
                self.store.close()
            return
        self._stop_event.set()
        if self._httpd is not None:
            try:
                self._httpd.shutdown()
            except Exception:
                logger.debug("http shutdown error", exc_info=True)
            self._httpd.server_close()
            self._httpd = None
        if self._server_thread is not None:
            self._server_thread.join(timeout=5)
            self._server_thread = None
        if self.watcher is not None:
            self.watcher.close()
        else:
            self.store.close()
        self._started = False

    def serve_forever(self) -> None:
        """Block until :meth:`stop` is called (used by the node CLI)."""
        try:
            while not self._stop_event.wait(0.5):
                pass
        except KeyboardInterrupt:
            pass
        finally:
            self.stop()

    # ------------------------------------------------------------------ role gates

    def _require_active(self) -> None:
        if self.role != ROLE_ACTIVE or self.store.is_write_fenced():
            raise ServiceHttpError(
                503,
                {
                    "error": "node_not_active",
                    "role": self.role,
                    "retryable": True,
                    "message": "this instance is not the active writer; retry against the promoted instance",
                },
            )

    def switch_commit(self, switch_id: str, epoch: int) -> dict[str, Any]:
        """Fence this node and commit the final replicated switch boundary."""
        if self.role != ROLE_ACTIVE:
            raise ServiceHttpError(
                409,
                {"error": "not_active", "role": self.role, "retryable": True},
            )
        # Flip the in-store fence before the boundary transaction so a racing
        # ordinary commit cannot land after switch_commit.
        self.store.mark_write_fence()
        position = self.store.commit_switch(switch_id, epoch)
        self._epoch = epoch
        self.role = ROLE_RETIRED
        if self.watcher is not None:
            self.watcher.ingest_enabled = False
        return {
            "switch_id": switch_id,
            "epoch": epoch,
            "position": position,
            "role": self.role,
            "node_id": self.store.node_id,
            "logical_root_id": self.store.logical_root_id,
        }

    def promote(self, switch_id: str, epoch: int, min_position: int) -> dict[str, Any]:
        """Promote this standby after verifying it applied the boundary position."""
        applied = self.store.applied_position()
        if applied < int(min_position):
            raise ServiceHttpError(
                409,
                {
                    "error": "not_caught_up",
                    "applied_position": applied,
                    "min_position": int(min_position),
                    "lag": int(min_position) - applied,
                    "retryable": True,
                },
            )
        end = self.store.promote_node(switch_id, epoch)
        self._epoch = epoch
        self.role = ROLE_ACTIVE
        if self.watcher is not None:
            self.watcher.ingest_enabled = True
        # Close the cut-over gap: scan the local mount of the same logical tree
        # and append any state the old active's polling observer had not recorded.
        self._spawn_post_promote_reconcile()
        return {
            "switch_id": switch_id,
            "epoch": epoch,
            "role": self.role,
            "position": end,
            "applied_position": applied,
            "node_id": self.store.node_id,
            "logical_root_id": self.store.logical_root_id,
        }

    def retire(self) -> dict[str, Any]:
        self.store.mark_write_fence()
        self.role = ROLE_RETIRED
        if self.watcher is not None:
            self.watcher.ingest_enabled = False
        return {"role": self.role, "fenced": True}

    def _spawn_post_promote_reconcile(self) -> None:
        if self.watcher is None:
            return

        def _run() -> None:
            try:
                result = self.watcher.reconcile_now()
                logger.info(
                    "post-promote reconcile rounds=%d appended=%d converged=%s",
                    result.rounds,
                    result.change_count,
                    result.converged,
                )
            except Exception:
                logger.exception("post-promote reconciliation failed")

        thread = threading.Thread(target=_run, name="post-promote-reconcile", daemon=True)
        self._post_promote_thread = thread
        thread.start()

    def wait_post_promote_reconcile(self, timeout: float = 15.0) -> None:
        if self._post_promote_thread is not None:
            self._post_promote_thread.join(timeout=timeout)

    # ------------------------------------------------------------------ sessions

    def open_reader_session(self, view_name: str) -> ReaderSession:
        handle = self.store.open_view(view_name)
        session = ReaderSession(session_id=uuid.uuid4().hex, view=handle, lock=threading.Lock())
        with self._sessions_lock:
            self._sessions[session.session_id] = session
        return session

    def get_reader_session(self, session_id: str) -> ReaderSession:
        with self._sessions_lock:
            session = self._sessions.get(session_id)
        if session is None:
            raise ServiceHttpError(404, {"error": "unknown_reader_session", "session_id": session_id})
        return session

    def close_reader_session(self, session_id: str) -> None:
        with self._sessions_lock:
            self._sessions.pop(session_id, None)

    # ------------------------------------------------------------------ status

    def status_payload(self) -> dict[str, Any]:
        cluster = self.store.cluster_state()
        with self._sessions_lock:
            sessions = len(self._sessions)
        return {
            "ok": True,
            "service": "watchdog-persistence-index",
            "role": self.role,
            "persisted_role": cluster["role"],
            "epoch": cluster["epoch"],
            "switch_id": cluster["switch_id"],
            "last_switch_id": cluster["last_switch_id"],
            "last_switch_position": cluster["last_switch_position"],
            "fenced": self.store.is_write_fenced(),
            "node_id": self.store.node_id,
            "logical_root_id": self.store.logical_root_id,
            "root": self.root,
            "change_watermark": self.store.high_watermark(),
            "journal_end": self.store.journal_end(),
            "applied_position": self.store.applied_position(),
            "bootstrapped": self.store.is_bootstrapped(),
            "replication_lag": self.store.replication_lag(),
            "reader_sessions": sessions,
            "views": len(self.store.list_views()),
            "time": time.time(),
            "pid": os.getpid(),
        }

    # ------------------------------------------------------------------ API actions

    def create_view_payload(self, name: str) -> dict[str, Any]:
        self._require_active()
        try:
            self.store.create_view(name)
        except PersistenceError as exc:
            if "already exists" in str(exc):
                raise ServiceHttpError(
                    409, {"error": "view_exists", "exists": True, "name": name}
                ) from exc
            raise
        return view_info_dict(self.store.get_view(name))

    def ack_payload(self, name: str, seq: int) -> dict[str, Any]:
        self._require_active()
        self.store.ack_view(name, seq)
        return {"name": name, "ack_seq": seq}

    def write_payload(self, body: dict[str, Any]) -> dict[str, Any]:
        self._require_active()
        request_id = body.get("request_id")
        operation = body.get("operation")
        path = body.get("path")
        if not isinstance(request_id, str) or not request_id:
            raise ServiceHttpError(400, {"error": "request_id required"})
        if operation not in VALID_WRITE_OPERATIONS:
            raise ServiceHttpError(
                400, {"error": f"operation must be one of {sorted(VALID_WRITE_OPERATIONS)}"}
            )
        if not isinstance(path, str) or not path or path == ".":
            raise ServiceHttpError(400, {"error": "path required and must be relative"})
        entry = None
        entry_body = body.get("entry")
        if operation != OP_DELETED:
            if not isinstance(entry_body, dict):
                raise ServiceHttpError(400, {"error": "entry {entry_type,size,mtime_ns} required"})
            from watchdog.persistence.scanner import DirEntry

            try:
                entry = DirEntry(
                    path=path,
                    entry_type=str(entry_body["entry_type"]),
                    size=int(entry_body["size"]),
                    mtime_ns=int(entry_body["mtime_ns"]),
                )
            except (KeyError, TypeError, ValueError) as exc:
                raise ServiceHttpError(400, {"error": f"invalid entry: {exc}"}) from exc
        result = self.store.submit_request_write(
            request_id,
            operation,
            path,
            entry,
            source=str(body.get("source") or "request"),
            entry_type=(str(entry_body["entry_type"]) if operation == OP_DELETED and entry_body else None),
        )
        return {
            "request_id": result.request_id,
            "status": "committed",
            "duplicated": result.duplicated,
            "seq": result.seq,
            "operation": result.operation,
            "path": result.path,
            "position": result.position,
            "record": record_to_dict(result.record) if result.record is not None else None,
        }

    def request_payload(self, request_id: str) -> dict[str, Any]:
        verdict = self.store.get_committed_request(request_id)
        if verdict is not None:
            return {"request_id": request_id, "committed": True, **verdict}
        # Batch withhold/return request numbers live in the dedicated hold
        # request table but are queryable through the same request namespace.
        hold_verdict = self.batch_holds.get_request(request_id)
        if hold_verdict is not None:
            return {"request_id": request_id, "committed": hold_verdict.status == "committed",
                    "kind": "batch_hold", **hold_verdict.to_dict()}
        raise ServiceHttpError(404, {"error": "unknown_request", "request_id": request_id})

    def create_snapshot_payload(self, name: str | None) -> dict[str, Any]:
        self._require_active()
        try:
            info = self.store.create_snapshot(name)
        except PersistenceError as exc:
            if "already exists" in str(exc):
                raise ServiceHttpError(409, {"error": "snapshot_exists", "exists": True, "name": name}) from exc
            raise
        return asdict(info)

    def list_snapshots_payload(self) -> list[dict[str, Any]]:
        return [asdict(info) for info in self.store.list_snapshots()]

    def maintenance_payload(self, action: str) -> dict[str, Any]:
        if action == "gc":
            return {"action": action, "deleted": self.store.garbage_collect()}
        if action == "checkpoint":
            busy, frames = self.store.checkpoint()
            return {"action": action, "busy": busy, "log_frames": frames}
        if action == "vacuum":
            self.store.vacuum()
            busy, frames = self.store.checkpoint()
            return {"action": action, "busy": busy, "log_frames": frames}
        raise ServiceHttpError(400, {"error": f"unknown maintenance action {action!r}"})

    # ------------------------------------------------------------------ inspection

    def open_inspection_batch_payload(
        self, directory: str, publish_key: str | None
    ) -> dict[str, Any]:
        self._require_active()
        batch = self.store.open_inspection_batch(directory, publish_key=publish_key)
        manifest = self.store.inspection_manifest(batch.batch_id)
        return {
            **asdict(batch),
            "files": [asdict(file) for file in manifest.files],
            "pending": manifest.pending,
        }

    def inspection_manifest_payload(self, batch_id: int) -> dict[str, Any]:
        batch = self.store.get_inspection_batch(batch_id)
        manifest = self.store.inspection_manifest(batch_id)
        return {
            "batch": asdict(batch),
            "files": [asdict(file) for file in manifest.files],
            "results": manifest.results,
            "pending": manifest.pending,
            "stale": self.store.inspection.is_stale(batch_id),
        }

    def record_inspection_result_payload(self, body: dict[str, Any]) -> dict[str, Any]:
        self._require_active()
        batch_id = body.get("batch_id")
        path = body.get("path")
        result = body.get("result")
        if not isinstance(batch_id, int):
            raise ServiceHttpError(400, {"error": "batch_id (integer) required"})
        if not isinstance(path, str) or not path:
            raise ServiceHttpError(400, {"error": "path required"})
        if not isinstance(result, str):
            raise ServiceHttpError(400, {"error": "result (string) required"})
        self.store.record_inspection_result(batch_id, path, result)
        manifest = self.store.inspection_manifest(batch_id)
        return {
            "batch_id": batch_id,
            "path": path,
            "recorded": True,
            "pending": manifest.pending,
        }

    def publish_inspection_report_payload(self, body: dict[str, Any]) -> dict[str, Any]:
        self._require_active()
        batch_id = body.get("batch_id")
        if not isinstance(batch_id, int):
            raise ServiceHttpError(400, {"error": "batch_id (integer) required"})
        publish_key = body.get("publish_key")
        status = self.store.publish_inspection_report(
            batch_id, publish_key if isinstance(publish_key, str) and publish_key else None
        )
        return {
            "report_id": status.report_id,
            "batch_id": status.batch_id,
            "directory": status.directory,
            "file_count": status.file_count,
            "published_at": status.published_at,
            "duplicated": status.duplicated,
        }

    def inspection_report_payload(self, report_id: int) -> dict[str, Any]:
        report = self.store.get_inspection_report(report_id)
        return {
            "report_id": report.report_id,
            "batch_id": report.batch_id,
            "directory": report.directory,
            "publish_key": report.publish_key,
            "file_count": report.file_count,
            "published_at": report.published_at,
            "files": [asdict(file) for file in report.files],
            "results": report.results,
        }

    def reopen_inspection_batch_payload(self, body: dict[str, Any]) -> dict[str, Any]:
        self._require_active()
        batch_id = body.get("batch_id")
        if not isinstance(batch_id, int):
            raise ServiceHttpError(400, {"error": "batch_id (integer) required"})
        outcome = self.store.reopen_inspection_batch(batch_id)
        return {
            "batch": asdict(outcome.batch),
            "carried": outcome.carried,
            "reset": outcome.reset,
        }

    # ------------------------------------------------------------------ batch hold

    def withhold_batch_payload(self, body: dict[str, Any]) -> dict[str, Any]:
        self._require_active()
        request_id = body.get("request_id") or body.get("request")
        paths = body.get("paths")
        if paths is None:
            paths = body.get("files") or body.get("path")
        if not isinstance(request_id, str) or not request_id:
            raise ServiceHttpError(400, {"error": "request_id required"})
        if isinstance(paths, str):
            paths = [paths]
        if not isinstance(paths, list) or not paths:
            raise ServiceHttpError(400, {"error": "paths (non-empty list of relative paths) required"})
        batch = self.batch_holds.withhold(paths, request_id)
        return batch_hold_to_dict(batch)

    def return_batch_payload(self, batch_id: int | str, body: dict[str, Any]) -> dict[str, Any]:
        self._require_active()
        request_id = body.get("request_id") or body.get("request")
        if not isinstance(request_id, str) or not request_id:
            raise ServiceHttpError(400, {"error": "request_id required"})
        batch = self.batch_holds.return_batch(batch_id, request_id)
        return batch_hold_to_dict(batch)

    def batch_hold_payload(self, batch_id: int | str) -> dict[str, Any]:
        return batch_hold_to_dict(self.batch_holds.get_batch(batch_id))

    def hold_request_payload(self, request_id: str) -> dict[str, Any]:
        verdict = self.batch_holds.get_request(request_id)
        if verdict is None:
            raise ServiceHttpError(404, {"error": "hold_request_not_found", "request_id": request_id})
        return verdict.to_dict()

    def list_batch_holds_payload(self) -> list[dict[str, Any]]:
        return [batch_hold_to_dict(batch) for batch in self.batch_holds.list_batches()]

    # Direct Python action surface (no HTTP body dict) for in-process callers.
    def withhold_files(self, paths: list[str] | tuple[str, ...], request_id: str) -> dict[str, Any]:
        """Withhold a batch of files; returns the serialized :class:`BatchHold`."""
        self._require_active()
        return batch_hold_to_dict(self.batch_holds.withhold(paths, request_id))

    def hold_files(self, paths: list[str] | tuple[str, ...], request_id: str) -> dict[str, Any]:
        return self.withhold_files(paths, request_id)

    def withdraw_files(self, paths: list[str] | tuple[str, ...], request_id: str) -> dict[str, Any]:
        return self.withhold_files(paths, request_id)

    def return_held_files(self, batch_id: int | str, request_id: str) -> dict[str, Any]:
        """Return a held batch; returns the serialized :class:`BatchHold`."""
        self._require_active()
        return batch_hold_to_dict(self.batch_holds.return_batch(batch_id, request_id))

    def return_files(self, batch_id: int | str, request_id: str) -> dict[str, Any]:
        return self.return_held_files(batch_id, request_id)

    def get_batch_hold(self, batch_id: int | str) -> dict[str, Any]:
        return self.batch_hold_payload(batch_id)


# ---------------------------------------------------------------------- HTTP handler


def _make_handler(service: IndexService) -> type[BaseHTTPRequestHandler]:
    class _IndexHandler(BaseHTTPRequestHandler):
        server_version = "WatchdogPersistenceIndex/2"
        protocol_version = "HTTP/1.1"

        def log_message(self, fmt: str, *args: Any) -> None:
            logger.debug("%s - %s", self.address_string(), fmt % args)

        # ------------------------------------------------------------ helpers

        def _send_json(self, status: int, payload: Any) -> None:
            body = json.dumps(payload, separators=(",", ":")).encode("utf-8")
            self.send_response(status)
            self.send_header("Content-Type", "application/json; charset=utf-8")
            self.send_header("Content-Length", str(len(body)))
            self.send_header("Cache-Control", "no-store")
            self.end_headers()
            self.wfile.write(body)

        def _read_json(self) -> dict[str, Any]:
            length = int(self.headers.get("Content-Length", 0) or 0)
            if length <= 0:
                return {}
            if length > 2 * 1024 * 1024:
                raise ServiceHttpError(413, {"error": "request body too large"})
            raw = self.rfile.read(length)
            try:
                parsed = json.loads(raw.decode("utf-8"))
            except (UnicodeDecodeError, json.JSONDecodeError) as exc:
                raise ServiceHttpError(400, {"error": f"invalid JSON: {exc}"}) from exc
            if not isinstance(parsed, dict):
                raise ServiceHttpError(400, {"error": "JSON body must be an object"})
            return parsed

        def _dispatch(self, method: str) -> None:
            parsed = urlparse(self.path)
            path = parsed.path
            query = parse_qs(parsed.query)
            try:
                payload = self._route(method, path, query)
                self._send_json(200, payload)
            except ServiceHttpError as exc:
                self._send_json(exc.status, exc.payload)
            except ViewNotFound as exc:
                self._send_json(404, {"error": "view_not_found", "name": str(exc)})
            except SnapshotNotFound as exc:
                self._send_json(404, {"error": "snapshot_not_found", "name": str(exc)})
            except InvalidAcknowledgement as exc:
                self._send_json(400, {"error": "invalid_acknowledgement", "message": str(exc)})
            except NodeFenced as exc:
                self._send_json(
                    503,
                    {"error": "node_fenced", "retryable": True, "message": str(exc)},
                )
            # Batch hold exceptions are PersistenceError subclasses, so their
            # specific mappings must precede the generic PersistenceError clause.
            except BatchReturnConflict as exc:
                self._send_json(
                    409,
                    {
                        "error": "batch_return_conflict",
                        "batch_id": exc.batch_id,
                        "conflicts": [item.to_dict() for item in exc.conflicts],
                        "retryable": False,
                        "message": str(exc),
                    },
                )
            except BatchHoldNotFound as exc:
                self._send_json(
                    404, {"error": "batch_hold_not_found", "batch_id": str(exc.batch_id)}
                )
            except BatchHoldValidationError as exc:
                self._send_json(
                    400,
                    {
                        "error": "batch_hold_validation",
                        "path": exc.path,
                        "message": str(exc),
                    },
                )
            except BatchHoldConflict as exc:
                self._send_json(
                    409,
                    {"error": "batch_hold_conflict", "message": str(exc), "retryable": False},
                )
            except PersistenceError as exc:
                logger.exception("persistence error handling %s %s", method, path)
                self._send_json(500, {"error": "persistence_error", "message": str(exc)})
            except InspectionBatchNotFound as exc:
                self._send_json(404, {"error": "inspection_batch_not_found", "batch_id": str(exc)})
            except InspectionReportNotFound as exc:
                self._send_json(404, {"error": "inspection_report_not_found", "report_id": str(exc)})
            except BatchStale as exc:
                self._send_json(
                    409,
                    {
                        "error": "batch_stale",
                        "batch_id": exc.batch_id,
                        "paths": exc.paths,
                        "retryable": False,
                        "message": str(exc),
                    },
                )
            except MissingResults as exc:
                self._send_json(
                    409,
                    {
                        "error": "missing_results",
                        "paths": exc.paths,
                        "retryable": False,
                        "message": str(exc),
                    },
                )
            except InspectionConflict as exc:
                self._send_json(
                    409,
                    {"error": "inspection_conflict", "message": str(exc), "retryable": False},
                )
            except InspectionAlreadyPublished as exc:
                self._send_json(
                    409,
                    {
                        "error": "already_published",
                        "batch_id": exc.batch_id,
                        "report_id": exc.report_id,
                        "retryable": False,
                        "message": str(exc),
                    },
                )
            except InspectionError as exc:
                self._send_json(
                    400, {"error": "inspection_error", "message": str(exc)}
                )
            except Exception as exc:
                logger.exception("unhandled error handling %s %s", method, path)
                self._send_json(500, {"error": "internal", "message": f"{type(exc).__name__}: {exc}"})

        def _route(self, method: str, path: str, query: dict[str, list[str]]) -> Any:
            svc = service

            if path == "/health" and method == "GET":
                return svc.status_payload()

            if path == "/control/status" and method == "GET":
                return svc.status_payload()

            if path == "/control/switch-commit" and method == "POST":
                body = self._read_json()
                epoch = int(body.get("epoch") or svc._epoch + 1)  # noqa: SLF001
                return svc.switch_commit(str(body.get("switch_id") or f"sw-{uuid.uuid4().hex[:12]}"), epoch)

            if path == "/control/promote" and method == "POST":
                body = self._read_json()
                return svc.promote(
                    str(body.get("switch_id") or ""),
                    int(body.get("epoch") or 1),
                    int(body.get("min_position") or 0),
                )

            if path == "/control/retire" and method == "POST":
                return svc.retire()

            if path == "/control/maintenance" and method == "POST":
                body = self._read_json()
                return svc.maintenance_payload(str(body.get("action") or "checkpoint"))

            # ------------------------------------------------- replication protocol
            if path == "/repl/v1/identity" and method == "GET":
                return {
                    "logical_root_id": svc.store.logical_root_id,
                    "node_id": svc.store.node_id,
                    "role": svc.role,
                    "epoch": svc._epoch,  # noqa: SLF001
                    "journal_end": svc.store.journal_end(),
                    "change_watermark": svc.store.high_watermark(),
                }

            if path == "/repl/v1/bootstrap" and method == "GET":
                return svc.store.bootstrap_dump()

            if path == "/repl/v1/journal" and method == "GET":
                after = int(query.get("after", ["0"])[0])
                limit = min(1000, max(1, int(query.get("limit", ["500"])[0])))
                events = svc.store.journal_events_after(after, limit)
                return {
                    "events": events,
                    "end_position": events[-1]["position"] if events else after,
                }

            # ------------------------------------------------- consumer API
            if path == "/v1/views" and method == "GET":
                return [view_info_dict(info) for info in svc.store.list_views()]

            if path == "/v1/views" and method == "POST":
                body = self._read_json()
                name = body.get("name")
                if not isinstance(name, str) or not name:
                    raise ServiceHttpError(400, {"error": "view name required"})
                return svc.create_view_payload(name)

            if path.startswith("/v1/views/") and method == "GET":
                name = path[len("/v1/views/") :]
                if "/" in name:
                    raise ServiceHttpError(404, {"error": "not_found"})
                return view_info_dict(svc.store.get_view(name))

            if path.startswith("/v1/views/") and path.endswith("/ack") and method == "POST":
                name = path[len("/v1/views/") : -len("/ack")]
                body = self._read_json()
                return svc.ack_payload(name, int(body.get("seq", -1)))

            if path == "/v1/reader-sessions" and method == "POST":
                body = self._read_json()
                view_name = body.get("view")
                if not isinstance(view_name, str):
                    raise ServiceHttpError(400, {"error": "view name required"})
                session = svc.open_reader_session(view_name)
                info = session.view._info  # noqa: SLF001
                return {
                    "session_id": session.session_id,
                    "view": info.name,
                    "view_id": info.view_id,
                    "snapshot_id": info.snapshot_id,
                    "ack_seq": info.ack_seq,
                }

            if path.startswith("/v1/reader-sessions/") and path.endswith("/read") and method == "POST":
                sid = path[len("/v1/reader-sessions/") : -len("/read")]
                body = self._read_json()
                session = svc.get_reader_session(sid)
                with session.lock:
                    limit = body.get("limit")
                    records = session.view.read_changes(
                        None if limit is None else int(limit)
                    )
                    through = session.view._read_cursor  # noqa: SLF001
                return {
                    "records": [record_to_dict(r) for r in records],
                    "through_seq": through if through is not None else 0,
                }

            if path.startswith("/v1/reader-sessions/") and method == "DELETE":
                sid = path[len("/v1/reader-sessions/") :]
                svc.close_reader_session(sid)
                return {"closed": sid}

            if path == "/v1/snapshots" and method == "GET":
                return svc.list_snapshots_payload()

            if path == "/v1/snapshots" and method == "POST":
                body = self._read_json()
                name = body.get("name")
                return svc.create_snapshot_payload(name if isinstance(name, str) else None)

            if path == "/v1/entries" and method == "GET":
                return {
                    path: {"entry_type": e.entry_type, "size": e.size, "mtime_ns": e.mtime_ns}
                    for path, e in svc.store.current_entries().items()
                }

            # ------------------------------------------------- inspection API
            if path == "/v1/inspections" and method == "POST":
                body = self._read_json()
                directory = body.get("directory")
                if not isinstance(directory, str) or not directory:
                    raise ServiceHttpError(400, {"error": "directory required"})
                publish_key = body.get("publish_key")
                return svc.open_inspection_batch_payload(
                    directory,
                    publish_key if isinstance(publish_key, str) and publish_key else None,
                )

            if path.startswith("/v1/inspections/") and path.endswith("/manifest") and method == "GET":
                batch_id = int(path[len("/v1/inspections/") : -len("/manifest")])
                return svc.inspection_manifest_payload(batch_id)

            if path.startswith("/v1/inspections/") and path.endswith("/results") and method == "POST":
                body = self._read_json()
                return svc.record_inspection_result_payload(body)

            if path.startswith("/v1/inspections/") and path.endswith("/publish") and method == "POST":
                body = self._read_json()
                return svc.publish_inspection_report_payload(body)

            if path.startswith("/v1/inspections/") and path.endswith("/reopen") and method == "POST":
                body = self._read_json()
                return svc.reopen_inspection_batch_payload(body)

            if path.startswith("/v1/reports/") and method == "GET":
                report_id = int(path[len("/v1/reports/") :])
                return svc.inspection_report_payload(report_id)

            # ------------------------------------------------- batch hold/return API
            if path in ("/v1/batch-holds", "/v1/holds", "/v1/batch-hold") and method == "POST":
                return svc.withhold_batch_payload(self._read_json())

            if path in ("/v1/batch-holds", "/v1/holds") and method == "GET":
                return svc.list_batch_holds_payload()

            if path in ("/v1/batches/hold", "/v1/withhold-batch", "/v1/withhold") and method == "POST":
                return svc.withhold_batch_payload(self._read_json())

            if path in ("/v1/return-batch", "/v1/return") and method == "POST":
                body = self._read_json()
                batch_id = body.get("batch_id") or body.get("batch") or body.get("batch_hold_id")
                if batch_id is None:
                    raise ServiceHttpError(400, {"error": "batch_id required"})
                return svc.return_batch_payload(batch_id, body)

            return_prefixes = (
                "/v1/batch-holds/",
                "/v1/batch-hold/",
                "/v1/holds/",
                "/v1/batches/",
            )
            for prefix in return_prefixes:
                if path.startswith(prefix) and path.endswith("/return") and method == "POST":
                    raw_id = path[len(prefix) : -len("/return")]
                    return svc.return_batch_payload(raw_id, self._read_json())

            get_prefixes = (
                "/v1/batch-holds/",
                "/v1/batch-hold/",
                "/v1/holds/",
                "/v1/batches/",
            )
            for prefix in get_prefixes:
                if path.startswith(prefix) and method == "GET":
                    raw_id = path[len(prefix) :]
                    if "/" in raw_id:
                        raise ServiceHttpError(404, {"error": "not_found"})
                    return svc.batch_hold_payload(raw_id)

            if path.startswith("/v1/hold-requests/") and method == "GET":
                request_id = path[len("/v1/hold-requests/") :]
                if "/" in request_id:
                    raise ServiceHttpError(404, {"error": "not_found"})
                return svc.hold_request_payload(request_id)

            if path.startswith("/v1/batch-requests/") and method == "GET":
                request_id = path[len("/v1/batch-requests/") :]
                if "/" in request_id:
                    raise ServiceHttpError(404, {"error": "not_found"})
                return svc.hold_request_payload(request_id)

            if path == "/v1/writes" and method == "POST":
                return svc.write_payload(self._read_json())

            if path.startswith("/v1/requests/") and method == "GET":
                request_id = path[len("/v1/requests/") :]
                return svc.request_payload(request_id)

            if path == "/" and method == "GET":
                return {
                    "service": "watchdog-persistence-index",
                    "endpoints": [
                        "/health",
                        "/control/status",
                        "/control/switch-commit",
                        "/control/promote",
                        "/control/retire",
                        "/control/maintenance",
                        "/repl/v1/identity",
                        "/repl/v1/bootstrap",
                        "/repl/v1/journal",
                        "/v1/views",
                        "/v1/reader-sessions",
                        "/v1/snapshots",
                        "/v1/entries",
                        "/v1/inspections",
                        "/v1/inspections/{batch_id}/manifest",
                        "/v1/inspections/{batch_id}/results",
                        "/v1/inspections/{batch_id}/publish",
                        "/v1/inspections/{batch_id}/reopen",
                        "/v1/reports/{report_id}",
                        "/v1/batch-holds",
                        "/v1/batch-holds/{batch_id}",
                        "/v1/batch-holds/{batch_id}/return",
                        "/v1/hold-requests/{request_id}",
                        "/v1/writes",
                        "/v1/requests/{request_id}",
                    ],
                }

            raise ServiceHttpError(404, {"error": "not_found", "path": path, "method": method})

        def do_GET(self) -> None:
            self._dispatch("GET")

        def do_POST(self) -> None:
            self._dispatch("POST")

        def do_DELETE(self) -> None:
            self._dispatch("DELETE")

    return _IndexHandler
