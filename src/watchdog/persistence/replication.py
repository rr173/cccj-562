""":mod:`watchdog.persistence.replication`
:synopsis: Logical replication client and pull-based standby applier.

The primary instance exposes its gapless commit journal over a small JSON
HTTP protocol (see :mod:`watchdog.persistence.service`). A standby runs a
:class:`Replicator` that:

1. downloads one consistent full bootstrap dump the first time it starts;
2. pulls journal events after its durable ``repl_applied_position`` marker;
3. applies every event through :class:`SnapshotStore`'s idempotent apply path,
   committing the event data, its journal row and the marker in one transaction.

The marker and the applied data share a SQLite transaction, and every apply is
idempotent, so killing the replicator process, losing an acknowledgement, or
tearing a WAL tail can never duplicate a logical change on the standby or skip
a committed primary change: restart simply resumes from the marker and
re-applies.

The transport is intentionally a plain HTTP/JSON protocol so the two index
instances can run in separate containers (or, in the local verification
harness, as independent processes with distinct mount aliases).
"""

from __future__ import annotations

import json
import logging
import threading
import time
import urllib.error
import urllib.request
from collections.abc import Callable
from dataclasses import dataclass
from typing import TYPE_CHECKING, Any

from watchdog.persistence.store import SnapshotStore

if TYPE_CHECKING:
    from collections.abc import Mapping

logger = logging.getLogger(__name__)


class TransportError(RuntimeError):
    """A request to a node could not be completed at the transport level."""


class HttpError(TransportError):
    """A node answered with a non-2xx status."""

    def __init__(self, status: int, payload: Any, url: str) -> None:
        self.status = status
        self.payload = payload
        self.url = url
        message = payload.get("error") if isinstance(payload, dict) else payload
        super().__init__(f"HTTP {status} for {url}: {message!r}")

    @property
    def retryable(self) -> bool:
        """Whether the caller may safely retry (typically a fenced/standby node)."""
        if self.status in (503, 502, 504, 409):
            return True
        if isinstance(self.payload, dict) and self.payload.get("retryable"):
            return True
        return False


class IndexHttpClient:
    """Tiny JSON client for the index service and replication endpoints."""

    def __init__(self, base_url: str, *, timeout: float = 15.0) -> None:
        self.base_url = base_url.rstrip("/")
        self.timeout = timeout

    def _request(
        self,
        method: str,
        path: str,
        body: Mapping[str, Any] | None = None,
        *,
        timeout: float | None = None,
    ) -> Any:
        url = f"{self.base_url}{path}"
        data: bytes | None = None
        headers = {"Accept": "application/json"}
        if body is not None:
            data = json.dumps(body, separators=(",", ":")).encode("utf-8")
            headers["Content-Type"] = "application/json"
        request = urllib.request.Request(url, data=data, headers=headers, method=method)
        try:
            with urllib.request.urlopen(request, timeout=timeout or self.timeout) as response:
                raw = response.read()
        except urllib.error.HTTPError as exc:
            raw = exc.read()
            try:
                payload: Any = json.loads(raw.decode("utf-8")) if raw else {}
            except (UnicodeDecodeError, json.JSONDecodeError):
                payload = {"raw": raw.decode("utf-8", errors="replace")}
            raise HttpError(exc.code, payload, url) from exc
        except (urllib.error.URLError, OSError) as exc:
            raise TransportError(f"{method} {url} transport failed: {exc}") from exc
        if not raw:
            return None
        return json.loads(raw.decode("utf-8"))

    # ------------------------------------------------------------- health/identity

    def health(self) -> dict[str, Any]:
        return self._request("GET", "/health")

    def status(self) -> dict[str, Any]:
        return self._request("GET", "/control/status")

    def identity(self) -> dict[str, Any]:
        return self._request("GET", "/repl/v1/identity")

    # ------------------------------------------------------------- replication

    def bootstrap(self) -> dict[str, Any]:
        return self._request("GET", "/repl/v1/bootstrap", timeout=60.0)

    def journal_after(self, after: int, limit: int = 500) -> dict[str, Any]:
        return self._request("GET", f"/repl/v1/journal?after={int(after)}&limit={int(limit)}")

    # ------------------------------------------------------------- public API

    def create_view(self, name: str) -> dict[str, Any]:
        return self._request("POST", "/v1/views", {"name": name})

    def ensure_view(self, name: str) -> dict[str, Any]:
        """Create a view or return its existing durable metadata."""
        try:
            return self.create_view(name)
        except HttpError as exc:
            if exc.status == 409 or (isinstance(exc.payload, dict) and exc.payload.get("exists")):
                return self.get_view(name)
            raise

    def list_views(self) -> list[dict[str, Any]]:
        return self._request("GET", "/v1/views")

    def get_view(self, name: str) -> dict[str, Any]:
        return self._request("GET", f"/v1/views/{_quote(name)}")

    def create_reader_session(self, view: str) -> dict[str, Any]:
        return self._request("POST", "/v1/reader-sessions", {"view": view})

    def read_session(self, session_id: str, limit: int | None = None) -> dict[str, Any]:
        body: dict[str, Any] = {}
        if limit is not None:
            body["limit"] = limit
        return self._request("POST", f"/v1/reader-sessions/{_quote(session_id)}/read", body)

    def close_reader_session(self, session_id: str) -> None:
        self._request("DELETE", f"/v1/reader-sessions/{_quote(session_id)}")

    def ack_view(self, name: str, seq: int) -> dict[str, Any]:
        return self._request("POST", f"/v1/views/{_quote(name)}/ack", {"seq": int(seq)})

    def create_snapshot(self, name: str | None = None) -> dict[str, Any]:
        return self._request("POST", "/v1/snapshots", {"name": name})

    def list_snapshots(self) -> list[dict[str, Any]]:
        return self._request("GET", "/v1/snapshots")

    def write_request(
        self,
        request_id: str,
        operation: str,
        path: str,
        *,
        entry: dict[str, Any] | None = None,
        source: str | None = None,
    ) -> dict[str, Any]:
        body: dict[str, Any] = {
            "request_id": request_id,
            "operation": operation,
            "path": path,
        }
        if entry is not None:
            body["entry"] = entry
        if source is not None:
            body["source"] = source
        return self._request("POST", "/v1/writes", body)

    def get_request(self, request_id: str) -> dict[str, Any]:
        return self._request("GET", f"/v1/requests/{_quote(request_id)}")

    # ------------------------------------------------------------- batch hold/return

    def withhold_batch(self, paths: list[str] | tuple[str, ...], request_id: str) -> dict[str, Any]:
        """Withhold a batch of relative files under *request_id*."""
        return self._request(
            "POST",
            "/v1/batch-holds",
            {"request_id": request_id, "paths": list(paths)},
        )

    # Aliases matching the domain vocabulary.
    hold_batch = withhold_batch
    withhold_files = withhold_batch
    hold_files = withhold_batch
    withdraw_batch = withhold_batch

    def return_batch_hold(self, batch_id: int | str, request_id: str) -> dict[str, Any]:
        """Return a held batch using a fresh *request_id*."""
        return self._request(
            "POST",
            f"/v1/batch-holds/{_quote(str(batch_id))}/return",
            {"request_id": request_id},
        )

    return_hold_batch = return_batch_hold
    restore_batch = return_batch_hold
    return_batch = return_batch_hold
    return_files = return_batch_hold

    def get_batch_hold(self, batch_id: int | str) -> dict[str, Any]:
        return self._request("GET", f"/v1/batch-holds/{_quote(str(batch_id))}")

    get_hold_status = get_batch_hold

    def list_batch_holds(self) -> list[dict[str, Any]]:
        return self._request("GET", "/v1/batch-holds")

    def get_hold_request(self, request_id: str) -> dict[str, Any]:
        return self._request("GET", f"/v1/hold-requests/{_quote(request_id)}")

    def current_entries(self) -> dict[str, Any]:
        return self._request("GET", "/v1/entries")

    # ------------------------------------------------------------- control

    def switch_commit(self, switch_id: str, epoch: int) -> dict[str, Any]:
        return self._request(
            "POST", "/control/switch-commit", {"switch_id": switch_id, "epoch": int(epoch)}
        )

    def promote(self, switch_id: str, epoch: int, min_position: int) -> dict[str, Any]:
        return self._request(
            "POST",
            "/control/promote",
            {"switch_id": switch_id, "epoch": int(epoch), "min_position": int(min_position)},
        )

    def retire(self) -> dict[str, Any]:
        return self._request("POST", "/control/retire", {})

    def maintenance(self, action: str = "checkpoint") -> dict[str, Any]:
        return self._request("POST", "/control/maintenance", {"action": action}, timeout=120.0)


def _quote(name: str) -> str:
    """URL-quote a view/request name (slashes are never expected but be safe)."""
    from urllib.parse import quote

    return quote(str(name), safe="")


@dataclass(slots=True)
class ReplicationStats:
    """Observable counters for a running replicator."""

    bootstrapped: bool = False
    applied_position: int = 0
    events_applied: int = 0
    batches: int = 0
    sync_cycles: int = 0
    errors: int = 0
    last_error: str | None = None
    last_event_position: int | None = None
    last_event_at: float | None = None


class Replicator:
    """Pull journal events from a primary client and apply them to a store.

    Can be driven one batch at a time with :meth:`sync_once`, run as a loop in
    the current thread with :meth:`run_forever`, or as a background thread with
    :meth:`start`/:meth:`stop`.
    """

    def __init__(
        self,
        store: SnapshotStore,
        client: IndexHttpClient,
        *,
        interval: float = 0.05,
        batch_limit: int = 500,
        on_applied: Callable[[dict[str, Any]], None] | None = None,
    ) -> None:
        self.store = store
        self.client = client
        self.interval = max(0.001, float(interval))
        self.batch_limit = int(batch_limit)
        self.on_applied = on_applied
        self.stats = ReplicationStats()
        self._stop_event = threading.Event()
        self._thread: threading.Thread | None = None

    def sync_once(self) -> int:
        """Apply everything currently available; return the number of events."""
        if not self.store.is_bootstrapped():
            dump = self.client.bootstrap()
            position = self.store.apply_bootstrap(dump)
            self.stats.bootstrapped = True
            self.stats.applied_position = position
            logger.info("replication bootstrap applied through position %d", position)

        after = self.store.applied_position()
        batch = self.client.journal_after(after, limit=self.batch_limit)
        events = batch.get("events", [])
        if events:
            # One transaction for the whole batch keeps fsync amplification low
            # while the marker + data remain atomic and idempotent.
            applied = self.store.apply_journal_events(events)
            self.stats.events_applied += applied
            last = events[-1]
            self.stats.last_event_position = int(last["position"])
            self.stats.last_event_at = time.time()
            if self.on_applied is not None:
                for event in events:
                    self.on_applied(event)
        else:
            applied = 0
        self.stats.applied_position = self.store.applied_position()
        self.stats.batches += 1
        self.stats.sync_cycles += 1
        self.stats.last_error = None
        return applied

    def run_forever(self, *, max_cycles: int | None = None) -> None:
        """Run the pull loop until :meth:`stop` or ``max_cycles`` is reached."""
        cycles = 0
        while not self._stop_event.is_set():
            try:
                self.sync_once()
            except Exception as exc:
                self.stats.errors += 1
                self.stats.last_error = f"{type(exc).__name__}: {exc}"
                logger.warning("replication sync cycle failed: %s", self.stats.last_error)
            cycles += 1
            if max_cycles is not None and cycles >= max_cycles:
                break
            self._stop_event.wait(self.interval)

    def start(self, *, name: str = "watchdog-replicator") -> threading.Thread:
        """Start the pull loop on a daemon thread."""
        if self._thread is not None and self._thread.is_alive():
            return self._thread
        self._stop_event.clear()
        self._thread = threading.Thread(target=self.run_forever, name=name, daemon=True)
        self._thread.start()
        return self._thread

    def stop(self, timeout: float = 5.0) -> None:
        """Signal the loop to stop and wait for its thread."""
        self._stop_event.set()
        if self._thread is not None:
            self._thread.join(timeout=timeout)
            self._thread = None

    @property
    def thread_alive(self) -> bool:
        return self._thread is not None and self._thread.is_alive()


def wait_for_catch_up(
    client: IndexHttpClient,
    *,
    timeout: float = 30.0,
    interval: float = 0.05,
    expected_position: int | None = None,
) -> dict[str, int]:
    """Poll a node's status until its replication marker reaches the primary end.

    Used by the switch controller and verification harness. When
    *expected_position* is given, wait for at least that position (the switch
    commit boundary); otherwise wait for ``applied_position == journal_end``.
    """
    deadline = time.monotonic() + timeout
    last: dict[str, int] = {}
    while time.monotonic() < deadline:
        status = client.status()
        last = {
            "applied_position": int(status.get("applied_position", 0) or 0),
            "journal_end": int(status.get("journal_end", 0) or 0),
            "change_watermark": int(status.get("change_watermark", 0) or 0),
        }
        target = expected_position if expected_position is not None else last["journal_end"]
        if last["applied_position"] >= target and (
            expected_position is not None or last["applied_position"] >= last["journal_end"]
        ):
            return last
        time.sleep(interval)
    raise TimeoutError(f"replica did not catch up within {timeout}s: last={last!r}")
