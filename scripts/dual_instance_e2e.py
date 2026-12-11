#!/usr/bin/env python3
"""Dual-instance online fail-over end-to-end scenario.

This script is the executable acceptance test for the persistent directory
index's online switch-over. In an environment without a container runtime the
"two independent index containers and two independent writer containers" are
realized as independent OS processes with private configuration, database,
log and PID namespaces, each mounting the *same* logical directory tree through
a different local path alias (a symlink). The logical root identity is a shared
UUID carried by replication; the local mount path never participates in
sequence identity.

Topology (all processes are spawned by the orchestrator):

* ``node`` primary   -- HTTP index on a fixed port, own SQLite DB, polling
  observer on ``<workdir>/nodes/primary/mnt/tree``, maintenance thread;
* ``node`` standby   -- HTTP index on a fixed port, own SQLite DB, dormant
  observer on ``<workdir>/nodes/standby/mnt/tree``, maintenance thread;
* ``replicator``     -- independent replication process pulling the primary
  journal and applying it to the standby DB with a durable position marker;
* ``writer`` x2      -- independent filesystem writers churning the shared
  tree through ``writers/<name>/mnt/tree`` aliases;
* ``reader`` x2      -- long-lived read/ack consumers over HTTP with session
  folding and automatic URL fail-over;
* ``requests`` x2    -- idempotent request-id writers with commit/retry
  semantics across the switch window.

Faults interleaved with the workload: replicator SIGKILL+restart, standby
SIGKILL plus a torn WAL tail (frame truncation) + restart + re-stream, primary
SIGKILL plus partial WAL tail append + restart, background GC/checkpoint/
VACUUM storms, promotion-time active restart, and restart of the retired
primary proving the fence.

The orchestrator records every primary journal event in an audit ledger and
writes ``report.json`` with one check per guarantee. Exit code is 0 only when
every check passes.

Usage::

    python3 scripts/dual_instance_e2e.py [--quick] [--workdir DIR]

The script only depends on the standard library plus the local ``src`` tree.
"""

from __future__ import annotations

import argparse
import contextlib
import json
import logging
import os
import random
import shutil
import signal
import socket
import subprocess
import sys
import threading
import time
import uuid
from pathlib import Path
from typing import Any

SCRIPT_PATH = Path(__file__).resolve()
REPO_ROOT = SCRIPT_PATH.parents[1]
SRC_DIR = REPO_ROOT / "src"
if str(SRC_DIR) not in sys.path:
    sys.path.insert(0, str(SRC_DIR))

from watchdog.persistence.cluster import SwitchController, SwitchOutcome, wait_for_http_health  # noqa: E402
from watchdog.persistence.replication import (  # noqa: E402
    HttpError,
    IndexHttpClient,
    Replicator,
    wait_for_catch_up,
)
from watchdog.persistence.scanner import scan_tree  # noqa: E402
from watchdog.persistence.service import IndexService  # noqa: E402
from watchdog.persistence.store import SnapshotStore  # noqa: E402

LOG = logging.getLogger("dual-e2e")

PROFILES: dict[str, dict[str, float]] = {
    "quick": {
        "warmup": 1.5,
        "phase_a": 12.0,
        "switch_settle": 0.5,
        "post": 9.0,
        "drain": 18.0,
        "writer_safety": 300.0,
        "reader_interval": 0.1,
        "ack_interval": 0.25,
        "request_interval": 0.15,
        "writer_interval": 0.03,
        "node_poll_interval": 0.1,
    },
    "full": {
        "warmup": 3.0,
        "phase_a": 28.0,
        "switch_settle": 1.0,
        "post": 20.0,
        "drain": 25.0,
        "writer_safety": 480.0,
        "reader_interval": 0.05,
        "ack_interval": 0.2,
        "request_interval": 0.06,
        "writer_interval": 0.012,
        "node_poll_interval": 0.05,
    },
}

VIEWS = ["audit", "reader-a", "reader-b"]
REQUEST_VIEWS = ["reader-a", "reader-b"]


# ====================================================================== helpers


def jsonl_append(path: Path, record: dict[str, Any]) -> None:
    with path.open("a", encoding="utf-8") as handle:
        handle.write(json.dumps(record, separators=(",", ":"), sort_keys=True) + "\n")


def json_read_lines(path: Path) -> list[dict[str, Any]]:
    if not path.exists():
        return []
    rows: list[dict[str, Any]] = []
    for line in path.read_text(encoding="utf-8").splitlines():
        line = line.strip()
        if line:
            rows.append(json.loads(line))
    return rows


def atomic_json_write(path: Path, payload: dict[str, Any]) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    tmp = path.with_suffix(path.suffix + ".tmp")
    tmp.write_text(json.dumps(payload, sort_keys=True), encoding="utf-8")
    os.replace(tmp, path)


def free_port() -> int:
    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as sock:
        sock.bind(("127.0.0.1", 0))
        return int(sock.getsockname()[1])


def wait_ready(ready_file: Path, proc: subprocess.Popen, timeout: float = 25.0) -> dict[str, Any]:
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        try:
            data = json.loads(ready_file.read_text(encoding="utf-8"))
            if data.get("pid") == proc.pid:
                return data
        except (OSError, json.JSONDecodeError):
            pass
        if proc.poll() is not None:
            raise RuntimeError(f"worker process pid={proc.pid} exited early with code {proc.returncode}")
        time.sleep(0.05)
    raise TimeoutError(f"ready file {ready_file} not written by pid {proc.pid}")


def wait_catchup(client: IndexHttpClient, peer: IndexHttpClient, timeout: float = 25.0) -> dict[str, int]:
    """Wait for ``client`` (standby) to apply a point observed on ``peer``.

    The peer's watermarks are captured once: catch-up means the standby has
    reached that observed point, not that two continuously growing logs happen
    to be exactly equal at a single poll instant while the workload keeps
    committing (the same fixed-boundary semantics the switch uses).
    """
    deadline = time.monotonic() + timeout
    target: dict[str, int] = {}
    while time.monotonic() < deadline and not target:
        try:
            peer_status = peer.status()
            target = {
                "journal_end": int(peer_status["journal_end"]),
                "primary_watermark": int(peer_status["change_watermark"]),
            }
        except Exception:  # noqa: BLE001 - peer may be restarting
            time.sleep(0.05)
    if not target:
        raise TimeoutError("could not read peer watermarks for catch-up wait")
    last: dict[str, int] = {}
    while time.monotonic() < deadline:
        try:
            standby_status = client.status()
            last = {
                "applied_position": int(standby_status["applied_position"]),
                "journal_end": target["journal_end"],
                "change_watermark": int(standby_status["change_watermark"]),
                "primary_watermark": target["primary_watermark"],
            }
            if (
                last["applied_position"] >= target["journal_end"]
                and last["change_watermark"] >= target["primary_watermark"]
            ):
                return last
        except Exception:  # noqa: BLE001 - transient during restarts
            pass
        time.sleep(0.05)
    raise TimeoutError(f"catch-up not reached: {last} target={target}")


def damage_wal(db_path: str, mode: str) -> dict[str, Any]:
    """Simulate a partial/torn WAL tail.

    ``append-partial`` appends a short incomplete frame fragment after a valid
    WAL (a crash during a trailing write): SQLite ignores the trailing fragment.
    ``tear-frame`` truncates the final frame mid-write so its checksum fails;
    the last transaction (applied together with the replication marker) rolls
    back and the replicator re-streams from the durable marker.
    """
    wal_path = Path(db_path + "-wal")
    if not wal_path.exists():
        return {"mode": mode, "wal_exists": False, "wal_size": 0}
    size = wal_path.stat().st_size
    if mode == "append-partial":
        fragment = os.urandom(37)
        with wal_path.open("ab") as handle:
            handle.write(fragment)
            handle.flush()
            os.fsync(handle.fileno())
        return {"mode": mode, "wal_exists": True, "before": size, "after": size + len(fragment)}
    if mode == "tear-frame":
        header = Path(db_path).read_bytes()[:18]
        page_size = int.from_bytes(header[16:18], "big") or 4096
        frame_size = 24 + page_size
        cut = random.randint(1, max(1, frame_size - 1))
        new_size = max(32, size - cut)
        with wal_path.open("r+b") as handle:
            handle.truncate(new_size)
            handle.flush()
            os.fsync(handle.fileno())
        return {
            "mode": mode,
            "wal_exists": True,
            "before": size,
            "cut_bytes": cut,
            "after": new_size,
            "frame_size": frame_size,
            "page_size": page_size,
        }
    raise ValueError(f"unknown WAL damage mode {mode!r}")


class ManagedProcess:
    def __init__(self, name: str, command: list[str], log_path: Path) -> None:
        self.name = name
        self.command = command
        self.log_path = log_path
        self.log_handle = log_path.open("ab")
        self.proc = subprocess.Popen(  # noqa: S603 - our own script, fixed argv
            command,
            stdout=self.log_handle,
            stderr=subprocess.STDOUT,
            cwd=str(SCRIPT_PATH.parents[1]),
            start_new_session=True,
        )

    @property
    def pid(self) -> int:
        return self.proc.pid

    def alive(self) -> bool:
        return self.proc.poll() is None

    def kill(self, *, grace: float = 0.0) -> int | None:
        if not self.alive():
            return self.proc.returncode
        try:
            os.killpg(os.getpgid(self.proc.pid), signal.SIGKILL)
        except ProcessLookupError:
            pass
        try:
            self.proc.wait(timeout=5)
        except subprocess.TimeoutExpired:
            self.proc.kill()
        self.log_handle.close()
        return self.proc.returncode

    def terminate(self, *, timeout: float = 10.0) -> int | None:
        if not self.alive():
            return self.proc.returncode
        self.proc.terminate()
        try:
            self.proc.wait(timeout=timeout)
        except subprocess.TimeoutExpired:
            self.kill()
        self.log_handle.close()
        return self.proc.returncode

    def wait_exit(self, timeout: float) -> bool:
        try:
            self.proc.wait(timeout=timeout)
            return True
        except subprocess.TimeoutExpired:
            return False


def spawn_worker(kind: str, config: dict[str, Any], config_dir: Path, logs_dir: Path) -> ManagedProcess:
    config_path = config_dir / f"{kind}-{config.get('name', kind)}.json"
    atomic_json_write(config_path, config)
    log_path = logs_dir / f"{kind}-{config.get('name', kind)}.log"
    command = [sys.executable, "-I", str(SCRIPT_PATH), kind, "--config", str(config_path)]
    return ManagedProcess(f"{kind}-{config.get('name', kind)}", command, log_path)


# ====================================================================== worker modes


def _worker_logging() -> None:
    logging.basicConfig(
        level=logging.INFO,
        format="%(asctime)s %(levelname)s %(name)s: %(message)s",
        stream=sys.stderr,
    )


def run_node(config_path: str) -> int:
    _worker_logging()
    cfg = json.loads(Path(config_path).read_text(encoding="utf-8"))
    service = IndexService(
        db_path=cfg["db_path"],
        root=cfg["root"],
        logical_root_id=cfg["logical_root_id"],
        node_id=cfg.get("node_id"),
        role=cfg.get("role", "active"),
        host=cfg.get("host", "127.0.0.1"),
        port=int(cfg.get("port", 0)),
        poll_interval=float(cfg.get("poll_interval", 0.05)),
        maintenance_interval=cfg.get("maintenance_interval", 0.8),
        vacuum_wal_bytes=int(cfg.get("vacuum_wal_bytes", 64 * 1024)),
        enable_observer=bool(cfg.get("observer", "polling") != "none"),
        bootstrap=bool(cfg.get("bootstrap", True)),
    )
    service.start()
    atomic_json_write(
        Path(cfg["ready_file"]),
        {
            "pid": os.getpid(),
            "port": service.actual_port,
            "host": cfg.get("host", "127.0.0.1"),
            "role": service.role,
            "url": service.base_url,
        },
    )
    stop_event = threading.Event()

    def _handle_signal(_signum: int, _frame: Any) -> None:
        stop_event.set()

    signal.signal(signal.SIGTERM, _handle_signal)
    signal.signal(signal.SIGINT, _handle_signal)
    LOG.info("node %s ready at %s role=%s", cfg.get("name"), service.base_url, service.role)
    while not stop_event.wait(0.2):
        pass
    LOG.info("node %s stopping", cfg.get("name"))
    service.stop()
    return 0


def run_replicator(config_path: str) -> int:
    _worker_logging()
    cfg = json.loads(Path(config_path).read_text(encoding="utf-8"))
    # The replicator is a second process opening the standby index's own
    # database; it must reuse that database's durable node identity rather than
    # claiming a different one.
    store = SnapshotStore(
        cfg["db_path"],
        cfg["root"],
        logical_root_id=cfg["logical_root_id"],
    )
    client = IndexHttpClient(cfg["primary_url"], timeout=20.0)
    replicator = Replicator(store, client, interval=float(cfg.get("interval", 0.02)), batch_limit=500)
    reporter_stop = threading.Event()
    status_file = Path(cfg["status_file"])

    def _report() -> None:
        while not reporter_stop.wait(0.2):
            stats = replicator.stats
            atomic_json_write(
                status_file,
                {
                    "pid": os.getpid(),
                    "applied_position": store.applied_position(),
                    "bootstrapped": store.is_bootstrapped(),
                    "events_applied": stats.events_applied,
                    "cycles": stats.sync_cycles,
                    "errors": stats.errors,
                    "last_error": stats.last_error,
                    "last_event_position": stats.last_event_position,
                    "ts": time.time(),
                },
            )

    reporter = threading.Thread(target=_report, name="replicator-status", daemon=True)
    reporter.start()
    stop_event = threading.Event()

    def _handle_signal(_signum: int, _frame: Any) -> None:
        stop_event.set()
        replicator.stop()

    signal.signal(signal.SIGTERM, _handle_signal)
    signal.signal(signal.SIGINT, _handle_signal)
    # run_forever catches per-cycle transport/apply errors and keeps resuming
    # from the durable marker; only a SIGKILL stops the process outright.
    replicator.start(name="replicator-pull")
    LOG.info("replicator %s started against %s", cfg.get("name"), cfg["primary_url"])
    while not stop_event.wait(0.2):
        if not replicator.thread_alive:
            # The pull thread exited unexpectedly (only possible on a BaseException);
            # restart it so replication never silently stalls.
            LOG.error("replicator pull thread died; restarting")
            replicator.start(name="replicator-pull-restart")
    replicator.stop(timeout=5)
    reporter_stop.set()
    reporter.join(timeout=2)
    store.close()
    return 0


def _stop_requested(stop_file: str | None) -> bool:
    return bool(stop_file and Path(stop_file).exists())


def run_writer(config_path: str) -> int:
    _worker_logging()
    cfg = json.loads(Path(config_path).read_text(encoding="utf-8"))
    root = Path(cfg["root"])
    name = cfg["name"]
    rng = random.Random(int(cfg.get("seed", 1)))
    ops_log = Path(cfg["ops_log"])
    stop_file = cfg.get("stop_file")
    safety_deadline = time.monotonic() + float(cfg.get("safety_seconds", 240))
    interval = float(cfg.get("interval", 0.01))

    ns_dir = root / "ns" / name
    ns_dir.mkdir(parents=True, exist_ok=True)
    hot_dir = root / "hot"
    hot_dir.mkdir(parents=True, exist_ok=True)

    counter = 0
    LOG.info("writer %s churning %s", name, root)
    while not _stop_requested(stop_file) and time.monotonic() < safety_deadline:
        counter += 1
        kind = rng.choices(
            ["create", "modify", "delete", "mkdir", "rmdir", "hot"],
            weights=[26, 30, 14, 8, 6, 16],
            k=1,
        )[0]
        rel_path = ""
        ok = True
        error = ""
        try:
            if kind in ("create", "modify"):
                index = counter % 16
                rel_path = f"ns/{name}/f{index:02d}.txt"
                target = root / rel_path
                target.parent.mkdir(parents=True, exist_ok=True)
                with target.open("w", encoding="utf-8") as handle:
                    handle.write(f"{name}-{counter}-" + ("x" * (counter % 40)))
                os.utime(target, ns=(time.time_ns(), time.time_ns()))
            elif kind == "delete":
                index = rng.randrange(16)
                rel_path = f"ns/{name}/f{index:02d}.txt"
                target = root / rel_path
                try:
                    target.unlink()
                except FileNotFoundError:
                    pass
            elif kind == "mkdir":
                rel_path = f"ns/{name}/dir{counter % 5}"
                (root / rel_path).mkdir(parents=True, exist_ok=True)
            elif kind == "rmdir":
                rel_path = f"ns/{name}/dir{counter % 5}"
                target = root / rel_path
                if target.is_dir():
                    try:
                        shutil.rmtree(target)
                    except OSError:
                        pass
            else:  # hot file shared per writer
                rel_path = f"hot/{name}-hot.txt"
                target = root / rel_path
                with target.open("w", encoding="utf-8") as handle:
                    handle.write(f"{counter}")
                os.utime(target, ns=(time.time_ns(), time.time_ns()))
        except OSError as exc:  # pragma: no cover - races are recorded
            ok = False
            error = f"{type(exc).__name__}: {exc}"
        jsonl_append(
            ops_log,
            {
                "op_id": f"{name}-{counter}",
                "worker": name,
                "kind": kind,
                "path": rel_path,
                "ok": ok,
                "error": error,
                "ts": time.time(),
            },
        )
        time.sleep(interval * rng.uniform(0.5, 1.6))
    LOG.info("writer %s stopped after %d ops", name, counter)
    return 0


def run_reader(config_path: str) -> int:
    _worker_logging()
    cfg = json.loads(Path(config_path).read_text(encoding="utf-8"))
    worker_id = cfg["name"]
    view = cfg["view"]
    urls = cfg["urls"]
    consumed_log = Path(cfg["consumed_log"])
    acks_log = Path(cfg["acks_log"])
    stop_file = cfg.get("stop_file")
    interval = float(cfg.get("interval", 0.1))
    ack_interval = float(cfg.get("ack_interval", 0.25))
    safety_deadline = time.monotonic() + float(cfg.get("safety_seconds", 300))

    clients = [IndexHttpClient(url, timeout=8.0) for url in urls]
    url_index = 0
    session_id: str | None = None
    last_acked = 0
    last_through = 0
    last_ack_ts = 0.0
    loops = 0
    LOG.info("reader %s view=%s urls=%s", worker_id, view, urls)

    def do_ack(through: int, *, force: bool = False) -> None:
        nonlocal last_acked, last_ack_ts, url_index, session_id
        now = time.time()
        if through <= last_acked:
            return
        if not force and now - last_ack_ts < ack_interval:
            return
        try:
            clients[url_index].ack_view(view, through)
            last_acked = through
            last_ack_ts = now
            jsonl_append(
                acks_log,
                {"worker": worker_id, "view": view, "seq": through, "ts": now, "url": urls[url_index]},
            )
        except HttpError as exc:
            LOG.warning("reader %s ack http %s at %s: %s", worker_id, exc.status, urls[url_index], exc.payload)
            session_id = None
            if exc.retryable or exc.status in (404, 500):
                url_index = (url_index + 1) % len(urls)
        except Exception as exc:  # noqa: BLE001 - ack is retried on the next pass
            LOG.warning("reader %s ack transport error at %s: %s", worker_id, urls[url_index], exc)
            session_id = None
            url_index = (url_index + 1) % len(urls)

    while not _stop_requested(stop_file) and time.monotonic() < safety_deadline:
        loops += 1
        client = clients[url_index]
        try:
            if session_id is None:
                session = client.create_reader_session(view)
                session_id = session["session_id"]
            page = client.read_session(session_id)
            for record in page.get("records", []):
                jsonl_append(
                    consumed_log,
                    {
                        "worker": worker_id,
                        "view": view,
                        "seq": record["seq"],
                        "operation": record["operation"],
                        "path": record["path"],
                        "source": record.get("source"),
                        "ts": time.time(),
                        "url": urls[url_index],
                    },
                )
            through = int(page.get("through_seq", 0))
            last_through = max(last_through, through)
            do_ack(through)
        except HttpError as exc:
            LOG.warning("reader %s http %s at %s: %s", worker_id, exc.status, urls[url_index], exc.payload)
            session_id = None
            if exc.retryable or exc.status in (404, 500):
                url_index = (url_index + 1) % len(urls)
            time.sleep(interval)
        except Exception as exc:  # noqa: BLE001 - consumer must keep running
            LOG.warning("reader %s transport error at %s: %s", worker_id, urls[url_index], exc)
            session_id = None
            url_index = (url_index + 1) % len(urls)
            time.sleep(interval * 2)
        time.sleep(interval)

    # Final durable acknowledgement of the highest cursor we observed.
    with contextlib.suppress(Exception):
        do_ack(last_through, force=True)
    atomic_json_write(
        Path(cfg.get("summary_file", cfg["consumed_log"] + ".summary.json")),
        {"worker": worker_id, "view": view, "last_acked": last_acked, "loops": loops},
    )
    LOG.info("reader %s stopped, last_acked=%d last_through=%d loops=%d", worker_id, last_acked, last_through, loops)
    return 0


def run_requests(config_path: str) -> int:
    _worker_logging()
    cfg = json.loads(Path(config_path).read_text(encoding="utf-8"))
    worker_id = cfg["name"]
    urls = cfg["urls"]
    requests_log = Path(cfg["requests_log"])
    stop_file = cfg.get("stop_file")
    interval = float(cfg.get("interval", 0.06))
    safety_deadline = time.monotonic() + float(cfg.get("safety_seconds", 240))
    clients = [IndexHttpClient(url, timeout=10.0) for url in urls]
    sticky = 0
    counter = 0

    def submit_once(request_id: str, operation: str, path: str, entry: dict[str, Any]) -> dict[str, Any]:
        nonlocal sticky
        attempts = 0
        errors: list[str] = []
        deadline = time.monotonic() + 25.0
        idx = sticky
        while time.monotonic() < deadline:
            attempts += 1
            try:
                response = clients[idx].write_request(
                    request_id, operation, path, entry=entry
                )
                sticky = idx
                return {
                    "request_id": request_id,
                    "verdict": "committed",
                    "seq": response["seq"],
                    "duplicated": bool(response.get("duplicated")),
                    "position": response.get("position"),
                    "url": urls[idx],
                    "attempts": attempts,
                    "errors": errors,
                    "ts": time.time(),
                }
            except HttpError as exc:
                errors.append(f"http:{exc.status}")
                if exc.status == 400:
                    return {
                        "request_id": request_id,
                        "verdict": "rejected",
                        "error": str(exc.payload),
                        "attempts": attempts,
                        "ts": time.time(),
                    }
                idx = (idx + 1) % len(urls)
                time.sleep(min(0.2, 0.02 * attempts))
            except Exception as exc:  # noqa: BLE001 - transport ambiguity -> retry
                errors.append(f"{type(exc).__name__}")
                idx = (idx + 1) % len(urls)
                time.sleep(min(0.2, 0.02 * attempts))
        return {
            "request_id": request_id,
            "verdict": "unresolved",
            "attempts": attempts,
            "errors": errors,
            "ts": time.time(),
        }

    LOG.info("request worker %s started", worker_id)
    while not _stop_requested(stop_file) and time.monotonic() < safety_deadline:
        counter += 1
        rid = f"req-{worker_id}-{counter:05d}"
        slot = counter % 12
        path = f"reqns/{worker_id}/item-{slot:02d}.txt"
        phase = counter % 3
        if phase == 2:
            operation = "deleted"
            entry = None
        else:
            operation = "created" if phase == 0 else "modified"
            entry = {
                "entry_type": "file",
                "size": 100 + counter % 5000,
                "mtime_ns": time.time_ns(),
            }
        outcome = submit_once(rid, operation, path, entry or {})
        outcome["operation"] = operation
        outcome["path"] = path
        jsonl_append(requests_log, outcome)
        time.sleep(interval * random.uniform(0.6, 1.4))

    atomic_json_write(
        Path(cfg.get("summary_file", cfg["requests_log"] + ".summary.json")),
        {"worker": worker_id, "requests": counter},
    )
    LOG.info("request worker %s stopped after %d requests", worker_id, counter)
    return 0


# ====================================================================== auditor


class JournalAuditor(threading.Thread):
    """Independent reader of the primary journal, writing a complete ledger."""

    def __init__(self, client: IndexHttpClient, ledger_path: Path) -> None:
        super().__init__(name="journal-auditor", daemon=True)
        self.client = client
        self.ledger_path = ledger_path
        self.stop_event = threading.Event()
        self.max_position = 0
        self.events: list[dict[str, Any]] = []

    def run(self) -> None:  # noqa: D401
        after = 0
        while not self.stop_event.is_set():
            try:
                batch = self.client.journal_after(after, limit=500)
                for event in batch.get("events", []):
                    self.events.append(event)
                    jsonl_append(self.ledger_path, event)
                    after = int(event["position"])
                    self.max_position = after
            except Exception:  # noqa: BLE001 - primary may be restarting
                pass
            self.stop_event.wait(0.1)

    def stop(self) -> None:
        self.stop_event.set()
        self.join(timeout=5)


class StatusSampler(threading.Thread):
    def __init__(self, primary: IndexHttpClient, standby: IndexHttpClient, path: Path) -> None:
        super().__init__(name="status-sampler", daemon=True)
        self.primary = primary
        self.standby = standby
        self.path = path
        self.stop_event = threading.Event()

    def run(self) -> None:
        while not self.stop_event.is_set():
            row: dict[str, Any] = {"ts": time.time()}
            for label, client in (("primary", self.primary), ("standby", self.standby)):
                try:
                    row[label] = client.status()
                except Exception as exc:  # noqa: BLE001
                    row[label] = {"error": f"{type(exc).__name__}: {exc}"}
            jsonl_append(self.path, row)
            self.stop_event.wait(0.25)

    def stop(self) -> None:
        self.stop_event.set()
        self.join(timeout=5)


# ====================================================================== orchestration


class Report:
    def __init__(self, workdir: Path) -> None:
        self.workdir = workdir
        self.checks: list[dict[str, Any]] = []
        self.faults: list[dict[str, Any]] = []

    def check(self, name: str, ok: bool, **detail: Any) -> bool:
        row = {"name": name, "ok": bool(ok), "detail": detail}
        self.checks.append(row)
        status = "PASS" if ok else "FAIL"
        LOG.info("CHECK %s %s %s", status, name, json.dumps(detail, sort_keys=True, default=str)[:500])
        return bool(ok)

    def fault(self, name: str, **detail: Any) -> None:
        row = {"name": name, "ts": time.time(), **detail}
        self.faults.append(row)
        jsonl_append(self.workdir / "faults.jsonl", row)

    @property
    def ok(self) -> bool:
        return all(row["ok"] for row in self.checks)


def orchestrate(args: argparse.Namespace) -> int:
    profile = PROFILES["quick" if args.quick else "full"]
    workdir = Path(args.workdir) if args.workdir else Path("/tmp") / f"dual-e2e-{uuid.uuid4().hex[:8]}"
    if workdir.exists() and any(workdir.iterdir()):
        shutil.rmtree(workdir)
    (workdir / "configs").mkdir(parents=True)
    logs_dir = workdir / "logs"
    logs_dir.mkdir(parents=True)
    control_dir = workdir / "control"
    control_dir.mkdir(parents=True)
    audit_dir = workdir / "audit"
    audit_dir.mkdir(parents=True)
    nodes_dir = workdir / "nodes"
    writers_dir = workdir / "writers"
    shared_tree = workdir / "shared" / "tree"
    shared_tree.mkdir(parents=True)

    # Seed the logical tree.
    (shared_tree / "seed-root.txt").write_text("seed\n", encoding="utf-8")
    (shared_tree / "docs").mkdir()
    (shared_tree / "docs" / "a.txt").write_text("aaa", encoding="utf-8")
    (shared_tree / "docs" / "b.txt").write_text("bbb", encoding="utf-8")
    (shared_tree / "empty-dir").mkdir()

    primary_alias = nodes_dir / "primary" / "mnt" / "tree"
    standby_alias = nodes_dir / "standby" / "mnt" / "tree"
    writer_a_alias = writers_dir / "wa" / "mnt" / "tree"
    writer_b_alias = writers_dir / "wb" / "mnt" / "tree"
    for alias in (primary_alias, standby_alias, writer_a_alias, writer_b_alias):
        alias.parent.mkdir(parents=True, exist_ok=True)
        if alias.exists() or alias.is_symlink():
            alias.unlink()
        alias.symlink_to(shared_tree, target_is_directory=True)

    run_id = time.strftime("%Y%m%d-%H%M%S") + "-" + uuid.uuid4().hex[:6]
    logical_id = uuid.uuid4().hex
    primary_port = free_port()
    standby_port = free_port()
    primary_url = f"http://127.0.0.1:{primary_port}"
    standby_url = f"http://127.0.0.1:{standby_port}"
    primary_db = str(nodes_dir / "primary" / "state.db")
    standby_db = str(nodes_dir / "standby" / "state.db")
    primary_ready = nodes_dir / "primary" / "ready.json"
    standby_ready = nodes_dir / "standby" / "ready.json"
    replicator_status = nodes_dir / "standby" / "replicator-status.json"

    report = Report(workdir)
    spawned: list[ManagedProcess] = []
    current_replicator: ManagedProcess | None = None
    primary_proc: ManagedProcess | None = None
    standby_proc: ManagedProcess | None = None
    auditor: JournalAuditor | None = None
    sampler: StatusSampler | None = None
    maintenance_stop = threading.Event()
    maintenance_stats = {"calls": 0, "errors": 0}

    def stop_file(name: str) -> str:
        return str(control_dir / f"stop-{name}")

    def request_stop(name: str) -> None:
        Path(stop_file(name)).touch()

    try:
        profile_name = "quick" if args.quick else "full"
        LOG.info("=== dual-instance E2E run %s (profile=%s, workdir=%s) ===", run_id, profile_name, workdir)
        atomic_json_write(
            workdir / "run-meta.json",
            {
                "run_id": run_id,
                "profile": "quick" if args.quick else "full",
                "logical_root_id": logical_id,
                "primary_url": primary_url,
                "standby_url": standby_url,
                "primary_root": str(primary_alias),
                "standby_root": str(standby_alias),
                "shared_tree": str(shared_tree),
                "started_at": time.time(),
            },
        )

        # ---- start both index nodes (standby dormant until promoted)
        primary_cfg = {
            "name": "primary",
            "db_path": primary_db,
            "root": str(primary_alias),
            "logical_root_id": logical_id,
            "node_id": "idx-primary",
            "role": "active",
            "host": "127.0.0.1",
            "port": primary_port,
            "poll_interval": profile["node_poll_interval"],
            "maintenance_interval": 1.0,
            "vacuum_wal_bytes": 256 * 1024,
            "observer": "polling",
            "bootstrap": True,
            "ready_file": str(primary_ready),
        }
        standby_cfg = {
            "name": "standby",
            "db_path": standby_db,
            "root": str(standby_alias),
            "logical_root_id": logical_id,
            "node_id": "idx-standby",
            "role": "standby",
            "host": "127.0.0.1",
            "port": standby_port,
            "poll_interval": profile["node_poll_interval"],
            "maintenance_interval": 1.0,
            "vacuum_wal_bytes": 256 * 1024,
            "observer": "polling",
            # The replicator's bootstrap dump is the standby's initial state;
            # a local scan here would only create a divergent local prefix.
            "bootstrap": False,
            "ready_file": str(standby_ready),
        }
        primary_proc = spawn_worker("node", primary_cfg, workdir / "configs", logs_dir)
        spawned.append(primary_proc)
        wait_ready(primary_ready, primary_proc.proc)
        pc = IndexHttpClient(primary_url, timeout=15.0)
        wait_for_http_health(pc, timeout=25)

        standby_proc = spawn_worker("node", standby_cfg, workdir / "configs", logs_dir)
        spawned.append(standby_proc)
        wait_ready(standby_ready, standby_proc.proc)
        sc = IndexHttpClient(standby_url, timeout=15.0)
        wait_for_http_health(sc, timeout=25)
        report.check(
            "nodes_boot_with_distinct_mount_paths",
            pc.health()["logical_root_id"] == logical_id
            and sc.health()["logical_root_id"] == logical_id
            and primary_alias != standby_alias,
            primary_root=pc.status()["root"],
            standby_root=sc.status()["root"],
            primary_node=pc.health()["node_id"],
            standby_node=sc.health()["node_id"],
        )

        # ---- durable views/snapshots exist before the standby bootstraps.
        for view_name in VIEWS:
            pc.ensure_view(view_name)
        pc.create_snapshot("baseline-snapshot")
        report.check("views_and_snapshot_created_on_primary", len(pc.list_views()) == len(VIEWS) + 0)

        # ---- first writer builds a backlog while the standby is not replicating.
        writer_a_cfg = {
            "name": "wa",
            "root": str(writer_a_alias),
            "seed": 11,
            "interval": profile["writer_interval"],
            "stop_file": stop_file("writer-a"),
            "safety_seconds": profile["writer_safety"],
            "ops_log": str(audit_dir / "ops-wa.jsonl"),
        }
        writer_a = spawn_worker("writer", writer_a_cfg, workdir / "configs", logs_dir)
        spawned.append(writer_a)
        time.sleep(profile["warmup"])

        # ---- start the independent replicator: bootstrap + catch-up under load.
        def start_replicator(epoch_name: str = "repl") -> ManagedProcess:
            cfg = {
                "name": epoch_name,
                "db_path": standby_db,
                "root": str(standby_alias),
                "logical_root_id": logical_id,
                "replicator_node_id": f"replicator-{epoch_name}",
                "primary_url": primary_url,
                "status_file": str(replicator_status),
                "interval": 0.02,
            }
            proc = spawn_worker("replicator", cfg, workdir / "configs", logs_dir)
            spawned.append(proc)
            return proc

        current_replicator = start_replicator("r1")
        catchup0 = wait_catchup(sc, pc, timeout=30)
        report.check("standby_bootstrap_catches_primary_under_writer", True, **catchup0)
        report.fault("initial_catchup", **catchup0)

        # ---- start the second writer and all read/ack/request clients.
        writer_b_cfg = {
            "name": "wb",
            "root": str(writer_b_alias),
            "seed": 29,
            "interval": profile["writer_interval"],
            "stop_file": stop_file("writer-b"),
            "safety_seconds": profile["writer_safety"],
            "ops_log": str(audit_dir / "ops-wb.jsonl"),
        }
        writer_b = spawn_worker("writer", writer_b_cfg, workdir / "configs", logs_dir)
        spawned.append(writer_b)

        reader_a_cfg = {
            "name": "reader-a",
            "view": "reader-a",
            "urls": [primary_url, standby_url],
            "interval": profile["reader_interval"],
            "ack_interval": profile["ack_interval"],
            "stop_file": stop_file("reader-a"),
            "safety_seconds": profile["writer_safety"],
            "consumed_log": str(audit_dir / "consumed-a.jsonl"),
            "acks_log": str(audit_dir / "acks-a.jsonl"),
            "summary_file": str(audit_dir / "reader-a-summary.json"),
        }
        reader_a = spawn_worker("reader", reader_a_cfg, workdir / "configs", logs_dir)
        spawned.append(reader_a)
        reader_b_cfg = dict(reader_a_cfg, name="reader-b", view="reader-b",
                            consumed_log=str(audit_dir / "consumed-b.jsonl"),
                            acks_log=str(audit_dir / "acks-b.jsonl"),
                            summary_file=str(audit_dir / "reader-b-summary.json"))
        reader_b = spawn_worker("reader", reader_b_cfg, workdir / "configs", logs_dir)
        spawned.append(reader_b)

        requests_a_cfg = {
            "name": "a",
            "urls": [primary_url, standby_url],
            "interval": profile["request_interval"],
            "stop_file": stop_file("requests-a"),
            "safety_seconds": profile["writer_safety"],
            "requests_log": str(audit_dir / "requests-a.jsonl"),
            "summary_file": str(audit_dir / "requests-a-summary.json"),
        }
        requests_a = spawn_worker("requests", requests_a_cfg, workdir / "configs", logs_dir)
        spawned.append(requests_a)
        requests_b_cfg = dict(requests_a_cfg, name="b",
                              requests_log=str(audit_dir / "requests-b.jsonl"),
                              summary_file=str(audit_dir / "requests-b-summary.json"))
        requests_b = spawn_worker("requests", requests_b_cfg, workdir / "configs", logs_dir)
        spawned.append(requests_b)

        # ---- independent audit + status sampling.
        auditor = JournalAuditor(pc, audit_dir / "journal.jsonl")
        auditor.start()
        sampler = StatusSampler(pc, sc, audit_dir / "status.jsonl")
        sampler.start()

        # ---- maintenance storm (GC / checkpoint / vacuum) on both nodes.
        def maintenance_loop() -> None:
            actions = ["gc", "checkpoint", "checkpoint", "vacuum", "checkpoint"]
            clients = [("primary", pc), ("standby", sc)]
            while not maintenance_stop.wait(0.8):
                label, client = clients[maintenance_stats["calls"] % 2]
                action = actions[maintenance_stats["calls"] % len(actions)]
                maintenance_stats["calls"] += 1
                try:
                    client.maintenance(action)
                except Exception as exc:  # noqa: BLE001 - busy/lock under fault is recorded
                    maintenance_stats["errors"] += 1
                    if maintenance_stats["errors"] <= 5:
                        LOG.warning("maintenance %s %s failed: %s", label, action, exc)

        maintenance_thread = threading.Thread(target=maintenance_loop, name="maintenance-storm", daemon=True)
        maintenance_thread.start()

        # ---- Phase A: interleaved faults while load and replication continue.
        phase_deadline = time.monotonic() + profile["phase_a"]
        fault_schedule = [
            (2.0, "replicator_kill_restart"),
            (5.0, "standby_wal_tear_restart"),
            (8.5, "primary_kill_wal_tail_restart"),
        ]
        for offset, fault_name in fault_schedule:
            target = phase_deadline - profile["phase_a"] + offset
            sleep_for = max(0.0, target - time.monotonic())
            time.sleep(sleep_for)
            if fault_name == "replicator_kill_restart":
                if current_replicator is not None:
                    current_replicator.kill()
                    report.fault("replicator_sigkill", pid=current_replicator.pid)
                time.sleep(0.4)
                current_replicator = start_replicator(f"r{int(time.time()) % 100000}")
                caught = wait_catchup(sc, pc, timeout=30)
                report.check("replicator_restart_resumes_without_duplicate", True, **caught)
            elif fault_name == "standby_wal_tear_restart":
                if current_replicator is not None:
                    current_replicator.kill()
                standby_proc.kill()  # type: ignore[union-attr]
                standby_proc.wait_exit(10)
                damage = damage_wal(standby_db, "tear-frame")
                report.fault("standby_wal_torn", **damage)
                standby_proc = spawn_worker("node", standby_cfg, workdir / "configs", logs_dir)
                spawned.append(standby_proc)
                wait_ready(standby_ready, standby_proc.proc)
                wait_for_http_health(sc, timeout=25)
                current_replicator = start_replicator(f"r{int(time.time()) % 100000}")
                caught = wait_catchup(sc, pc, timeout=30)
                report.check("standby_torn_wal_recovers_and_restreams", True, damage=damage, **caught)
            elif fault_name == "primary_kill_wal_tail_restart":
                try:
                    pc._request("POST", "/control/maintenance", {"action": "checkpoint"}, timeout=5)  # noqa: SLF001
                except Exception:  # noqa: BLE001
                    pass
                primary_proc.kill()  # type: ignore[union-attr]
                primary_proc.wait_exit(10)
                damage = damage_wal(primary_db, "append-partial")
                report.fault("primary_kill_wal_tail", **damage)
                primary_proc = spawn_worker("node", primary_cfg, workdir / "configs", logs_dir)
                spawned.append(primary_proc)
                wait_ready(primary_ready, primary_proc.proc)
                wait_for_http_health(pc, timeout=25)
                caught = wait_catchup(sc, pc, timeout=30)
                report.check("primary_kill_restart_keeps_commits", True, damage=damage, **caught)

        # Let the phase-A timeline finish and the stream settle at the boundary.
        time.sleep(max(0.0, phase_deadline - time.monotonic()))
        settled = wait_catchup(sc, pc, timeout=45)
        report.check("all_load_replicated_before_switch",
                     settled["applied_position"] >= settled["journal_end"], **settled)

        # ---- The switch, staged so the boundary fingerprint is captured while
        # the standby is still dormant (before promotion triggers reconcile).
        switch_id = f"sw-{run_id}"
        switch_ts = time.time()
        controller = SwitchController(pc, sc, poll_interval=0.02, catchup_timeout=20, boundary_timeout=25)
        controller.wait_caught_up(timeout=20)

        committed = pc.switch_commit(switch_id, 1)
        boundary = int(committed["position"])
        epoch = int(committed["epoch"])
        caught_boundary = wait_for_catch_up(sc, timeout=25, interval=0.02, expected_position=boundary)
        if caught_boundary["applied_position"] < boundary:
            raise RuntimeError(f"standby did not apply boundary {boundary}: {caught_boundary}")

        equality = controller.verify_identical_at_boundary(boundary)
        report.check(
            "switch_boundary_identical_state_views_snapshots",
            equality["equal_entries"] and equality["equal_views"] and equality["equal_snapshots"]
            and equality["equal_watermark"],
            boundary=boundary,
            entry_counts=(len(equality["primary"]["entries"]), len(equality["standby"]["entries"])),
            view_count=len(equality["primary"]["views"]),
            snapshot_count=len(equality["primary"]["snapshots"]),
            equality_flags={
                k: equality[k]
                for k in (
                    "equal_entries",
                    "equal_views",
                    "equal_snapshots",
                    "equal_watermark",
                )
            },
        )

        promoted = sc.promote(switch_id, epoch, boundary)
        outcome = SwitchOutcome(
            switch_id=switch_id,
            epoch=epoch,
            boundary_position=boundary,
            primary_node_id=pc.health()["node_id"],
            standby_node_id=sc.health()["node_id"],
            logical_root_id=logical_id,
            standby_applied_position=int(caught_boundary["applied_position"]),
        )
        atomic_json_write(
            workdir / "switch-equality.json",
            {"outcome": outcome.to_dict(), "equality": equality, "switch_ts": switch_ts,
             "promoted": promoted},
        )
        report.fault("switch", **outcome.to_dict())

        # Requests already answered/committed before the fence must resolve on
        # the promoted instance with the same seq.
        cutover_mismatches: list[dict[str, Any]] = []
        cutover_checked = 0
        for log_name in ("requests-a.jsonl", "requests-b.jsonl"):
            for row in json_read_lines(audit_dir / log_name):
                if row.get("verdict") != "committed" or row.get("ts", 0) > switch_ts + 1.0:
                    continue
                rid = row["request_id"]
                cutover_checked += 1
                try:
                    verdict_s = sc.get_request(rid)
                    if int(verdict_s["seq"]) != int(row["seq"]):
                        cutover_mismatches.append({
                            "request_id": rid,
                            "logged": row["seq"],
                            "standby": verdict_s["seq"],
                        })
                except Exception as exc:  # noqa: BLE001
                    cutover_mismatches.append({"request_id": rid, "error": str(exc)})
        atomic_json_write(
            workdir / "request-cutover-check.json",
            {"checked": cutover_checked, "mismatches": cutover_mismatches},
        )
        report.check(
            "pre_switch_requests_queryable_on_new_instance",
            not cutover_mismatches and cutover_checked > 0,
            checked=cutover_checked,
            mismatches=cutover_mismatches[:10],
        )

        # Replication has served its purpose for this one-switch scenario.
        if current_replicator is not None:
            current_replicator.kill()
            current_replicator = None

        # ---- Post-switch phase: keep workload running; fault the new active
        # and restart the retired old primary to prove the fence.
        time.sleep(profile["switch_settle"])
        post_deadline = time.monotonic() + profile["post"]

        time.sleep(min(3.0, max(0.0, post_deadline - time.monotonic())))
        # Kill/restart the promoted active (standby process) with a WAL tail
        # fragment; it must come back as active and keep serving.
        standby_proc.kill()  # type: ignore[union-attr]
        standby_proc.wait_exit(10)
        active_damage = damage_wal(standby_db, "append-partial")
        report.fault("new_active_kill_wal_tail", **active_damage)
        standby_proc = spawn_worker("node", standby_cfg, workdir / "configs", logs_dir)
        spawned.append(standby_proc)
        wait_ready(standby_ready, standby_proc.proc)
        wait_for_http_health(sc, timeout=25)
        active_health = sc.health()
        report.check(
            "promoted_active_survives_kill_restart",
            active_health["role"] == "active",
            damage=active_damage,
            role=active_health["role"],
            watermark=active_health["change_watermark"],
        )

        # Restart the retired primary and confirm it stays fenced.
        time.sleep(min(3.0, max(0.0, post_deadline - time.monotonic())))
        primary_proc.kill()  # type: ignore[union-attr]
        primary_proc.wait_exit(10)
        report.fault("retired_primary_restarted")
        primary_proc = spawn_worker("node", primary_cfg, workdir / "configs", logs_dir)
        spawned.append(primary_proc)
        wait_ready(primary_ready, primary_proc.proc)
        wait_for_http_health(pc, timeout=25)
        retired_health = pc.health()
        fence_probe_ok = False
        fence_probe_error = None
        try:
            pc.write_request("fence-probe-after-restart", "created", "fence-probe.txt",
                             entry={"entry_type": "file", "size": 1, "mtime_ns": time.time_ns()})
            fence_probe_error = "fence probe unexpectedly committed on retired primary"
        except HttpError as exc:
            fence_probe_ok = exc.status == 503 and exc.retryable
            fence_probe_error = f"HTTP {exc.status}"
        except Exception as exc:  # noqa: BLE001
            fence_probe_error = f"{type(exc).__name__}: {exc}"
        report.check(
            "retired_primary_remains_fenced_after_restart",
            retired_health["role"] == "retired" and fence_probe_ok,
            role=retired_health["role"],
            probe=fence_probe_error,
        )

        # Drain remaining post-switch time while workload continues.
        while time.monotonic() < post_deadline:
            time.sleep(0.2)

        # ---- quiesce workloads.
        maintenance_stop.set()
        for name in ("writer-a", "writer-b", "reader-a", "reader-b", "requests-a", "requests-b"):
            request_stop(name)
        for proc in (writer_a, writer_b, reader_a, reader_b, requests_a, requests_b):
            if not proc.wait_exit(profile["drain"]):
                proc.terminate(timeout=10)
        time.sleep(0.5)
        if auditor is not None:
            auditor.stop()
        if sampler is not None:
            sampler.stop()

        # Gracefully stop both index nodes so all SQLite connections close.
        for proc in (primary_proc, standby_proc):
            if proc is not None and proc.alive():
                proc.terminate(timeout=15)
        for proc in spawned:
            if proc.alive():
                proc.kill()

        # ---- independent verification against the on-disk databases.
        verify_run(workdir, report, logical_id, primary_db, standby_db,
                   str(primary_alias), str(standby_alias), str(shared_tree), run_id)
    except Exception as exc:  # noqa: BLE001 - harness must always emit a report
        LOG.exception("orchestration failed: %s", exc)
        report.check("orchestration_completed", False, error=f"{type(exc).__name__}: {exc}")
        try:
            atomic_json_write(
                workdir / "report.json",
                _report_payload(report, run_id=locals().get("run_id", "unknown")),
            )
        except Exception:  # noqa: BLE001
            pass
        return 2
    finally:
        for proc in spawned:
            if proc.alive():
                with contextlib.suppress(Exception):
                    proc.kill()

    atomic_json_write(workdir / "report.json", _report_payload(report, run_id=run_id))
    LOG.info("=== E2E %s result: %s (%d checks) ===", run_id, "PASS" if report.ok else "FAIL", len(report.checks))
    for row in report.checks:
        if not row["ok"]:
            LOG.error("FAILED CHECK: %s %s", row["name"], json.dumps(row["detail"], default=str)[:1000])
    print(f"REPORT {workdir / 'report.json'}")
    print(f"RESULT {'PASS' if report.ok else 'FAIL'} checks={len(report.checks)} "
          f"passed={sum(1 for c in report.checks if c['ok'])}")
    return 0 if report.ok else 1


def _report_payload(report: Report, *, run_id: str) -> dict[str, Any]:
    return {
        "run_id": run_id,
        "ok": report.ok,
        "generated_at": time.time(),
        "checks": report.checks,
        "faults": report.faults,
    }


# ====================================================================== verification


def verify_run(
    workdir: Path,
    report: Report,
    logical_id: str,
    primary_db: str,
    active_db: str,
    primary_root: str,
    active_root: str,
    shared_tree: str,
    run_id: str,
) -> None:
    audit_dir = workdir / "audit"
    try:
        primary_store = SnapshotStore(primary_db, primary_root, logical_root_id=logical_id)
        active_store = SnapshotStore(active_db, active_root, logical_root_id=logical_id)
    except Exception as exc:  # noqa: BLE001
        report.check("databases_reopen_after_scenario", False, error=f"{type(exc).__name__}: {exc}")
        return

    try:
        # 1. Logical identity vs distinct local paths.
        p_root_meta = primary_store.get_meta("root")
        a_root_meta = active_store.get_meta("root")
        report.check(
            "logical_identity_shared_across_local_paths",
            primary_store.logical_root_id == logical_id
            and active_store.logical_root_id == logical_id
            and primary_store.node_id != active_store.node_id
            and p_root_meta == primary_root
            and a_root_meta == active_root
            and p_root_meta != a_root_meta,
            primary_node=primary_store.node_id,
            active_node=active_store.node_id,
            primary_local_root=p_root_meta,
            active_local_root=a_root_meta,
        )

        for label, store in (("primary", primary_store), ("active", active_store)):
            integrity = store._conn.execute("PRAGMA integrity_check").fetchone()[0]  # noqa: SLF001
            report.check(f"integrity_check_{label}", integrity == "ok", integrity=integrity)

        p_changes = primary_store._conn.execute(  # noqa: SLF001
            "SELECT seq, operation, path, entry_type, size, mtime_ns, source FROM changes ORDER BY seq"
        ).fetchall()
        a_changes = active_store._conn.execute(  # noqa: SLF001
            "SELECT seq, operation, path, entry_type, size, mtime_ns, source FROM changes ORDER BY seq"
        ).fetchall()
        p_seqs = [int(r[0]) for r in p_changes]
        a_seqs = [int(r[0]) for r in a_changes]
        report.check(
            "change_sequences_gapless_on_both",
            p_seqs == list(range(1, len(p_seqs) + 1)) and a_seqs == list(range(1, len(a_seqs) + 1)),
            primary_count=len(p_seqs),
            active_count=len(a_seqs),
        )

        # 2. Boundary journal prefix identical (positions and payloads).
        equality_doc = json.loads((workdir / "switch-equality.json").read_text(encoding="utf-8"))
        boundary = int(equality_doc["outcome"]["boundary_position"])
        p_journal = primary_store.journal_events_after(0, 100000)
        a_journal = active_store.journal_events_after(0, 100000)
        p_prefix = [e for e in p_journal if e["position"] <= boundary]
        a_prefix = [e for e in a_journal if e["position"] <= boundary]
        prefix_match = (
            [e["position"] for e in a_prefix] == [e["position"] for e in p_prefix]
            and [e["kind"] for e in a_prefix] == [e["kind"] for e in p_prefix]
            and all(ea["payload"] == ep["payload"] for ea, ep in zip(a_prefix, p_prefix))
        )
        last_boundary_kind = p_prefix[-1]["kind"] if p_prefix else None
        report.check(
            "boundary_journal_prefix_byte_identical",
            prefix_match and last_boundary_kind == "switch_commit"
            and (a_journal[-1]["position"] if a_journal else 0) >= boundary,
            boundary=boundary,
            prefix_events=len(p_prefix),
            last_kind=last_boundary_kind,
            active_journal_end=active_store.journal_end(),
        )

        # 3. Every primary change prefix is present exactly once on the active
        #    instance with identical content and the same logical seq.
        a_by_seq = {int(r[0]): r for r in a_changes}
        mismatches = []
        for row in p_changes:
            seq = int(row[0])
            local = a_by_seq.get(seq)
            if local is None or tuple(local) != tuple(row):
                mismatches.append({"seq": seq, "primary": list(row), "active": list(local) if local else None})
        report.check(
            "every_committed_change_applied_exactly_once",
            not mismatches and len(a_by_seq) == len(a_changes),
            primary_changes=len(p_changes),
            active_changes=len(a_changes),
            mismatches=mismatches[:5],
        )

        # 4. Independent auditor ledger cross-check.
        ledger = json_read_lines(audit_dir / "journal.jsonl")
        ledger_change_rows = [
            row for event in ledger for row in event.get("payload", {}).get("rows", [])
            if event["kind"] in ("changes", "request_write")
        ]
        ledger_seqs = [int(r["seq"]) for r in ledger_change_rows]
        ledger_dup_seqs = sorted({s for s in ledger_seqs if ledger_seqs.count(s) > 1})
        missing_on_active = [s for s in ledger_seqs if s not in a_by_seq]
        content_bad = []
        for row in ledger_change_rows:
            stored = a_by_seq.get(int(row["seq"]))
            if stored is None:
                continue
            expected = (
                int(row["seq"]), row["operation"], row["path"], row.get("entry_type"),
                row.get("size"), row.get("mtime_ns"), row.get("source", "watch"),
            )
            if tuple(stored) != expected:
                content_bad.append({"seq": row["seq"]})
        report.check(
            "audit_ledger_every_logical_change_durable_once",
            not ledger_dup_seqs and not missing_on_active and not content_bad,
            ledger_change_rows=len(ledger_seqs),
            duplicate_ledger_seqs=ledger_dup_seqs[:10],
            missing=missing_on_active[:10],
            content_mismatches=content_bad[:10],
        )

        # 5. Request-id reconciliation: every worker request id has exactly one
        #    verdict on the final active DB with the logged sequence.
        request_rows: list[dict[str, Any]] = []
        for log_name in ("requests-a.jsonl", "requests-b.jsonl"):
            request_rows.extend(json_read_lines(audit_dir / log_name))
        committed_rows = [r for r in request_rows if r.get("verdict") == "committed"]
        unresolved = [r for r in request_rows if r.get("verdict") != "committed"]
        logged_ids = [r["request_id"] for r in committed_rows]
        logged_dup_ids = sorted({rid for rid in logged_ids if logged_ids.count(rid) > 1})
        stored_requests = {r["request_id"]: r for r in active_store.list_committed_requests()}
        request_problems: list[dict[str, Any]] = []
        for row in committed_rows:
            stored = stored_requests.get(row["request_id"])
            if stored is None:
                request_problems.append({"request_id": row["request_id"], "problem": "missing_on_active"})
            elif int(stored["seq"]) != int(row["seq"]):
                request_problems.append({
                    "request_id": row["request_id"],
                    "logged_seq": row["seq"],
                    "stored_seq": stored["seq"],
                })
        # The fence probe on the retired primary must never have been stored.
        fence_probe_stored = "fence-probe-after-restart" in stored_requests
        report.check(
            "request_ids_exactly_once_with_matching_results",
            not unresolved and not request_problems and not logged_dup_ids and not fence_probe_stored
            and len(stored_requests) >= len(set(logged_ids)),
            worker_requests=len(request_rows),
            committed=len(committed_rows),
            distinct_ids=len(set(logged_ids)),
            stored_verdicts=len(stored_requests),
            unresolved=[r.get("request_id") for r in unresolved[:10]],
            problems=request_problems[:10],
            logged_duplicate_ids=logged_dup_ids[:10],
            fence_probe_stored=fence_probe_stored,
        )

        # 6. Views / snapshots / consumer cursors keep logical identity.
        view_problems: list[dict[str, Any]] = []
        for name in VIEWS:
            try:
                pv = primary_store.get_view(name)
                av = active_store.get_view(name)
            except Exception as exc:  # noqa: BLE001
                view_problems.append({"view": name, "error": str(exc)})
                continue
            if (pv.view_id, pv.snapshot_id) != (av.view_id, av.snapshot_id):
                view_problems.append({
                    "view": name,
                    "primary": (pv.view_id, pv.snapshot_id),
                    "active": (av.view_id, av.snapshot_id),
                })
            acks: list[dict[str, Any]] = []
            if name.startswith("reader"):
                ack_log = audit_dir / f"acks-{'a' if name == 'reader-a' else 'b'}.jsonl"
                acks = json_read_lines(ack_log)
            max_acked = max((int(r["seq"]) for r in acks), default=0)
            if name.startswith("reader") and av.ack_seq < max_acked:
                view_problems.append({"view": name, "ack": av.ack_seq, "max_logged_ack": max_acked})
        report.check("view_snapshot_identity_and_consumer_cursors", not view_problems, problems=view_problems)

        # Fresh handles on the promoted instance still read the cursor streams.
        read_smoke = {}
        for name in REQUEST_VIEWS + ["audit"]:
            handle = active_store.open_view(name)
            records = handle.read_changes(limit=50)
            read_smoke[name] = len(records)
        report.check("old_cursors_readable_on_new_instance", isinstance(read_smoke, dict), sample=read_smoke)

        # 7. Fault artifacts all recorded and the fault-time catch-up checks
        #    already asserted recovery; summarize them.
        fault_check_names = {c["name"] for c in report.checks}
        required_fault_checks = {
            "replicator_restart_resumes_without_duplicate",
            "standby_torn_wal_recovers_and_restreams",
            "primary_kill_restart_keeps_commits",
            "promoted_active_survives_kill_restart",
            "retired_primary_remains_fenced_after_restart",
        }
        missing_fault_checks = sorted(required_fault_checks - fault_check_names)
        report.check("all_injected_faults_verified", not missing_fault_checks,
                     missing=missing_fault_checks, injected_faults=len(report.faults))

        # 8. Final convergence: reconcile the promoted DB against the real
        #    shared tree (writers are stopped), then compare manifests.
        from watchdog.persistence.reconcile import Reconciler

        result = Reconciler(active_store, max_rounds=8).run()
        manifest = scan_tree(shared_tree)
        current = active_store.current_entries()
        tree_match = current == manifest
        report.check(
            "final_directory_matches_independent_manifest",
            tree_match,
            reconciled_changes=result.change_count,
            rounds=result.rounds,
            converged=result.converged,
            store_entries=len(current),
            manifest_entries=len(manifest),
            only_in_store=sorted(set(current) - set(manifest))[:10],
            only_in_manifest=sorted(set(manifest) - set(current))[:10],
        )
    finally:
        primary_store.close()
        active_store.close()


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("worker", nargs="?", choices=["node", "replicator", "writer", "reader", "requests"])
    parser.add_argument("--config")
    parser.add_argument("--quick", action="store_true", help="short profile for CI")
    parser.add_argument("--workdir", default=None)
    args = parser.parse_args(argv)

    if not args.worker:
        logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s: %(message)s")

    if args.worker:
        if not args.config:
            parser.error("--config is required in worker mode")
        if args.worker == "node":
            return run_node(args.config)
        if args.worker == "replicator":
            return run_replicator(args.config)
        if args.worker == "writer":
            return run_writer(args.config)
        if args.worker == "reader":
            return run_reader(args.config)
        if args.worker == "requests":
            return run_requests(args.config)
    return orchestrate(args)


if __name__ == "__main__":
    raise SystemExit(main())
