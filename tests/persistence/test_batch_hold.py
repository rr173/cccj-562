"""Tests for batch withhold (暂扣) and in-place return (归还).

These tests exercise the new
:mod:`watchdog.persistence.batch_hold` interface on a single persistent index:

* multi-file withhold moves the files into a same-filesystem private hold area
  and returns a queryable integer batch id with the original paths and status;
* return restores every file "as is" (content and metadata via rename) and
  reports all occupation conflicts atomically;
* request numbers are idempotent and bound to operation + parameters;
* fixed views created during a transition see the pending paths jointly before
  or after the operation, while older views keep their frozen manifest;
* the guarantees hold with a live polling observer, background maintenance,
  concurrent view creation and other-path churn;
* SIGKILL mid-move plus a torn WAL tail recovers to a fully consistent state
  after reopening, with the request verdict still queryable.
"""

from __future__ import annotations

import os
import signal
import subprocess
import sys
import textwrap
import threading
import time
from collections.abc import Iterator
from pathlib import Path

import pytest

from watchdog.persistence.batch_hold import (
    BATCH_HELD,
    BATCH_RETURNED,
    BatchHold,
    BatchHoldConflict,
    BatchHoldController,
    BatchHoldNotFound,
    BatchHoldValidationError,
    BatchReturnConflict,
    PathConflict,
)
from watchdog.persistence.replication import HttpError
from watchdog.persistence.scanner import DirEntry, normalize_relative_path, scan_tree
from watchdog.persistence.service import IndexService
from watchdog.persistence.store import SnapshotStore
from watchdog.persistence.watcher import PersistentDirectoryWatcher

SRC_DIR = str(Path(__file__).resolve().parents[2] / "src")
POLL_INTERVAL = 0.02


# -------------------------------------------------------------------------- helpers


def write_file(root: str, rel: str, content: str | bytes = "data") -> str:
    full = os.path.join(root, rel)
    os.makedirs(os.path.dirname(full), exist_ok=True)
    mode = "wb" if isinstance(content, bytes) else "w"
    with open(full, mode) as handle:
        handle.write(content)
    return full


def read_file(root: str, rel: str) -> bytes:
    with open(os.path.join(root, rel), "rb") as handle:
        return handle.read()


def independent_manifest(root: str) -> dict[str, DirEntry]:
    manifest: dict[str, DirEntry] = {}
    for dirpath, dirnames, filenames in os.walk(root):
        for name in dirnames + filenames:
            full = os.path.join(dirpath, name)
            st = os.lstat(full)
            relative = normalize_relative_path(root, full)
            manifest[relative] = DirEntry.from_stat(relative, st)
    return manifest


def wait_until(predicate, timeout: float = 8.0, interval: float = 0.02) -> None:
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        if predicate():
            return
        time.sleep(interval)
    raise AssertionError("condition not reached before timeout")


def damage_wal_tail(db_path: str, fragment: bytes = b"\xde\xad\xbe\xef" * 10) -> None:
    wal_path = db_path + "-wal"
    if os.path.exists(wal_path):
        with open(wal_path, "ab") as handle:
            handle.write(fragment)
            handle.flush()
            os.fsync(handle.fileno())


def run_isolated(script: str, env_root: str, args: list[str] | None = None) -> subprocess.CompletedProcess:
    prelude = f"import sys; sys.path.insert(0, {SRC_DIR!r})\n"
    program = prelude + textwrap.dedent(script)
    return subprocess.run(
        [sys.executable, "-I", "-c", program, *(args or [])],
        cwd=env_root,
        capture_output=True,
        text=True,
        check=False,
        timeout=60,
    )


@pytest.fixture
def paths(tmp_path: Path) -> tuple[str, str]:
    root = str(tmp_path / "tree")
    os.makedirs(root)
    database = str(tmp_path / "state.db")
    return root, database


@pytest.fixture
def store(paths: tuple[str, str]) -> Iterator[SnapshotStore]:
    root, database = paths
    s = SnapshotStore(database, root)
    yield s
    s.close()


@pytest.fixture
def controller(store: SnapshotStore) -> BatchHoldController:
    return BatchHoldController(store)


def seed_tree(store: SnapshotStore, root: str, files: dict[str, str]) -> None:
    for rel, content in files.items():
        write_file(root, rel, content)
    store.reconcile(scan_tree(root))


# -------------------------------------------------------------------------- basic flow


class TestWithholdAndReturn:
    def test_hold_moves_files_and_records_batch(self, paths: tuple[str, str], controller: BatchHoldController) -> None:
        root, _ = paths
        files = {"a.txt": "alpha", "dir/b.txt": "beta-content", "c.txt": "gamma" * 20}
        for rel, content in files.items():
            write_file(root, rel, content)
        controller._store.reconcile(scan_tree(root))  # noqa: SLF001

        batch = controller.withhold(["c.txt", "a.txt", "dir/b.txt"], "req-hold-1")

        assert isinstance(batch.batch_id, int)
        assert batch.status == BATCH_HELD
        assert batch.request_id == "req-hold-1"
        # Caller order is preserved in the result.
        assert batch.paths == ["c.txt", "a.txt", "dir/b.txt"]
        assert [f.path for f in batch.files] == ["c.txt", "a.txt", "dir/b.txt"]
        assert batch.duplicated is False
        assert len(batch.change_seqs) == 3

        # Every original path is gone from the working directory...
        for rel in files:
            assert not os.path.exists(os.path.join(root, rel)), rel
        # ...and the held bytes are preserved byte-for-byte in the private area.
        for item in batch.files:
            assert item.status == "moved"
            assert item.hold_path is not None and os.path.isfile(item.hold_path)
            assert Path(item.hold_path).read_bytes() == files[item.path].encode()
            assert item.size == len(files[item.path].encode())

        # The hold area is a sibling of the root, hence outside the watched tree.
        assert os.path.abspath(batch.hold_root) != os.path.abspath(root)
        assert not os.path.abspath(batch.hold_root).startswith(os.path.abspath(root) + os.sep)

        # The batch is queryable by the returned id and by the request number.
        again = controller.get_batch(batch.batch_id)
        assert again.status == BATCH_HELD and again.paths == batch.paths
        verdict = controller.get_request("req-hold-1")
        assert verdict is not None and verdict.status == "committed"
        assert verdict.batch_id == batch.batch_id and verdict.operation == "withhold"

        # The index current state no longer lists the held files.
        current = controller.store.current_entries()
        assert all(rel not in current for rel in files)

    def test_return_restores_content_and_metadata(self, paths: tuple[str, str], controller: BatchHoldController) -> None:
        root, _ = paths
        files = {"a.txt": "alpha", "dir/b.txt": "beta" * 30}
        for rel, content in files.items():
            write_file(root, rel, content)
        controller._store.reconcile(scan_tree(root))  # noqa: SLF001

        held = controller.withhold(list(files), "hold-req")
        mtimes = {item.path: item.mtime_ns for item in held.files}
        inodes = {}
        for item in held.files:
            inodes[item.path] = os.stat(item.hold_path).st_ino

        returned = controller.return_batch(held.batch_id, "return-req-1")
        assert returned.status == BATCH_RETURNED
        assert returned.return_request_id == "return-req-1"
        assert returned.duplicated is False

        for rel, content in files.items():
            full = os.path.join(root, rel)
            assert os.path.isfile(full), rel
            assert read_file(root, rel) == content.encode()
            st = os.stat(full)
            # rename preserves the inode and the exact mtime/size.
            assert st.st_ino == inodes[rel]
            assert st.st_mtime_ns == mtimes[rel]

        current = controller.store.current_entries()
        for rel in files:
            assert rel in current
            assert current[rel].size == len(files[rel].encode())
            assert current[rel].mtime_ns == mtimes[rel]

        # The batch now reports returned and the return request verdict exists.
        assert controller.get_batch(held.batch_id).status == BATCH_RETURNED
        verdict = controller.get_request("return-req-1")
        assert verdict is not None and verdict.status == "committed"
        assert verdict.operation == "return"

    def test_unknown_batch_and_request_raise(self, controller: BatchHoldController) -> None:
        with pytest.raises(BatchHoldNotFound):
            controller.get_batch(999)
        with pytest.raises(BatchHoldNotFound):
            controller.return_batch(999, "r")
        assert controller.get_request("does-not-exist") is None
        with pytest.raises(BatchHoldNotFound):
            controller.get_batch("not-an-int")


# -------------------------------------------------------------------------- validation


class TestValidation:
    def test_empty_and_malformed_paths_rejected(
        self, paths: tuple[str, str], controller: BatchHoldController
    ) -> None:
        root, _ = paths
        write_file(root, "a.txt", "a")
        controller._store.reconcile(scan_tree(root))  # noqa: SLF001
        for bad in ([], [""] , ["../escape.txt"], ["/abs/path.txt"], ["a/../../b.txt"]):
            with pytest.raises(BatchHoldValidationError):
                controller.withhold(bad, "bad-req")
        with pytest.raises(BatchHoldValidationError):
            controller.withhold(["a.txt"], "")
        with pytest.raises(BatchHoldValidationError):
            controller.withhold(["a.txt"], 123)  # type: ignore[arg-type]
        # No request state was recorded for the rejected calls.
        assert controller.get_request("bad-req") is None
        assert os.path.isfile(os.path.join(root, "a.txt"))

    def test_missing_file_rejected(self, controller: BatchHoldController) -> None:
        with pytest.raises(BatchHoldValidationError, match="no regular file"):
            controller.withhold(["ghost.txt"], "missing-req")
        assert controller.list_batches() == []

    def test_directory_and_symlink_rejected(
        self, paths: tuple[str, str], controller: BatchHoldController
    ) -> None:
        root, _ = paths
        os.makedirs(os.path.join(root, "adir"))
        write_file(root, "real.txt", "x")
        os.symlink("real.txt", os.path.join(root, "link.txt"))
        controller._store.reconcile(scan_tree(root))  # noqa: SLF001

        with pytest.raises(BatchHoldValidationError, match="directory|regular"):
            controller.withhold(["adir"], "dir-req")
        with pytest.raises(BatchHoldValidationError, match="symbolic link|regular"):
            controller.withhold(["link.txt"], "link-req")
        # The regular file is untouched and no batch exists.
        assert os.path.isfile(os.path.join(root, "real.txt"))
        assert controller.list_batches() == []

    def test_duplicate_paths_collapsed(self, paths: tuple[str, str], controller: BatchHoldController) -> None:
        root, _ = paths
        write_file(root, "a.txt", "dup")
        controller._store.reconcile(scan_tree(root))  # noqa: SLF001
        batch = controller.withhold(["a.txt", "a.txt", "./a.txt"], "dup-req")
        assert batch.paths == ["a.txt"]
        assert len(batch.files) == 1


# -------------------------------------------------------------------------- idempotency


class TestRequestIdempotency:
    def test_same_request_id_returns_original_result(
        self, paths: tuple[str, str], controller: BatchHoldController
    ) -> None:
        root, _ = paths
        write_file(root, "a.txt", "a")
        controller._store.reconcile(scan_tree(root))  # noqa: SLF001

        first = controller.withhold(["a.txt"], "rid-1")
        retry = controller.withhold(["a.txt"], "rid-1")
        assert retry.duplicated is True
        assert retry.batch_id == first.batch_id
        assert retry.status == BATCH_HELD
        # The file was not moved twice / no second batch created.
        assert len(controller.list_batches()) == 1
        assert not os.path.exists(os.path.join(root, "a.txt"))

    def test_request_id_bound_to_parameters(
        self, paths: tuple[str, str], controller: BatchHoldController
    ) -> None:
        root, _ = paths
        write_file(root, "a.txt", "a")
        write_file(root, "b.txt", "b")
        controller._store.reconcile(scan_tree(root))  # noqa: SLF001

        controller.withhold(["a.txt"], "bound-rid")
        with pytest.raises(BatchHoldConflict):
            controller.withhold(["b.txt"], "bound-rid")
        with pytest.raises(BatchHoldConflict):
            controller.withhold(["a.txt", "b.txt"], "bound-rid")
        # The original binding still replays.
        replay = controller.withhold(["a.txt"], "bound-rid")
        assert replay.duplicated and replay.paths == ["a.txt"]

    def test_return_uses_fresh_request_and_replays(
        self, paths: tuple[str, str], controller: BatchHoldController
    ) -> None:
        root, _ = paths
        write_file(root, "a.txt", "a")
        controller._store.reconcile(scan_tree(root))  # noqa: SLF001
        batch = controller.withhold(["a.txt"], "hold-rid")

        first_return = controller.return_batch(batch.batch_id, "return-rid")
        assert first_return.duplicated is False
        replay = controller.return_batch(batch.batch_id, "return-rid")
        assert replay.duplicated is True and replay.status == BATCH_RETURNED
        # Reusing the return request id against another batch is a binding error.
        with pytest.raises(BatchHoldConflict):
            controller.return_batch(batch.batch_id, "hold-rid")


# -------------------------------------------------------------------------- return conflicts


class TestReturnConflicts:
    def test_occupied_target_reports_conflict_and_preserves_everything(
        self, paths: tuple[str, str], controller: BatchHoldController
    ) -> None:
        root, _ = paths
        files = {"a.txt": "original-a", "dir/b.txt": "original-b", "c.txt": "original-c"}
        for rel, content in files.items():
            write_file(root, rel, content)
        controller._store.reconcile(scan_tree(root))  # noqa: SLF001
        batch = controller.withhold(list(files), "hold-conf")

        # Another file now occupies one original target.
        occupant = os.path.join(root, "a.txt")
        write_file(root, "a.txt", "intruder-content")
        occupant_stat_before = os.stat(occupant)

        with pytest.raises(BatchReturnConflict) as exc_info:
            controller.return_batch(batch.batch_id, "return-conf-1")
        conflicts = exc_info.value.conflicts
        assert len(conflicts) == 1
        conflict = conflicts[0]
        assert isinstance(conflict, PathConflict)
        assert conflict.path == "a.txt"
        assert conflict.reason == "occupied"
        assert conflict.occupant_type == "file"
        assert exc_info.value.batch_id == batch.batch_id

        # The occupant is byte-for-byte and metadata unchanged (never overwritten).
        assert read_file(root, "a.txt") == b"intruder-content"
        assert os.stat(occupant).st_ino == occupant_stat_before.st_ino
        # The held batch is still held and all its content remains in the hold area.
        assert controller.get_batch(batch.batch_id).status == BATCH_HELD
        for item in controller.get_batch(batch.batch_id).files:
            assert item.status == "moved"
            assert Path(item.hold_path).read_bytes() == files[item.path].encode()
        # The other original paths are still absent.
        assert not os.path.exists(os.path.join(root, "dir", "b.txt"))
        assert not os.path.exists(os.path.join(root, "c.txt"))

        # Repeating the same return request number replays the stored conflict.
        with pytest.raises(BatchReturnConflict) as replay:
            controller.return_batch(batch.batch_id, "return-conf-1")
        assert [c.path for c in replay.value.conflicts] == ["a.txt"]

        # Remove the occupant and return with a NEW request number.
        os.remove(occupant)
        returned = controller.return_batch(batch.batch_id, "return-conf-2")
        assert returned.status == BATCH_RETURNED
        for rel, content in files.items():
            assert read_file(root, rel) == content.encode()

    def test_multiple_conflicts_all_reported(self, paths: tuple[str, str], controller: BatchHoldController) -> None:
        root, _ = paths
        files = {"a.txt": "a", "b.txt": "b", "d/c.txt": "c"}
        for rel, content in files.items():
            write_file(root, rel, content)
        controller._store.reconcile(scan_tree(root))  # noqa: SLF001
        batch = controller.withhold(list(files), "hold-multi")

        write_file(root, "a.txt", "occ-a")
        write_file(root, "b.txt", "occ-b")
        # The held nested file lived under d/; after the withhold the empty d
        # directory remains. Replace it with a regular file to block d/c.txt.
        assert os.path.isdir(os.path.join(root, "d"))
        os.rmdir(os.path.join(root, "d"))
        write_file(root, "d", "parent-blocker")

        with pytest.raises(BatchReturnConflict) as exc_info:
            controller.return_batch(batch.batch_id, "return-multi")
        blocked = {c.path: c.reason for c in exc_info.value.conflicts}
        assert blocked.get("a.txt") == "occupied"
        assert blocked.get("b.txt") == "occupied"
        assert blocked.get("d/c.txt") == "parent_blocked"
        # Nothing was moved back.
        assert controller.get_batch(batch.batch_id).status == BATCH_HELD
        assert read_file(root, "a.txt") == b"occ-a"
        assert read_file(root, "b.txt") == b"occ-b"
        assert read_file(root, "d") == b"parent-blocker"

    def test_return_non_held_batch_rejected(
        self, paths: tuple[str, str], controller: BatchHoldController
    ) -> None:
        root, _ = paths
        write_file(root, "a.txt", "a")
        controller._store.reconcile(scan_tree(root))  # noqa: SLF001
        batch = controller.withhold(["a.txt"], "hold-done")
        controller.return_batch(batch.batch_id, "ret-1")
        with pytest.raises(BatchHoldConflict):
            controller.return_batch(batch.batch_id, "ret-2")


# -------------------------------------------------------------------------- views


class TestViewAtomicity:
    def test_view_between_two_moves_sees_joint_pre_state(
        self, paths: tuple[str, str], store: SnapshotStore, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        root, _ = paths
        paths_list = ["a.txt", "b.txt"]
        for rel in paths_list:
            write_file(root, rel, f"content-{rel}")
        store.reconcile(scan_tree(root))

        before_view = store.create_view("before")
        between_handle: dict[str, object] = {}
        observed: dict[str, bool] = {}
        real_rename = os.rename

        def spy_rename(src: str, dst: str) -> None:
            real_rename(src, dst)
            if not observed:  # after the first physical move only
                view = store.create_view("between-moves")
                snap = view.snapshot_entries()
                observed.update({rel: rel in snap for rel in paths_list})
                between_handle["view"] = view

        monkeypatch.setattr(os, "rename", spy_rename)
        controller = BatchHoldController(store)
        batch = controller.withhold(paths_list, "req-between")
        monkeypatch.undo()

        # The view opened between the two moves saw BOTH paths in pre-state.
        assert observed == {"a.txt": True, "b.txt": True}, observed
        between_view = between_handle["view"]
        assert set(between_view.snapshot_entries()) >= set(paths_list)  # type: ignore[union-attr]

        # A view opened after publication sees both paths in post-state.
        after_view = store.create_view("after")
        assert all(rel not in after_view.snapshot_entries() for rel in paths_list)

        # The pre-opened view kept its original manifest and receives the atomic
        # two-path deletion batch through its change stream.
        assert all(rel in before_view.snapshot_entries() for rel in paths_list)
        records = before_view.read_changes()
        batch_deletes = {
            r.path for r in records if r.source == "batch_hold" and r.operation == "deleted"
        }
        assert batch_deletes == set(paths_list)
        assert batch.status == BATCH_HELD

    def test_concurrent_views_during_batch_are_all_or_nothing(
        self, paths: tuple[str, str]
    ) -> None:
        root, database = paths
        n = 36
        batch_paths = [f"batch/f{i:03d}.txt" for i in range(n)]
        os.makedirs(os.path.join(root, "batch"), exist_ok=True)
        for rel in batch_paths:
            write_file(root, rel, f"batch-{rel}-" + ("z" * 48))
        for i in range(6):
            write_file(root, f"other{i}.txt", f"other-{i}")

        observer = __import__(
            "watchdog.observers.polling", fromlist=["PollingObserver"]
        ).PollingObserver(timeout=POLL_INTERVAL)
        watcher = PersistentDirectoryWatcher(
            root, database, observer=observer, maintenance_interval=None
        )
        watcher.start()
        try:
            wait_until(lambda: all(p in watcher.store.current_entries() for p in batch_paths))
            old_view = watcher.create_view("old")
            old_manifest = dict(old_view.snapshot_entries())

            violations: list[str] = []
            projections: list[int] = []
            stop = threading.Event()
            counter = 0
            lock = threading.Lock()

            def view_factory() -> None:
                nonlocal counter
                while not stop.is_set():
                    with lock:
                        counter += 1
                        name = f"race-{counter}"
                    try:
                        handle = watcher.store.create_view(name)
                        snap = handle.snapshot_entries()
                    except Exception as exc:  # pragma: no cover - recorded
                        violations.append(f"view: {exc}")
                        continue
                    present = sum(1 for p in batch_paths if p in snap)
                    projections.append(present)
                    if present not in (0, n):
                        violations.append(f"{name}: partial {present}/{n}")
                    time.sleep(0.0005)

            vt = threading.Thread(target=view_factory, name="view-factory", daemon=True)
            vt.start()

            # Concurrent maintenance (GC + checkpoint) must not disturb views.
            maint_stop = threading.Event()
            maint_errors: list[Exception] = []

            def maintenance() -> None:
                i = 0
                while not maint_stop.wait(0.03):
                    try:
                        if i % 2 == 0:
                            watcher.store.garbage_collect()
                        else:
                            watcher.store.checkpoint()
                        i += 1
                    except Exception as exc:  # pragma: no cover - recorded
                        maint_errors.append(exc)

            mt = threading.Thread(target=maintenance, name="maint", daemon=True)
            mt.start()

            time.sleep(0.15)
            controller = BatchHoldController(watcher.store)
            batch = controller.withhold(batch_paths, "stress-hold")
            assert batch.status == BATCH_HELD
            time.sleep(0.4)

            stop.set()
            vt.join(timeout=10)
            maint_stop.set()
            mt.join(timeout=10)

            assert not violations, violations[:5]
            assert not maint_errors, maint_errors[:3]
            assert projections, "view factory never ran"
            assert all(p in (0, n) for p in projections)
            # The window must have been observed from both sides.
            assert 0 in projections and n in projections
            # The old view's frozen manifest is untouched.
            assert old_view.snapshot_entries() == old_manifest
            assert all(p in old_view.snapshot_entries() for p in batch_paths)

            # Index converges to the real tree after the observer drains.
            wait_until(
                lambda: watcher.store.current_entries() == independent_manifest(root),
                timeout=15.0,
            )
        finally:
            watcher.close()


# -------------------------------------------------------------------------- live watcher


class TestWatcherInterleaving:
    def test_hold_and_return_with_live_polling_observer(
        self, paths: tuple[str, str]
    ) -> None:
        root, database = paths
        files = {f"import-{i}.txt": f"imported-file-{i}-" + ("m" * 80) for i in range(10)}
        for rel, content in files.items():
            write_file(root, rel, content)

        observer = __import__(
            "watchdog.observers.polling", fromlist=["PollingObserver"]
        ).PollingObserver(timeout=POLL_INTERVAL)
        watcher = PersistentDirectoryWatcher(
            root, database, observer=observer, maintenance_interval=None
        )
        watcher.start()
        try:
            wait_until(lambda: set(files) <= set(watcher.store.current_entries()))
            controller = BatchHoldController(watcher.store)

            batch = controller.withhold(list(files), "watch-hold")
            assert batch.status == BATCH_HELD
            wait_until(
                lambda: watcher.store.current_entries() == independent_manifest(root),
                timeout=15.0,
            )
            current = watcher.store.current_entries()
            assert all(rel not in current for rel in files)

            # A view opened while held shows the joint post-state and can read
            # unrelated changes that happened meanwhile.
            write_file(root, "during-hold.txt", "late-other-path")
            wait_until(lambda: "during-hold.txt" in watcher.store.current_entries())
            held_view = watcher.store.create_view("held-view")
            assert all(rel not in held_view.snapshot_entries() for rel in files)
            assert "during-hold.txt" in held_view.snapshot_entries()

            returned = controller.return_batch(batch.batch_id, "watch-return")
            assert returned.status == BATCH_RETURNED
            for rel, content in files.items():
                assert read_file(root, rel) == content.encode()
            wait_until(
                lambda: watcher.store.current_entries() == independent_manifest(root),
                timeout=15.0,
            )
            assert watcher.store.current_entries() == independent_manifest(root)
            post_view = watcher.store.create_view("post-view")
            assert all(rel in post_view.snapshot_entries() for rel in files)
        finally:
            watcher.close()


# -------------------------------------------------------------------------- HTTP surface


@pytest.fixture
def service(paths: tuple[str, str]) -> Iterator[IndexService]:
    root, database = paths
    svc = IndexService(
        db_path=database,
        root=root,
        role="active",
        port=0,
        enable_observer=False,
        maintenance_interval=None,
    )
    svc.start()
    try:
        yield svc
    finally:
        svc.stop()


class TestServiceHttp:
    def test_http_hold_query_return_and_conflict(self, service: IndexService, paths: tuple[str, str]) -> None:
        root, _ = paths
        write_file(root, "a.txt", "http-a")
        write_file(root, "b.txt", "http-b")
        client = service.client()

        held = client.withhold_batch(["b.txt", "a.txt"], "http-hold-1")
        assert held["status"] == BATCH_HELD
        assert held["paths"] == ["b.txt", "a.txt"]
        bid = held["batch_id"]
        assert isinstance(bid, int)

        fetched = client.get_batch_hold(bid)
        assert fetched["status"] == BATCH_HELD and fetched["file_count"] == 2
        verdict = client.get_hold_request("http-hold-1")
        assert verdict["status"] == "committed" and verdict["batch_id"] == bid
        # The generic request namespace resolves batch request numbers too.
        generic = client.get_request("http-hold-1")
        assert generic["kind"] == "batch_hold"

        # Idempotent replay over HTTP.
        replay = client.withhold_batch(["b.txt", "a.txt"], "http-hold-1")
        assert replay["duplicated"] is True and replay["batch_id"] == bid

        # Occupation conflict maps to 409 with structured conflicts.
        write_file(root, "a.txt", "occupant")
        with pytest.raises(HttpError) as exc:
            client.return_batch_hold(bid, "http-return-1")
        assert exc.value.status == 409
        payload = exc.value.payload
        assert payload["error"] == "batch_return_conflict"
        assert payload["conflicts"][0]["path"] == "a.txt"
        assert payload["conflicts"][0]["reason"] == "occupied"
        # Batch stays held.
        assert client.get_batch_hold(bid)["status"] == BATCH_HELD

        os.remove(os.path.join(root, "a.txt"))
        returned = client.return_batch_hold(bid, "http-return-2")
        assert returned["status"] == BATCH_RETURNED
        assert read_file(root, "a.txt") == b"http-a"
        assert read_file(root, "b.txt") == b"http-b"

    def test_http_error_codes(self, service: IndexService) -> None:
        client = service.client()
        with pytest.raises(HttpError) as bad:
            client.withhold_batch([], "req-empty")
        assert bad.value.status == 400
        with pytest.raises(HttpError) as missing:
            client.get_batch_hold(999)
        assert missing.value.status == 404
        with pytest.raises(HttpError) as req_missing:
            client.get_hold_request("nope")
        assert req_missing.value.status == 404


# -------------------------------------------------------------------------- reopen durability


class TestReopenDurability:
    def test_batch_and_verdict_survive_close_and_reopen(
        self, paths: tuple[str, str]
    ) -> None:
        root, database = paths
        write_file(root, "keep.txt", "durable-content")
        store = SnapshotStore(database, root)
        controller = BatchHoldController(store)
        batch = controller.withhold(["keep.txt"], "durable-hold")
        hold_path = batch.files[0].hold_path
        store.close()

        reopened = SnapshotStore.reopen(database, root)
        try:
            controller2 = BatchHoldController(reopened)
            info = controller2.get_batch(batch.batch_id)
            assert info.status == BATCH_HELD
            assert info.paths == ["keep.txt"]
            assert Path(hold_path).read_bytes() == b"durable-content"
            verdict = controller2.get_request("durable-hold")
            assert verdict is not None and verdict.status == "committed"
            returned = controller2.return_batch(batch.batch_id, "durable-return")
            assert returned.status == BATCH_RETURNED
            assert read_file(root, "keep.txt") == b"durable-content"
        finally:
            reopened.close()


# -------------------------------------------------------------------------- concurrency


class TestConcurrentSameRequest:
    def test_concurrent_identical_requests_execute_once(
        self, paths: tuple[str, str]
    ) -> None:
        root, database = paths
        for i in range(6):
            write_file(root, f"f{i}.txt", f"content-{i}" * 10)
        store = SnapshotStore(database, root)
        controller = BatchHoldController(store)
        try:
            results: list[BatchHold] = []
            errors: list[Exception] = []
            barrier = threading.Barrier(4)

            def worker() -> None:
                try:
                    barrier.wait()
                    results.append(controller.withhold([f"f{i}.txt" for i in range(6)], "shared-rid"))
                except Exception as exc:  # pragma: no cover - reported below
                    errors.append(exc)

            threads = [threading.Thread(target=worker, daemon=True) for _ in range(4)]
            for thread in threads:
                thread.start()
            for thread in threads:
                thread.join(timeout=30)
                assert not thread.is_alive()
            assert not errors, errors
            assert len(results) == 4
            batch_ids = {r.batch_id for r in results}
            assert batch_ids == {1}
            assert sum(1 for r in results if not r.duplicated) == 1
            assert sum(1 for r in results if r.duplicated) == 3
            assert len(controller.list_batches()) == 1
            for i in range(6):
                assert not os.path.exists(os.path.join(root, f"f{i}.txt"))
        finally:
            store.close()


# -------------------------------------------------------------------------- crash recovery


HOLD_CRASH_WORKER = """
import sys, os, signal
sys.path.insert(0, SRC)
work, n, kill_after = sys.argv[1], int(sys.argv[2]), int(sys.argv[3])
root = os.path.join(work, "tree")
db = os.path.join(work, "state.db")
os.makedirs(root, exist_ok=True)
for i in range(n):
    with open(os.path.join(root, f"f{i:03d}.txt"), "w") as fh:
        fh.write(f"content-{i}-" + ("x" * 120))
from watchdog.persistence.store import SnapshotStore
from watchdog.persistence.batch_hold import BatchHoldController
store = SnapshotStore(db, root)
controller = BatchHoldController(store)
real_rename = os.rename
state = {"moves": 0}
def patched(src, dst):
    real_rename(src, dst)
    state["moves"] += 1
    if state["moves"] >= kill_after:
        os.kill(os.getpid(), signal.SIGKILL)
os.rename = patched
controller.withhold([f"f{i:03d}.txt" for i in range(n)], "crash-hold")
print("WORKER_DONE")
"""

RETURN_CRASH_WORKER = """
import sys, os, signal
sys.path.insert(0, SRC)
work, batch_id, kill_after = sys.argv[1], int(sys.argv[2]), int(sys.argv[3])
root = os.path.join(work, "tree")
db = os.path.join(work, "state.db")
from watchdog.persistence.store import SnapshotStore
import watchdog.persistence.batch_hold as bh
store = SnapshotStore(db, root)
controller = bh.BatchHoldController(store)
real = bh.rename_noreplace
state = {"moves": 0}
def patched(src, dst):
    rc = real(src, dst)
    state["moves"] += 1
    if state["moves"] >= kill_after:
        os.kill(os.getpid(), signal.SIGKILL)
    return rc
bh.rename_noreplace = patched
controller.return_batch(batch_id, "crash-return")
print("WORKER_DONE")
"""


class TestCrashRecovery:
    def test_kill_during_withhold_then_torn_wal_recovers(self, tmp_path: Path) -> None:
        work = str(tmp_path / "crash-hold")
        root = os.path.join(work, "tree")
        database = os.path.join(work, "state.db")
        n = 24
        contents = {f"f{i:03d}.txt": f"content-{i}-" + ("x" * 120) for i in range(n)}

        os.makedirs(work, exist_ok=True)
        proc = run_isolated(HOLD_CRASH_WORKER.replace("SRC", repr(SRC_DIR)), work, [work, str(n), "6"])
        assert proc.returncode == -int(signal.SIGKILL), proc.stderr[-2000:]
        partial = [f for f in contents if not os.path.exists(os.path.join(root, f))]
        assert 1 <= len(partial) <= 12

        damage_wal_tail(database)

        store = SnapshotStore(database, root)
        try:
            controller = BatchHoldController(store)  # auto recovery completes forward
            verdict = controller.get_request("crash-hold")
            assert verdict is not None and verdict.status == "committed"
            batch = controller.get_batch(verdict.batch_id)
            assert batch.status == BATCH_HELD
            assert len(batch.paths) == n
            for rel, content in contents.items():
                assert not os.path.exists(os.path.join(root, rel))
                item = next(f for f in batch.files if f.path == rel)
                assert item.status == "moved"
                assert Path(item.hold_path).read_text() == content
            assert all(rel not in store.current_entries() for rel in contents)
            view = store.create_view("post-crash")
            assert all(rel not in view.snapshot_entries() for rel in contents)

            # The same request number replays the recovered verdict.
            replay = controller.withhold(list(contents), "crash-hold")
            assert replay.duplicated and replay.batch_id == batch.batch_id

            # The batch is fully returnable after the crash.
            returned = controller.return_batch(batch.batch_id, "after-crash-return")
            assert returned.status == BATCH_RETURNED
            for rel, content in contents.items():
                assert read_file(root, rel) == content.encode()
        finally:
            store.close()

        # A brand-new process-style reopen still sees the final determination.
        reopened = SnapshotStore.reopen(database, root)
        try:
            controller2 = BatchHoldController(reopened)
            assert controller2.get_request("crash-hold").status == "committed"
            assert controller2.get_request("after-crash-return").status == "committed"
            assert controller2.get_batch(1).status == BATCH_RETURNED
        finally:
            reopened.close()

    def test_kill_during_return_then_torn_wal_recovers(self, tmp_path: Path) -> None:
        work = str(tmp_path / "crash-return")
        root = os.path.join(work, "tree")
        database = os.path.join(work, "state.db")
        n = 24
        contents = {f"r{i:03d}.txt": f"return-content-{i}-" + ("y" * 100) for i in range(n)}
        for rel, content in contents.items():
            write_file(root, rel, content)
        store = SnapshotStore(database, root)
        controller = BatchHoldController(store)
        batch = controller.withhold(list(contents), "setup-hold")
        batch_id = batch.batch_id
        store.close()

        proc = run_isolated(
            RETURN_CRASH_WORKER.replace("SRC", repr(SRC_DIR)),
            work,
            [work, str(batch_id), "9"],
        )
        assert proc.returncode == -int(signal.SIGKILL), proc.stderr[-2000:]
        restored = [f for f in contents if os.path.exists(os.path.join(root, f))]
        assert 1 <= len(restored) <= 15

        damage_wal_tail(database)

        store = SnapshotStore(database, root)
        try:
            controller = BatchHoldController(store)  # resumes the returning saga
            verdict = controller.get_request("crash-return")
            assert verdict is not None and verdict.status == "committed"
            batch = controller.get_batch(batch_id)
            assert batch.status == BATCH_RETURNED
            for rel, content in contents.items():
                assert read_file(root, rel) == content.encode()
                item = next(f for f in batch.files if f.path == rel)
                assert item.status == "returned"
            assert all(rel in store.current_entries() for rel in contents)
            view = store.create_view("post-return-crash")
            assert all(rel in view.snapshot_entries() for rel in contents)
        finally:
            store.close()


# -------------------------------------------------------------------------- surface/aliases


class TestPublicSurface:
    def test_package_exports_and_store_delegates(self, paths: tuple[str, str]) -> None:
        import watchdog.persistence as pkg
        from watchdog.persistence.batch import BatchHoldController as AliasController

        assert pkg.BatchHoldController is BatchHoldController
        assert AliasController is BatchHoldController
        assert issubclass(pkg.BatchReturnConflict, BatchHoldConflict)

        root, database = paths
        write_file(root, "s.txt", "surface")
        store = SnapshotStore(database, root)
        try:
            shared = store.batch_hold
            assert isinstance(shared, BatchHoldController)
            assert store.batch_hold is shared  # cached shared instance
            batch = store.withhold_batch(["s.txt"], "surface-req")
            assert batch.status == BATCH_HELD
            assert store.get_hold_batch(batch.batch_id).batch_id == batch.batch_id
            assert store.get_hold_request("surface-req").status == "committed"
            recovered = store.recover_batch_holds()
            assert recovered == []
            returned = store.return_held_batch(batch.batch_id, "surface-return")
            assert returned.status == BATCH_RETURNED
        finally:
            store.close()
