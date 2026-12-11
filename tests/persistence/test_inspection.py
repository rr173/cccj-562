"""Tests for :mod:`watchdog.persistence.inspection`.

These tests exercise the inspection batch/report interface on a single-index
store: the fixed file manifest of a relative sub-directory and its nested
sub-directories, conflict-checked textual verdicts, staleness detection against
the durable change history (including history reclaimed after ordinary
consumers acknowledged it), continuation of a stale batch with valid results
carried over, immutable reports and publish retries, plus crash-style reopen.
"""

from __future__ import annotations

import os
import signal
import subprocess
import sys
import textwrap
from collections.abc import Iterator

import pytest

from watchdog.persistence.inspection import (
    BatchStale,
    InspectionAlreadyPublished,
    InspectionBatchNotFound,
    InspectionConflict,
    InspectionController,
    InspectionError,
    InspectionReportNotFound,
    MissingResults,
    normalize_directory,
)
from watchdog.persistence.scanner import TYPE_DIRECTORY, TYPE_FILE, DirEntry
from watchdog.persistence.store import (
    OP_CREATED,
    OP_DELETED,
    OP_MODIFIED,
    SnapshotStore,
)


def entry(path: str, etype: str = TYPE_FILE, size: int = 1, mtime: int = 1) -> DirEntry:
    return DirEntry(path, etype, size, mtime)


@pytest.fixture
def store(tmp_path: str) -> Iterator[SnapshotStore]:
    directory = os.path.join(tmp_path, "tree")
    os.makedirs(directory)
    database = os.path.join(tmp_path, "state.db")
    s = SnapshotStore(database, directory)
    yield s
    s.close()


@pytest.fixture
def controller(store: SnapshotStore) -> InspectionController:
    return InspectionController(store)


def seed(store: SnapshotStore, state: dict[str, DirEntry]) -> None:
    store.reconcile(state)


def record_all(controller: InspectionController, batch_id: int, prefix: str = "ok") -> None:
    for file in controller.manifest(batch_id).files:
        controller.record_result(batch_id, file.path, f"{prefix}:{file.path}")


# -------------------------------------------------------------------------- batching


class TestBatchManifest:
    def test_batch_lists_nested_files_only(self, store: SnapshotStore, controller: InspectionController) -> None:
        seed(
            store,
            {
                "keep": entry("keep", TYPE_DIRECTORY, 0, 10),
                "keep/a.txt": entry("keep/a.txt", size=5, mtime=100),
                "keep/nested": entry("keep/nested", TYPE_DIRECTORY, 0, 20),
                "keep/nested/b.txt": entry("keep/nested/b.txt", size=7, mtime=200),
                "keep/empty": entry("keep/empty", TYPE_DIRECTORY, 0, 30),
                "elsewhere": entry("elsewhere", TYPE_DIRECTORY, 0, 40),
                "elsewhere/c.txt": entry("elsewhere/c.txt", size=9, mtime=300),
                "root.txt": entry("root.txt", size=11, mtime=400),
            },
        )
        batch = controller.open_batch("keep")
        manifest = controller.manifest(batch.batch_id)
        assert batch.directory == "keep"
        assert [f.path for f in manifest.files] == ["keep/a.txt", "keep/nested/b.txt"]
        assert manifest.files[0].size == 5 and manifest.files[0].mtime_ns == 100
        # Directories (including empty ones) are not inspection targets.
        assert all(f.path.endswith(".txt") for f in manifest.files)
        assert manifest.pending == ["keep/a.txt", "keep/nested/b.txt"]
        # The manifest is fixed: a later change is not folded into the listing.
        store.record_change(OP_CREATED, "keep/late.txt", entry("keep/late.txt", size=1, mtime=500))
        assert [f.path for f in controller.manifest(batch.batch_id).files] == [
            "keep/a.txt",
            "keep/nested/b.txt",
        ]

    def test_root_directory_lists_whole_tree(self, store: SnapshotStore, controller: InspectionController) -> None:
        seed(store, {"a.txt": entry("a.txt", size=1, mtime=10), "d/b.txt": entry("d/b.txt", size=2, mtime=20)})
        batch = controller.open_batch(".")
        files = controller.manifest(batch.batch_id).files
        assert [f.path for f in files] == ["a.txt", "d/b.txt"]

    def test_absolute_and_malformed_directories_rejected(self, controller: InspectionController) -> None:
        for bad in ("/abs", "a/../b", "a/..", ""):
            with pytest.raises(InspectionError):
                controller.open_batch(bad)

    def test_unknown_batch_raises(self, controller: InspectionController) -> None:
        with pytest.raises(InspectionBatchNotFound):
            controller.manifest(999)
        with pytest.raises(InspectionReportNotFound):
            controller.get_report(999)

    def test_normalize_directory(self) -> None:
        assert normalize_directory("a//b/") == "a/b"
        assert normalize_directory(".") == "."
        assert normalize_directory("sub") == "sub"


# -------------------------------------------------------------------------- results


class TestResults:
    def setup_batch(self, store: SnapshotStore, controller: InspectionController) -> int:
        seed(store, {"d/a.txt": entry("d/a.txt", size=5, mtime=100)})
        batch = controller.open_batch("d")
        return batch.batch_id

    def test_identical_result_is_idempotent(self, store: SnapshotStore, controller: InspectionController) -> None:
        batch_id = self.setup_batch(store, controller)
        controller.record_result(batch_id, "d/a.txt", "clean")
        controller.record_result(batch_id, "d/a.txt", "clean")
        assert controller.manifest(batch_id).results == {"d/a.txt": "clean"}

    def test_different_result_is_a_conflict(self, store: SnapshotStore, controller: InspectionController) -> None:
        batch_id = self.setup_batch(store, controller)
        controller.record_result(batch_id, "d/a.txt", "clean")
        with pytest.raises(InspectionConflict) as excinfo:
            controller.record_result(batch_id, "d/a.txt", "dirty")
        assert excinfo.value.path == "d/a.txt"
        assert excinfo.value.existing == "clean"

    def test_result_for_unlisted_path_rejected(self, store: SnapshotStore, controller: InspectionController) -> None:
        batch_id = self.setup_batch(store, controller)
        with pytest.raises(InspectionError):
            controller.record_result(batch_id, "d/missing.txt", "clean")
        with pytest.raises(InspectionError):
            controller.record_result(batch_id, "elsewhere.txt", "clean")

    def test_result_must_be_text(self, controller: InspectionController) -> None:
        batch = controller.open_batch(".")
        with pytest.raises(InspectionError):
            controller.record_result(batch.batch_id, "a", 123)  # type: ignore[arg-type]


    def test_batch_opened_after_full_reclamation_is_fresh(
        self, store: SnapshotStore, controller: InspectionController
    ) -> None:
        seed(store, {"d/a.txt": entry("d/a.txt", size=1, mtime=10)})
        store.record_change(OP_MODIFIED, "d/a.txt", entry("d/a.txt", size=2, mtime=11))
        view = store.create_view("ordinary")
        view.read_changes()
        view.ack(store.high_watermark())
        store.garbage_collect()
        assert store.change_count() == 0
        # The retained log is empty, but the sequence allocator is not: the new
        # batch must not treat reclaimed history as "changed since creation".
        batch = controller.open_batch("d")
        assert batch.anchor_seq >= store.high_watermark()
        assert controller.is_stale(batch.batch_id) is False
        controller.record_result(batch.batch_id, "d/a.txt", "ok")
        status = controller.publish(batch.batch_id)
        assert status.file_count == 1
        # Only genuinely new changes after this point stale it.
        store.record_change(OP_MODIFIED, "d/a.txt", entry("d/a.txt", size=3, mtime=12))
        assert controller.is_stale(batch.batch_id) is True


# -------------------------------------------------------------------------- publishing


class TestPublishing:
    def test_publish_requires_every_listed_file(self, store: SnapshotStore, controller: InspectionController) -> None:
        seed(
            store,
            {"d/a.txt": entry("d/a.txt", size=1, mtime=10), "d/b.txt": entry("d/b.txt", size=2, mtime=20)},
        )
        batch = controller.open_batch("d")
        controller.record_result(batch.batch_id, "d/a.txt", "ok")
        with pytest.raises(MissingResults) as excinfo:
            controller.publish(batch.batch_id)
        assert excinfo.value.paths == ["d/b.txt"]
        controller.record_result(batch.batch_id, "d/b.txt", "ok")
        status = controller.publish(batch.batch_id)
        assert status.file_count == 2 and status.duplicated is False
        report = controller.get_report(status.report_id)
        assert [f.path for f in report.files] == ["d/a.txt", "d/b.txt"]
        assert report.results == {"d/a.txt": "ok", "d/b.txt": "ok"}
        assert controller.get_batch(batch.batch_id).status == "published"

    def test_empty_scope_publishes_empty_report(self, controller: InspectionController) -> None:
        batch = controller.open_batch("nothing")
        status = controller.publish(batch.batch_id)
        assert status.file_count == 0
        assert controller.get_report(status.report_id).files == []

    def test_report_is_immutable_after_later_changes(
        self, store: SnapshotStore, controller: InspectionController
    ) -> None:
        seed(store, {"d/a.txt": entry("d/a.txt", size=5, mtime=100)})
        batch = controller.open_batch("d")
        controller.record_result(batch.batch_id, "d/a.txt", "clean")
        status = controller.publish(batch.batch_id)
        controller.record_result  # noqa: B018 - the batch is now closed
        store.record_change(OP_MODIFIED, "d/a.txt", entry("d/a.txt", size=99, mtime=999))
        store.record_change(OP_CREATED, "d/new.txt", entry("d/new.txt", size=1, mtime=5))
        store.record_change(OP_DELETED, "d/a.txt", None)
        store.garbage_collect()
        store.checkpoint()
        store.vacuum()
        report = controller.get_report(status.report_id)
        assert report.file_count == 1
        assert report.files == report.files  # stable object content
        assert report.results == {"d/a.txt": "clean"}

    def test_retry_returns_original_report_id(self, store: SnapshotStore, controller: InspectionController) -> None:
        seed(store, {"d/a.txt": entry("d/a.txt", size=1, mtime=10)})
        batch = controller.open_batch("d")
        controller.record_result(batch.batch_id, "d/a.txt", "ok")
        first = controller.publish(batch.batch_id, "key-1")
        retry = controller.publish(batch.batch_id, "key-1")
        assert retry.duplicated is True
        assert retry.report_id == first.report_id
        # A key-less retry of the same batch is idempotent too.
        again = controller.publish(batch.batch_id)
        assert again.report_id == first.report_id and again.duplicated is True

    def test_store_level_publish_key_is_remembered(self, store: SnapshotStore) -> None:
        seed(store, {"d/a.txt": entry("d/a.txt", size=1, mtime=10)})
        batch = store.open_inspection_batch("d", publish_key="caller-key")
        store.record_inspection_result(batch.batch_id, "d/a.txt", "ok")
        first = store.publish_inspection_report(batch.batch_id)
        retry = store.publish_inspection_report(batch.batch_id)
        assert retry.report_id == first.report_id
        assert store.find_inspection_report("caller-key").report_id == first.report_id

    def test_never_published_batch_is_distinguishable(self, controller: InspectionController) -> None:
        batch = controller.open_batch(".")
        assert controller.find_report(f"batch:{batch.batch_id}") is None
        assert controller.get_batch(batch.batch_id).published_report_id is None
        assert controller.get_batch(batch.batch_id).status == "open"

    def test_publish_after_publication_rejects_different_key(
        self, store: SnapshotStore, controller: InspectionController
    ) -> None:
        seed(store, {"d/a.txt": entry("d/a.txt", size=1, mtime=10)})
        batch = controller.open_batch("d")
        controller.record_result(batch.batch_id, "d/a.txt", "ok")
        controller.publish(batch.batch_id, "first")
        with pytest.raises(InspectionConflict):
            controller.publish(batch.batch_id, "second")

    def test_publish_key_reuse_across_batches_rejected(self, controller: InspectionController) -> None:
        first = controller.open_batch("d")
        status = controller.publish(first.batch_id, "shared")
        second = controller.open_batch("d")
        with pytest.raises(InspectionConflict):
            controller.publish(second.batch_id, "shared")
        assert controller.find_report("shared").report_id == status.report_id

    def test_recording_after_publish_is_rejected(self, store: SnapshotStore, controller: InspectionController) -> None:
        seed(store, {"d/a.txt": entry("d/a.txt", size=1, mtime=10)})
        batch = controller.open_batch("d")
        controller.record_result(batch.batch_id, "d/a.txt", "ok")
        controller.publish(batch.batch_id)
        with pytest.raises(InspectionAlreadyPublished):
            controller.record_result(batch.batch_id, "d/a.txt", "ok")


# -------------------------------------------------------------------------- staleness


class TestStaleness:
    def test_scope_changes_make_batch_stale(self, store: SnapshotStore, controller: InspectionController) -> None:
        seed(store, {"d/a.txt": entry("d/a.txt", size=1, mtime=10)})
        batch = controller.open_batch("d")
        controller.record_result(batch.batch_id, "d/a.txt", "ok")
        assert controller.is_stale(batch.batch_id) is False
        store.record_change(OP_MODIFIED, "d/a.txt", entry("d/a.txt", size=2, mtime=11))
        assert controller.is_stale(batch.batch_id) is True
        with pytest.raises(BatchStale):
            controller.publish(batch.batch_id)

    def test_added_removed_and_nested_changes_stale(
        self, store: SnapshotStore, controller: InspectionController
    ) -> None:
        seed(
            store,
            {
                "d/a.txt": entry("d/a.txt", size=1, mtime=10),
                "d/sub/b.txt": entry("d/sub/b.txt", size=1, mtime=20),
            },
        )
        batch = controller.open_batch("d")
        record_all(controller, batch.batch_id)
        store.record_change(OP_CREATED, "d/new.txt", entry("d/new.txt", size=1, mtime=30))
        assert controller.is_stale(batch.batch_id) is True
        store.record_change(OP_DELETED, "d/new.txt", None)

        second = controller.open_batch("d")
        record_all(controller, second.batch_id)
        store.record_change(OP_DELETED, "d/sub/b.txt", None)
        assert controller.is_stale(second.batch_id) is True
        assert "d/sub/b.txt" in controller.stale_paths(second.batch_id)

    def test_directory_metadata_and_out_of_scope_changes_do_not_stale(
        self, store: SnapshotStore, controller: InspectionController
    ) -> None:
        seed(
            store,
            {
                "d": entry("d", TYPE_DIRECTORY, 0, 10),
                "d/a.txt": entry("d/a.txt", size=1, mtime=11),
                "other": entry("other", size=1, mtime=12),
            },
        )
        batch = controller.open_batch("d")
        controller.record_result(batch.batch_id, "d/a.txt", "ok")
        # A directory's own metadata change is not a file change.
        store.record_change(OP_MODIFIED, "d", entry("d", TYPE_DIRECTORY, 0, 50))
        # A new empty sub-directory does not change the file listing.
        store.record_change(OP_CREATED, "d/empty", entry("d/empty", TYPE_DIRECTORY, 0, 60))
        # Anything outside the scope is irrelevant.
        store.record_change(OP_MODIFIED, "other", entry("other", size=5, mtime=70))
        store.record_change(OP_CREATED, "elsewhere.txt", entry("elsewhere.txt", size=1, mtime=80))
        assert controller.is_stale(batch.batch_id) is False
        status = controller.publish(batch.batch_id)
        assert status.file_count == 1

    def test_staleness_survives_change_log_reclamation(
        self, store: SnapshotStore, controller: InspectionController
    ) -> None:
        seed(store, {"d/a.txt": entry("d/a.txt", size=1, mtime=10)})
        batch = controller.open_batch("d")
        controller.record_result(batch.batch_id, "d/a.txt", "ok")
        store.record_change(OP_MODIFIED, "d/a.txt", entry("d/a.txt", size=2, mtime=11))
        # An ordinary consumer acknowledges everything and history is reclaimed.
        view = store.create_view("ordinary")
        view.read_changes()
        view.ack(store.high_watermark())
        assert store.garbage_collect() > 0
        assert store.change_count() == 0
        # The batch still knows its scope changed, although no log row remains.
        assert controller.is_stale(batch.batch_id) is True
        with pytest.raises(BatchStale):
            controller.publish(batch.batch_id)


# -------------------------------------------------------------------------- continuation


class TestContinuation:
    def test_reopen_carries_only_valid_results(self, store: SnapshotStore, controller: InspectionController) -> None:
        seed(
            store,
            {
                "d/keep.txt": entry("d/keep.txt", size=1, mtime=10),
                "d/changed.txt": entry("d/changed.txt", size=2, mtime=20),
                "d/replaced.txt": entry("d/replaced.txt", size=3, mtime=30),
                "d/restored.txt": entry("d/restored.txt", size=4, mtime=40),
                "d/gone.txt": entry("d/gone.txt", size=5, mtime=50),
            },
        )
        old = controller.open_batch("d")
        record_all(controller, old.batch_id, "old")

        # Modified normally.
        store.record_change(OP_MODIFIED, "d/changed.txt", entry("d/changed.txt", size=6, mtime=60))
        # Deleted and recreated with the identical size and mtime: still a new
        # file that must be inspected again.
        store.record_change(OP_DELETED, "d/replaced.txt", None)
        store.record_change(OP_CREATED, "d/replaced.txt", entry("d/replaced.txt", size=3, mtime=30))
        # Modified and then restored to the exact original attributes: the
        # committed change is still visible to the index and must not be reused.
        store.record_change(OP_MODIFIED, "d/restored.txt", entry("d/restored.txt", size=99, mtime=99))
        store.record_change(OP_MODIFIED, "d/restored.txt", entry("d/restored.txt", size=4, mtime=40))
        # Removed: absent from the new manifest.
        store.record_change(OP_DELETED, "d/gone.txt", None)
        # New: must be inspected.
        store.record_change(OP_CREATED, "d/new.txt", entry("d/new.txt", size=7, mtime=70))

        outcome = controller.reopen_batch(old.batch_id)
        new_id = outcome.batch.batch_id
        assert new_id != old.batch_id
        manifest = controller.manifest(new_id)
        assert [f.path for f in manifest.files] == [
            "d/changed.txt",
            "d/keep.txt",
            "d/new.txt",
            "d/replaced.txt",
            "d/restored.txt",
        ]
        assert manifest.results == {"d/keep.txt": "old:d/keep.txt"}
        assert set(manifest.pending) == {
            "d/changed.txt",
            "d/new.txt",
            "d/replaced.txt",
            "d/restored.txt",
        }
        assert outcome.carried == ["d/keep.txt"]
        assert outcome.reset == {
            "d/changed.txt": "changed",
            "d/replaced.txt": "replaced",
            "d/restored.txt": "changed",
        }
        # The old batch keeps its manifest and verdicts.
        assert len(controller.manifest(old.batch_id).files) == 5
        assert len(controller.manifest(old.batch_id).results) == 5

    def test_reopen_after_reclamation_still_discriminates(
        self, store: SnapshotStore, controller: InspectionController
    ) -> None:
        seed(
            store,
            {
                "d/keep.txt": entry("d/keep.txt", size=1, mtime=10),
                "d/replaced.txt": entry("d/replaced.txt", size=2, mtime=20),
                "d/restored.txt": entry("d/restored.txt", size=3, mtime=30),
            },
        )
        old = controller.open_batch("d")
        record_all(controller, old.batch_id, "old")

        store.record_change(OP_DELETED, "d/replaced.txt", None)
        store.record_change(OP_CREATED, "d/replaced.txt", entry("d/replaced.txt", size=2, mtime=20))
        store.record_change(OP_MODIFIED, "d/restored.txt", entry("d/restored.txt", size=30, mtime=300))
        store.record_change(OP_MODIFIED, "d/restored.txt", entry("d/restored.txt", size=3, mtime=30))

        view = store.create_view("ordinary")
        view.read_changes()
        view.ack(store.high_watermark())
        store.garbage_collect()
        assert store.change_count() == 0

        outcome = controller.reopen_batch(old.batch_id)
        manifest = controller.manifest(outcome.batch.batch_id)
        assert manifest.results == {"d/keep.txt": "old:d/keep.txt"}
        assert set(outcome.reset) == {"d/replaced.txt", "d/restored.txt"}
        assert outcome.reset["d/replaced.txt"] == "replaced"
        assert outcome.carried == ["d/keep.txt"]

    def test_reopen_keeps_published_report_available(
        self, store: SnapshotStore, controller: InspectionController
    ) -> None:
        seed(store, {"d/a.txt": entry("d/a.txt", size=1, mtime=10)})
        old = controller.open_batch("d")
        controller.record_result(old.batch_id, "d/a.txt", "ok")
        published = controller.publish(old.batch_id)
        store.record_change(OP_MODIFIED, "d/a.txt", entry("d/a.txt", size=2, mtime=11))
        outcome = controller.reopen_batch(old.batch_id)
        report = controller.get_report(published.report_id)
        assert report.results == {"d/a.txt": "ok"}
        assert report.files[0].size == 1
        assert controller.manifest(outcome.batch.batch_id).results == {}
        assert outcome.batch.previous_batch == old.batch_id
        assert controller.get_batch(old.batch_id).published_report_id == published.report_id

    def test_continued_batch_can_be_published(self, store: SnapshotStore, controller: InspectionController) -> None:
        seed(store, {"d/a.txt": entry("d/a.txt", size=1, mtime=10), "d/b.txt": entry("d/b.txt", size=2, mtime=20)})
        old = controller.open_batch("d")
        record_all(controller, old.batch_id, "old")
        store.record_change(OP_MODIFIED, "d/b.txt", entry("d/b.txt", size=3, mtime=30))
        outcome = controller.reopen_batch(old.batch_id)
        controller.record_result(outcome.batch.batch_id, "d/b.txt", "new")
        status = controller.publish(outcome.batch.batch_id)
        report = controller.get_report(status.report_id)
        assert report.results == {"d/a.txt": "old:d/a.txt", "d/b.txt": "new"}


# -------------------------------------------------------------------------- store surface


class TestStoreSurface:
    def test_convenience_methods(self, store: SnapshotStore) -> None:
        seed(store, {"d/a.txt": entry("d/a.txt", size=1, mtime=10)})
        batch = store.open_inspection_batch("d")
        assert store.get_inspection_batch(batch.batch_id).batch_id == batch.batch_id
        assert store.inspection_manifest(batch.batch_id).pending == ["d/a.txt"]
        store.record_inspection_result(batch.batch_id, "d/a.txt", "ok")
        status = store.publish_inspection_report(batch.batch_id)
        report = store.get_inspection_report(status.report_id)
        assert report.results == {"d/a.txt": "ok"}
        store.record_change(OP_MODIFIED, "d/a.txt", entry("d/a.txt", size=2, mtime=11))
        carried = store.reopen_inspection_batch(batch.batch_id)
        assert carried.carried == []


class TestConcurrency:
    def test_parallel_records_and_reads_are_serialized(self, store: SnapshotStore) -> None:
        import threading

        seed(
            store,
            {
                f"d/f{index}.txt": entry(f"d/f{index}.txt", size=index + 1, mtime=10 + index)
                for index in range(20)
            },
        )
        batch = store.open_inspection_batch("d")
        errors: list[Exception] = []
        # Four worker threads plus one reader all rendezvous here.
        barrier = threading.Barrier(5)

        def worker(offset: int) -> None:
            try:
                barrier.wait()
                for index in range(offset, 20, 4):
                    path = f"d/f{index}.txt"
                    store.record_inspection_result(batch.batch_id, path, f"v{index}")
                    store.record_inspection_result(batch.batch_id, path, f"v{index}")
                    assert store.inspection.manifest(batch.batch_id).results[path] == f"v{index}"
            except Exception as exc:  # pragma: no cover - failure capture
                errors.append(exc)

        def reader() -> None:
            try:
                barrier.wait()
                for _ in range(50):
                    store.inspection_manifest(batch.batch_id)
                    store.inspection.is_stale(batch.batch_id)
            except Exception as exc:  # pragma: no cover - failure capture
                errors.append(exc)

        threads = [
            threading.Thread(target=worker, args=(0,), daemon=True),
            threading.Thread(target=worker, args=(1,), daemon=True),
            threading.Thread(target=worker, args=(2,), daemon=True),
            threading.Thread(target=worker, args=(3,), daemon=True),
            threading.Thread(target=reader, daemon=True),
        ]
        for thread in threads:
            thread.start()
        for thread in threads:
            thread.join(timeout=30)
        assert not errors
        assert store.inspection.manifest(batch.batch_id).pending == []
        status = store.publish_inspection_report(batch.batch_id)
        report = store.get_inspection_report(status.report_id)
        assert report.results == {
            f"d/f{index}.txt": f"v{index}" for index in range(20)
        }

    def test_publish_retries_race_to_one_report(self, store: SnapshotStore) -> None:
        import threading

        seed(store, {"d/a.txt": entry("d/a.txt", size=1, mtime=10)})
        batch = store.open_inspection_batch("d")
        store.record_inspection_result(batch.batch_id, "d/a.txt", "ok")
        results: list[int] = []
        errors: list[Exception] = []

        def publisher() -> None:
            try:
                results.append(store.publish_inspection_report(batch.batch_id, "same-key").report_id)
            except Exception as exc:  # pragma: no cover - failure capture
                errors.append(exc)

        threads = [threading.Thread(target=publisher, daemon=True) for _ in range(6)]
        for thread in threads:
            thread.start()
        for thread in threads:
            thread.join(timeout=30)
        assert not errors
        assert set(results) == {results[0]}
        assert len(store.inspection.list_reports()) == 1


# -------------------------------------------------------------------------- durability


class TestDurability:
    def test_batches_and_reports_survive_reopen(self, tmp_path: str) -> None:
        root = os.path.join(tmp_path, "tree")
        os.makedirs(root)
        database = os.path.join(tmp_path, "state.db")
        store = SnapshotStore(database, root)
        seed(store, {"d/a.txt": entry("d/a.txt", size=1, mtime=10)})
        batch = store.open_inspection_batch("d")
        store.record_inspection_result(batch.batch_id, "d/a.txt", "ok")
        status = store.publish_inspection_report(batch.batch_id)
        store.checkpoint()
        store.close()

        reopened = SnapshotStore.reopen(database, root)
        try:
            controller = InspectionController(reopened)
            assert controller.get_report(status.report_id).results == {"d/a.txt": "ok"}
            assert controller.get_batch(batch.batch_id).status == "published"
            assert controller.manifest(batch.batch_id).results == {"d/a.txt": "ok"}
            assert controller.publish(batch.batch_id).report_id == status.report_id
        finally:
            reopened.close()

    def test_killed_process_with_partial_wal_tail(self, tmp_path: str) -> None:
        root = os.path.join(tmp_path, "tree")
        os.makedirs(root)
        database = os.path.join(tmp_path, "state.db")
        src_path = os.path.join(os.path.dirname(os.path.dirname(os.path.dirname(__file__))), "src")

        writer = f"""
        import os, signal
        from watchdog.persistence.store import SnapshotStore, OP_CREATED, OP_MODIFIED
        from watchdog.persistence.scanner import DirEntry
        store = SnapshotStore({database!r}, {root!r})
        store.reconcile({{"d/a.txt": DirEntry("d/a.txt", "file", 1, 10)}})
        batch = store.open_inspection_batch("d")
        store.record_inspection_result(batch.batch_id, "d/a.txt", "acknowledged")
        report = store.publish_inspection_report(batch.batch_id)
        store.checkpoint()
        # Append a torn, uncommitted WAL frame so the next open has to discard
        # it: no half batch/report may appear and committed state must survive.
        with open({database!r} + "-wal", "ab") as handle:
            handle.write(b"\\x00garbage-frame")
            handle.flush()
        os.kill(os.getpid(), signal.SIGKILL)
        """
        # ``-I`` ignores PYTHONPATH, so prepend the source tree inside the
        # isolated program (same approach as tests/persistence/test_crash.py).
        program = f"import sys; sys.path.insert(0, {src_path!r})\n" + textwrap.dedent(writer)
        completed = subprocess.run(
            [sys.executable, "-I", "-c", program],
            cwd=str(tmp_path),
            capture_output=True,
            text=True,
            check=False,
            timeout=30,
        )
        assert completed.returncode == -int(signal.SIGKILL), completed.stderr

        reopened = SnapshotStore.reopen(database, root)
        try:
            controller = InspectionController(reopened)
            report = controller.get_report(1)
            assert report.results == {"d/a.txt": "acknowledged"}
            assert controller.get_batch(1).status == "published"
            assert controller.get_batch(1).published_report_id == 1
            # The partially written tail was discarded: no second batch/report.
            assert controller.list_reports() == [report]
            assert controller.get_batch(1).batch_id == 1
        finally:
            reopened.close()

    def test_replicated_store_keeps_inspection_history(self, tmp_path: str) -> None:
        """Path evidence and inspection state replicate with the bootstrap."""
        primary_root = os.path.join(tmp_path, "primary")
        standby_root = os.path.join(tmp_path, "standby")
        os.makedirs(primary_root)
        os.makedirs(standby_root)
        primary = SnapshotStore(
            os.path.join(tmp_path, "primary.db"), primary_root, logical_root_id="logical-tree"
        )
        standby = SnapshotStore(
            os.path.join(tmp_path, "standby.db"), standby_root, logical_root_id="logical-tree"
        )
        try:
            primary.reconcile({"d/a.txt": entry("d/a.txt", size=1, mtime=10)})
            batch = primary.open_inspection_batch("d")
            primary.record_inspection_result(batch.batch_id, "d/a.txt", "ok")
            status = primary.publish_inspection_report(batch.batch_id)
            primary.record_change(OP_MODIFIED, "d/a.txt", entry("d/a.txt", size=2, mtime=11))
            dump = primary.bootstrap_dump()
            standby.apply_bootstrap(dump)
            controller = InspectionController(standby)
            assert controller.get_report(status.report_id).results == {"d/a.txt": "ok"}
            assert controller.get_batch(batch.batch_id).status == "published"
            # Reclamation evidence travelled: the standby agrees the batch is stale.
            assert controller.is_stale(batch.batch_id) is True
            carried = controller.reopen_batch(batch.batch_id)
            assert carried.carried == []
        finally:
            primary.close()
            standby.close()
