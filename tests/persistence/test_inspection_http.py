"""HTTP surface tests for the inspection batch/report endpoints.

The same :class:`~watchdog.persistence.inspection.InspectionController`
semantics are exposed over the index service's consumer API; these tests drive
them through real loopback HTTP requests and check the status-code mapping for
conflicts, stalenes, missing results and publish retries.
"""

from __future__ import annotations

import os
import uuid
from collections.abc import Iterator
from types import SimpleNamespace

import pytest

from watchdog.persistence.replication import HttpError
from watchdog.persistence.scanner import TYPE_DIRECTORY, TYPE_FILE, DirEntry
from watchdog.persistence.service import IndexService


def entry(path: str, etype: str = TYPE_FILE, size: int = 1, mtime: int = 1) -> DirEntry:
    return DirEntry(path, etype, size, mtime)


@pytest.fixture
def service(tmp_path: str) -> Iterator[SimpleNamespace]:
    root = os.path.join(tmp_path, "tree")
    os.makedirs(root)
    svc = IndexService(
        db_path=os.path.join(tmp_path, "state.db"),
        root=root,
        logical_root_id=uuid.uuid4().hex,
        role="active",
        port=0,
        enable_observer=False,
        maintenance_interval=None,
    )
    svc.store.reconcile(
        {
            "d": entry("d", TYPE_DIRECTORY, 0, 1),
            "d/a.txt": entry("d/a.txt", size=1, mtime=10),
            "d/sub": entry("d/sub", TYPE_DIRECTORY, 0, 2),
            "d/sub/b.txt": entry("d/sub/b.txt", size=2, mtime=20),
        }
    )
    svc.start()
    try:
        yield SimpleNamespace(service=svc, client=svc.client(), store=svc.store)
    finally:
        svc.stop()


class TestInspectionHttp:
    def test_full_flow_and_status_codes(self, service: SimpleNamespace) -> None:
        client = service.client
        opened = client._request("POST", "/v1/inspections", {"directory": "d"})
        batch_id = opened["batch_id"]
        assert [f["path"] for f in opened["files"]] == ["d/a.txt", "d/sub/b.txt"]
        assert opened["pending"] == ["d/a.txt", "d/sub/b.txt"]

        manifest = client._request("GET", f"/v1/inspections/{batch_id}/manifest")
        assert manifest["stale"] is False
        assert manifest["results"] == {}

        client._request(
            "POST",
            f"/v1/inspections/{batch_id}/results",
            {"batch_id": batch_id, "path": "d/a.txt", "result": "clean"},
        )
        # Identical verdict is accepted; a different one is a 409 conflict.
        client._request(
            "POST",
            f"/v1/inspections/{batch_id}/results",
            {"batch_id": batch_id, "path": "d/a.txt", "result": "clean"},
        )
        with pytest.raises(HttpError) as conflict:
            client._request(
                "POST",
                f"/v1/inspections/{batch_id}/results",
                {"batch_id": batch_id, "path": "d/a.txt", "result": "dirty"},
            )
        assert conflict.value.status == 409
        assert conflict.value.payload["error"] == "inspection_conflict"

        with pytest.raises(HttpError) as missing:
            client._request("POST", f"/v1/inspections/{batch_id}/publish", {"batch_id": batch_id})
        assert missing.value.status == 409
        assert missing.value.payload["error"] == "missing_results"
        assert missing.value.payload["paths"] == ["d/sub/b.txt"]

        client._request(
            "POST",
            f"/v1/inspections/{batch_id}/results",
            {"batch_id": batch_id, "path": "d/sub/b.txt", "result": "clean"},
        )
        first = client._request(
            "POST", f"/v1/inspections/{batch_id}/publish", {"batch_id": batch_id, "publish_key": "k1"}
        )
        retry = client._request(
            "POST", f"/v1/inspections/{batch_id}/publish", {"batch_id": batch_id, "publish_key": "k1"}
        )
        assert retry["report_id"] == first["report_id"]
        assert retry["duplicated"] is True

        report = client._request("GET", f"/v1/reports/{first['report_id']}")
        assert report["results"] == {"d/a.txt": "clean", "d/sub/b.txt": "clean"}
        assert [f["path"] for f in report["files"]] == ["d/a.txt", "d/sub/b.txt"]

        # A changed file marks the batch stale with a non-retryable 409; a
        # continuation opens a new batch.
        service.store.record_change("modified", "d/a.txt", entry("d/a.txt", size=9, mtime=90))
        assert client._request("GET", f"/v1/inspections/{batch_id}/manifest")["stale"] is True
        with pytest.raises(HttpError) as stale:
            client._request(
                "POST", f"/v1/inspections/{batch_id}/publish", {"batch_id": batch_id, "publish_key": "k2"}
            )
        assert stale.value.status == 409
        assert stale.value.payload["error"] == "batch_stale"

        continued = client._request("POST", f"/v1/inspections/{batch_id}/reopen", {"batch_id": batch_id})
        assert continued["batch"]["previous_batch"] == batch_id
        assert continued["carried"] == ["d/sub/b.txt"]
        assert continued["reset"] == {"d/a.txt": "changed"}
        # The published report is untouched by all of this.
        assert client._request("GET", f"/v1/reports/{first['report_id']}")["results"] == {
            "d/a.txt": "clean",
            "d/sub/b.txt": "clean",
        }

    def test_unknown_batch_and_report_are_404(self, service: SimpleNamespace) -> None:
        client = service.client
        with pytest.raises(HttpError) as batch:
            client._request("GET", "/v1/inspections/999/manifest")
        assert batch.value.status == 404
        with pytest.raises(HttpError) as report:
            client._request("GET", "/v1/reports/999")
        assert report.value.status == 404

    def test_invalid_batch_request_is_400(self, service: SimpleNamespace) -> None:
        client = service.client
        with pytest.raises(HttpError) as bad:
            client._request("POST", "/v1/inspections", {"directory": "/absolute"})
        assert bad.value.status == 400
        with pytest.raises(HttpError) as bad_batch:
            client._request("POST", "/v1/inspections/1/results", {"path": "a"})
        assert bad_batch.value.status == 400
