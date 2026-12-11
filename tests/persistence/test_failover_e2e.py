"""Subprocess acceptance test for the full dual-instance fail-over scenario.

Runs ``scripts/dual_instance_e2e.py --quick`` which spawns two independent
index processes, two writer processes, a replication process, reader/acker
processes and request-id clients, interleaves SIGKILL/torn-WAL/maintenance/
restart faults with the switch, and validates ``report.json``.

The scenario takes roughly one minute and spawns many processes, so it is opt-in:

    WATCHDOG_RUN_DUAL_E2E=1 python -m pytest tests/persistence/test_failover_e2e.py -s

The script can also be run directly without pytest::

    python3 scripts/dual_instance_e2e.py --quick --workdir /tmp/dual-e2e
"""

from __future__ import annotations

import json
import os
import subprocess
import sys
from pathlib import Path

import pytest

SCRIPT = Path(__file__).resolve().parents[2] / "scripts" / "dual_instance_e2e.py"

pytestmark = pytest.mark.skipif(
    os.environ.get("WATCHDOG_RUN_DUAL_E2E") != "1",
    reason="set WATCHDOG_RUN_DUAL_E2E=1 to run the multi-process fail-over scenario",
)


def test_dual_instance_e2e_scenario_passes(tmp_path: Path) -> None:
    assert SCRIPT.exists(), f"missing harness script {SCRIPT}"
    workdir = tmp_path / "dual-e2e"
    completed = subprocess.run(
        [sys.executable, str(SCRIPT), "--quick", "--workdir", str(workdir)],
        cwd=str(SCRIPT.parents[1]),
        capture_output=True,
        text=True,
        timeout=360,
        check=False,
    )
    report_path = workdir / "report.json"
    if completed.returncode != 0 or not report_path.exists():
        tail = (completed.stdout or "")[-4000:] + "\n" + (completed.stderr or "")[-4000:]
        pytest.fail(
            f"E2E harness exited {completed.returncode}; report={report_path.exists()}\n{tail}"
        )
    report = json.loads(report_path.read_text(encoding="utf-8"))
    failed = [check for check in report["checks"] if not check["ok"]]
    assert report["ok"] is True, f"failing checks: {json.dumps(failed, indent=2, default=str)[:4000]}"
    assert len(report["checks"]) >= 20
    # The fault injection schedule must actually have exercised every class.
    fault_names = {fault["name"] for fault in report.get("faults", [])}
    for expected in (
        "replicator_sigkill",
        "standby_wal_torn",
        "primary_kill_wal_tail",
        "switch",
        "new_active_kill_wal_tail",
        "retired_primary_restarted",
    ):
        assert expected in fault_names, f"missing injected fault {expected!r}: {sorted(fault_names)}"
