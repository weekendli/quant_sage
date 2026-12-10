"""Bounded owner-startup and background recovery tests."""

from __future__ import annotations

import copy
import json
import socket
import subprocess
import sys
import time
from pathlib import Path

import pytest

from quantsage_discovery.research.rpc import rpc_call
from quantsage_discovery.research.service import ResearchService
from tests.research_execution_fixtures import make_execution_environment


def _submit(service, request, key: str) -> dict:
    plan = service.plan_run(request)
    return service.submit_run(
        request,
        request_key=key,
        expected_plan_hash=plan["plan_hash"],
    )


def _receipt_root(tmp_path: Path) -> Path:
    return tmp_path / "artifacts" / ".receipts" / "research"


def test_startup_candidates_exclude_terminal_runs_and_scope_receipt_scan(tmp_path) -> None:
    registry, service, _, _, request = make_execution_environment(tmp_path)
    try:
        completed = _submit(service, request, "completed-before-restart")
        service.execute_run(completed["run_id"])
        pending = _submit(service, request, "pending-before-restart")
        stage_run_id = registry._call(lambda connection: connection.execute(
            "SELECT stage_run_id FROM stage_runs WHERE run_id=? "
            "ORDER BY registry_order LIMIT 1",
            (pending["run_id"],),
        ).fetchone()[0])
        registry._call(lambda connection: connection.execute(
            "UPDATE stage_runs SET status='RUNNING' WHERE stage_run_id=?",
            (stage_run_id,),
        ))

        terminal_receipt = (
            _receipt_root(tmp_path) / completed["run_id"] / "invalid-work.attempt-1.json"
        )
        terminal_receipt.parent.mkdir(parents=True, exist_ok=True)
        terminal_receipt.write_text('{"schema_version":"invalid"}\n', encoding="utf-8")

        result = service.recover_startup_candidates()

        assert result["candidate_run_ids"] == [pending["run_id"]]
        assert result["runs"] == [{
            "run_id": pending["run_id"],
            "stage_runs_reconciled": 1,
        }]
        stage = registry.get_stage_run_by_id(stage_run_id)
        assert stage["status"] == "FAILED"
        assert stage["error"]["code"] == "INTERRUPTED"
        assert terminal_receipt.is_file()
    finally:
        registry.close()


def test_historical_recovery_cursor_is_persistent_and_bounded(tmp_path) -> None:
    registry, service, _, _, request = make_execution_environment(tmp_path)
    try:
        first = _submit(service, request, "history-first")
        second_request = copy.deepcopy(request)
        second_request["selected_item_ids"] = ["window"]
        second = _submit(service, second_request, "history-second")

        page = service.recover_historical_run_page(max_runs=1)

        assert page["complete"] is False
        assert page["runs_recovered"] == 1
        assert page["cursor"]
        cursor_path = tmp_path / "artifacts" / ".recovery" / "research_historical_runs.json"
        cursor = json.loads(cursor_path.read_text(encoding="utf-8"))
        assert cursor["schema_version"] == "research_historical_recovery_v1"
        assert cursor["last_run_id"] == page["cursor"]

        remaining = service.recover_historical_run_page(max_runs=1)
        assert remaining["complete"] is True
        assert remaining["runs_recovered"] == 1
        assert page["cursor"] in {first["run_id"], second["run_id"]}
    finally:
        registry.close()


def test_historical_completed_state_skips_and_only_processes_new_runs(
    tmp_path, monkeypatch,
) -> None:
    registry, service, _, _, request = make_execution_environment(tmp_path)
    try:
        _submit(service, request, "history-skip-first")
        second_request = copy.deepcopy(request)
        second_request["selected_item_ids"] = ["window"]
        _submit(service, second_request, "history-skip-second")
        while True:
            page = service.recover_historical_run_page(max_runs=1)
            if page["complete"]:
                break

        calls: list[list[str]] = []
        executor = service._recovery_executor(None)
        monkeypatch.setattr(
            executor,
            "_recover_run_ids",
            lambda run_ids: calls.append(list(run_ids)) or [],
        )
        skipped = service.recover_historical_run_page(max_runs=1)
        assert skipped["complete"] is True
        assert skipped["skipped_complete"] is True
        assert calls == []

        third_request = copy.deepcopy(request)
        third_request["selected_item_ids"] = ["summary"]
        third = _submit(service, third_request, "history-skip-third")
        new_page = service.recover_historical_run_page(max_runs=1)
        assert new_page["complete"] is True
        assert new_page["skipped_complete"] is False
        assert calls == [[third["run_id"]]]
        state = json.loads(
            (tmp_path / "artifacts" / ".recovery" /
             "research_historical_runs.json").read_text(encoding="utf-8")
        )
        assert third["run_id"] in state["processed_run_ids"]
    finally:
        registry.close()


def test_orphan_receipt_scan_resumes_from_durable_cursor(tmp_path) -> None:
    registry, service, _, _, _ = make_execution_environment(tmp_path)
    try:
        root = _receipt_root(tmp_path) / "orphan-run"
        root.mkdir(parents=True)
        for index in range(5):
            (root / f"orphan-{index}.attempt-1.json").write_text(
                '{"schema_version":"invalid"}\n',
                encoding="utf-8",
            )
        known = set(registry.list_research_run_ids())

        first = service.scan_orphan_receipts(known_run_ids=known, max_files=2)
        assert first["complete"] is False
        assert first["files_quarantined"] == 2
        cursor_path = tmp_path / "artifacts" / ".recovery" / "research_orphan_receipts.json"
        cursor = json.loads(cursor_path.read_text(encoding="utf-8"))
        assert cursor["last_path"]

        total = first["files_quarantined"]
        while True:
            page = service.scan_orphan_receipts(known_run_ids=known, max_files=2)
            total += page["files_quarantined"]
            if page["complete"]:
                break
        assert total == 5
        assert not list(root.glob("*.json"))
    finally:
        registry.close()


def test_receipt_inventory_avoids_global_rglob_and_detects_new_files(
    tmp_path, monkeypatch,
) -> None:
    registry, service, _, _, _ = make_execution_environment(tmp_path)
    try:
        root = _receipt_root(tmp_path) / "orphan-run"
        root.mkdir(parents=True)
        for index in range(5):
            (root / f"orphan-{index}.attempt-1.json").write_text(
                '{"schema_version":"invalid"}\n',
                encoding="utf-8",
            )
        known = set(registry.list_research_run_ids())

        def forbidden_rglob(self, pattern):
            pytest.fail("receipt pagination must not rebuild a global rglob inventory")

        monkeypatch.setattr(Path, "rglob", forbidden_rglob)
        total = 0
        while True:
            page = service.scan_orphan_receipts(
                known_run_ids=known, max_files=2,
            )
            total += page["files_quarantined"]
            if page["complete"]:
                break
        assert total == 5
        inventory_path = (
            tmp_path / "artifacts" / ".recovery" /
            "research_receipt_inventory.json"
        )
        inventory = json.loads(inventory_path.read_text(encoding="utf-8"))
        assert inventory["schema_version"] == "research_receipt_inventory_v1"
        assert inventory["paths"] == []

        restarted = ResearchService(registry)
        completed = restarted.scan_orphan_receipts(
            known_run_ids=known, max_files=2,
        )
        assert completed["complete"] is True
        assert completed["skipped_complete"] is True
        assert completed["files_scanned"] == 0

        time.sleep(0.01)
        new_receipt = root / "new.attempt-1.json"
        new_receipt.write_text('{"schema_version":"invalid"}\n', encoding="utf-8")
        incremental = restarted.scan_orphan_receipts(
            known_run_ids=known, max_files=2,
        )
        assert incremental["complete"] is True
        assert incremental["skipped_complete"] is False
        assert incremental["files_scanned"] == 1
        assert incremental["files_quarantined"] == 1
        assert not new_receipt.exists()
        again = restarted.scan_orphan_receipts(
            known_run_ids=known, max_files=2,
        )
        assert again["skipped_complete"] is True
    finally:
        registry.close()


def test_corrupt_receipt_inventory_is_rebuilt_safely(tmp_path) -> None:
    registry, service, _, _, _ = make_execution_environment(tmp_path)
    try:
        root = _receipt_root(tmp_path) / "orphan-run"
        root.mkdir(parents=True)
        receipt = root / "orphan.attempt-1.json"
        receipt.write_text('{"schema_version":"invalid"}\n', encoding="utf-8")
        inventory_path = (
            tmp_path / "artifacts" / ".recovery" /
            "research_receipt_inventory.json"
        )
        inventory_path.parent.mkdir(parents=True, exist_ok=True)
        inventory_path.write_text("{not-json\n", encoding="utf-8")
        result = service.scan_orphan_receipts(
            known_run_ids=set(registry.list_research_run_ids()),
            max_files=10,
        )
        assert result["complete"] is True
        assert result["files_quarantined"] == 1
        assert not receipt.exists()
        rebuilt = json.loads(inventory_path.read_text(encoding="utf-8"))
        assert rebuilt["schema_version"] == "research_receipt_inventory_v1"
    finally:
        registry.close()


def _wait_for_socket(process: subprocess.Popen[str], socket_path: Path) -> None:
    deadline = time.monotonic() + 10
    while time.monotonic() < deadline:
        if process.poll() is not None:
            stdout, stderr = process.communicate(timeout=1)
            raise AssertionError(f"owner exited early:\n{stdout}\n{stderr}")
        if socket_path.exists():
            probe = socket.socket(socket.AF_UNIX, socket.SOCK_STREAM)
            try:
                probe.settimeout(0.1)
                probe.connect(str(socket_path))
                return
            except OSError:
                pass
            finally:
                probe.close()
        time.sleep(0.02)
    raise AssertionError("owner socket did not become ready")


def test_owner_socket_is_queryable_while_background_receipt_scan_is_paused(tmp_path) -> None:
    registry, _, _, _, _ = make_execution_environment(tmp_path)
    database = registry.path
    registry.close()
    orphan = _receipt_root(tmp_path) / "orphan-run" / "orphan.attempt-1.json"
    orphan.parent.mkdir(parents=True)
    orphan.write_text('{"schema_version":"invalid"}\n', encoding="utf-8")
    socket_path = tmp_path / "owner" / "research.sock"
    socket_path.parent.mkdir(mode=0o700)
    marker = tmp_path / "paused.json"
    release = tmp_path / "release"
    harness = r"""
import json
import sys
import time
from pathlib import Path
from quantsage_discovery.research.rpc import ResearchOwner

database, socket_path, marker, release = sys.argv[1:5]
marker_path = Path(marker)
release_path = Path(release)

def fault_hook(label, details):
    if label != "after_orphan_receipt_batch" or marker_path.exists():
        return
    marker_path.write_text(json.dumps(details, default=str), encoding="utf-8")
    while not release_path.exists():
        time.sleep(0.01)

ResearchOwner(database, socket_path, fault_hook=fault_hook).serve_forever()
"""
    process = subprocess.Popen(
        [
            sys.executable,
            "-c",
            harness,
            str(database),
            str(socket_path),
            str(marker),
            str(release),
        ],
        cwd=Path(__file__).resolve().parents[1],
        text=True,
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
    )
    try:
        _wait_for_socket(process, socket_path)
        response = rpc_call(database, "owner.status", {}, socket_path=socket_path)
        assert response["ok"] is True
        assert response["data"]["recovery"]["socket_ready"] is True
        deadline = time.monotonic() + 10
        while time.monotonic() < deadline and not marker.exists():
            time.sleep(0.02)
        assert marker.is_file()
    finally:
        release.touch()
        if process.poll() is None:
            process.terminate()
        process.wait(timeout=10)
