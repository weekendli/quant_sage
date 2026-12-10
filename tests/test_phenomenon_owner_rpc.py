"""Typed scheduling tests for Step08 phenomenon discovery."""

from __future__ import annotations

import hashlib
import json
import subprocess
import sys
import time
from pathlib import Path

import pytest

from quantsage_discovery.core.artifacts import artifact_path
from quantsage_discovery.core.registry import Registry
from quantsage_discovery.core.types import StageStatus
from quantsage_discovery.research.errors import ArtifactInvalidError
from quantsage_discovery.research.phenomenon_scheduling import (
    execute_phenomenon_run,
    get_phenomenon_run,
    list_phenomenon_runs,
    submit_phenomenon_run,
    validate_phenomenon_run,
)
from quantsage_discovery.research.service import ResearchService
from tests.research_fixtures import make_source_fixture
from tests.test_phenomenon_discovery import (
    INSTRUMENT,
    _divergence_fixture,
)
from tests.test_research_owner_rpc import _call_rpc, _stop_process


def _hash(path: Path) -> str:
    return "sha256:" + hashlib.sha256(path.read_bytes()).hexdigest()


def _fixture(tmp_path: Path):
    registry = Registry(tmp_path / "research.duckdb")
    service = ResearchService(registry)
    source = make_source_fixture(
        tmp_path / "source",
        source_id="phenomenon_source",
        instrument_id=INSTRUMENT,
        trade_dates=("2026-01-05",),
    )
    service.register_source(source.document)
    config = _divergence_fixture(tmp_path / "phenomenon")
    split_path = source.paths["split"]
    split_id = json.loads(split_path.read_text(encoding="utf-8"))["split_id"]
    split_ref = {
        "uri": split_path.resolve().as_uri(),
        "content_hash": _hash(split_path),
        "split_id": split_id,
    }
    config["phenomenon_discovery"]["split_ref"] = split_ref
    request = {
        "schema_version": "phenomenon_run_request_v1",
        "phenomenon_config": config,
        "request_key": "phenomenon-typed-test",
        "created_by": {"kind": "agent", "id": "phenomenon-test"},
        "execution_context": {
            "source_refs": ["phenomenon_source@1"],
            "split_ref": split_ref,
            "scope": config["phenomenon_discovery"]["scope"],
        },
    }
    return registry, config, request


def _artifacts(run_id: str, registry: Registry) -> dict:
    run = registry.get_run(run_id)
    assert run is not None
    stages = [
        stage for stage in registry.get_run_stages(run_id)
        if stage["stage_name"] == "phenomenon_discovery"
    ]
    assert len(stages) == 1
    return stages[0]["artifacts"]


def test_validate_submit_queue_and_execute_phenomenon(tmp_path) -> None:
    registry, _, request = _fixture(tmp_path)
    try:
        validation = validate_phenomenon_run(registry, request)
        assert validation["task_kind"] == "phenomenon"
        assert validation["fact_count"] > 0
        assert registry.get_run(validation["run_id"]) is None

        first = submit_phenomenon_run(registry, request)
        assert first["status"] == "REGISTERED"
        assert first["dispatch_status"] == "NOT_QUEUED"
        assert first["stage_run_id"] is None
        assert first["reused"] is False

        second = submit_phenomenon_run(registry, request)
        assert second["run_id"] == first["run_id"]
        assert second["reused"] is True

        queued = registry.enqueue_research_run(
            first["run_id"], max_queued=4,
        )
        assert queued["task_kind"] == "phenomenon"
        claimed = registry.claim_research_tasks(limit=1)
        assert claimed == [{
            "run_id": first["run_id"],
            "task_kind": "phenomenon",
        }]

        result = execute_phenomenon_run(registry, first["run_id"])
        registry.finish_research_dispatch(first["run_id"])
        assert result["status"] == "COMPLETE"
        status = get_phenomenon_run(registry, first["run_id"])
        assert status["status"] == "COMPLETE"
        assert status["dispatch_status"] == "DONE"
        assert status["progress"]["phenomena"] == 1
        assert status["artifacts"]["manifest"]

        listed = list_phenomenon_runs(registry, limit=10)
        assert listed["schema_version"] == "phenomenon_run_list_v1"
        assert [item["run_id"] for item in listed["items"]] == [first["run_id"]]
    finally:
        registry.close()


def test_request_key_conflict_and_scope_identity(tmp_path) -> None:
    registry, _, request = _fixture(tmp_path)
    try:
        first = submit_phenomenon_run(registry, request)
        changed = json.loads(json.dumps(request))
        changed["phenomenon_config"]["phenomenon_discovery"]["detectors"][0][
            "left_threshold"
        ] = 60.0
        with pytest.raises(Exception, match="conflicts"):
            submit_phenomenon_run(registry, changed)

        narrower = json.loads(json.dumps(request))
        narrower["request_key"] = "narrow-phenomenon"
        end = narrower["phenomenon_config"]["phenomenon_discovery"]["scope"]["end"]
        narrower["phenomenon_config"]["phenomenon_discovery"]["scope"]["end"] = (
            "2026-01-05T01:30:20+00:00"
        )
        narrower["execution_context"]["scope"]["end"] = (
            "2026-01-05T01:30:20+00:00"
        )
        second = submit_phenomenon_run(registry, narrower)
        assert second["run_id"] != first["run_id"]
        assert second["identity_hash"] != first["identity_hash"]
        assert end != "2026-01-05T01:30:20+00:00"
    finally:
        registry.close()


def test_fault_recovery_reuses_published_bundle_once(tmp_path) -> None:
    registry, _, request = _fixture(tmp_path)
    try:
        submitted = submit_phenomenon_run(registry, request)

        def fail_after_outputs(label, _details):
            if label == "after_core_outputs":
                raise RuntimeError("simulated phenomenon crash")

        with pytest.raises(RuntimeError, match="simulated phenomenon crash"):
            execute_phenomenon_run(
                registry,
                submitted["run_id"],
                fault_hook=fail_after_outputs,
            )
        run = registry.get_run(submitted["run_id"])
        assert run is not None and run["status"] == "FAILED"

        recovered = execute_phenomenon_run(registry, submitted["run_id"])
        assert recovered["status"] == "COMPLETE"
        stage = registry.get_run_stages(submitted["run_id"])[-1]
        assert stage["status"] == StageStatus.SUCCEEDED.value
        artifacts = _artifacts(submitted["run_id"], registry)
        evidence = artifact_path(artifacts["evidence"]["uri"])
        assert evidence.is_file()
    finally:
        registry.close()


def test_input_drift_and_corrupt_output_are_rejected(tmp_path) -> None:
    registry, config, request = _fixture(tmp_path)
    try:
        submitted = submit_phenomenon_run(registry, request)
        first_input = config["phenomenon_discovery"]["inputs"][0]["artifact_ref"]
        payload = artifact_path(first_input["uri"])
        payload.write_bytes(payload.read_bytes() + b"drift")
        with pytest.raises(Exception, match="hash changed"):
            execute_phenomenon_run(registry, submitted["run_id"])

        registry.close()
        registry = Registry(tmp_path / "research.duckdb")
        config = _divergence_fixture(tmp_path / "phenomenon-clean")
        split_path = (
            tmp_path / "source" / "phenomenon_source-v1" / "split-train.json"
        )
        split_id = json.loads(split_path.read_text(encoding="utf-8"))["split_id"]
        split_ref = {
            "uri": split_path.resolve().as_uri(),
            "content_hash": _hash(split_path),
            "split_id": split_id,
        }
        config["phenomenon_discovery"]["split_ref"] = split_ref
        clean_request = {
            "schema_version": "phenomenon_run_request_v1",
            "phenomenon_config": config,
            "request_key": "phenomenon-clean-corrupt-output",
            "created_by": {"kind": "agent", "id": "phenomenon-test"},
            "execution_context": {
                "source_refs": ["phenomenon_source@1"],
                "split_ref": split_ref,
                "scope": config["phenomenon_discovery"]["scope"],
            },
        }
        clean = submit_phenomenon_run(registry, clean_request)
        execute_phenomenon_run(registry, clean["run_id"])
        artifacts = _artifacts(clean["run_id"], registry)
        artifact_path(artifacts["evidence"]["uri"]).unlink()
        with pytest.raises(ArtifactInvalidError):
            get_phenomenon_run(registry, clean["run_id"])
    finally:
        registry.close()


def test_owner_rpc_executes_phenomenon_after_client_disconnect(tmp_path) -> None:
    registry, _, request = _fixture(tmp_path)
    database = registry.path
    registry.close()
    socket_path = tmp_path / "owner" / "research.sock"
    socket_path.parent.mkdir(mode=0o700)
    process = subprocess.Popen(
        [
            sys.executable,
            "-m",
            "quantsage_discovery.cli",
            "research",
            "owner",
            "serve",
            "--database",
            str(database),
            "--socket",
            str(socket_path),
        ],
        cwd=Path(__file__).resolve().parents[1],
        text=True,
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
    )
    try:
        deadline = time.monotonic() + 15
        while time.monotonic() < deadline:
            if process.poll() is not None:
                stdout, stderr = process.communicate(timeout=1)
                pytest.fail(f"phenomenon owner exited early:\n{stdout}\n{stderr}")
            if socket_path.exists():
                try:
                    status = _call_rpc(
                        socket_path, database, "owner.status", {}, timeout=0.5,
                    )
                    if status["ok"]:
                        break
                except (OSError, TimeoutError):
                    pass
            time.sleep(0.05)
        else:
            pytest.fail("phenomenon owner did not become socket-ready")

        validated = _call_rpc(
            socket_path,
            database,
            "phenomena.validate",
            {"request": request},
        )
        assert validated["ok"] is True
        run_id = validated["data"]["run_id"]

        submitted = _call_rpc(
            socket_path,
            database,
            "phenomena.submit",
            {"request": request},
        )
        assert submitted["ok"] is True
        assert submitted["data"]["status"] == "REGISTERED"

        executed = _call_rpc(
            socket_path,
            database,
            "runs.execute",
            {"run_id": run_id},
        )
        assert executed["ok"] is True
        assert executed["data"]["task_kind"] == "phenomenon"

        completed = None
        deadline = time.monotonic() + 60
        while time.monotonic() < deadline:
            response = _call_rpc(
                socket_path, database, "runs.get", {"run_id": run_id},
            )
            assert response["ok"] is True
            completed = response["data"]
            if (
                completed["status"] in {"COMPLETE", "FAILED"}
                and completed["dispatch_status"] in {"DONE", "FAILED"}
            ):
                break
            time.sleep(0.05)
        assert completed is not None
        assert completed["status"] == "COMPLETE", json.dumps(
            completed, sort_keys=True,
        )
        assert completed["dispatch_status"] == "DONE"
        assert completed["progress"]["phenomena"] == 1

        listed = _call_rpc(
            socket_path,
            database,
            "runs.list",
            {"task_kind": "phenomenon", "limit": 10},
        )
        assert listed["ok"] is True
        assert listed["data"]["schema_version"] == "phenomenon_run_list_v1"
        assert [item["run_id"] for item in listed["data"]["items"]] == [run_id]
    finally:
        _stop_process(process)
