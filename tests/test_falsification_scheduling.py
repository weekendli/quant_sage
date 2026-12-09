"""Typed Registry, owner queue, RPC, and recovery tests for Step 11."""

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
from quantsage_discovery.research.falsification import (
    FalsificationHoldoutError as HoldoutError,
)
from quantsage_discovery.research.falsification import write_falsification_bundle
from quantsage_discovery.research.falsification_scheduling import (
    execute_falsification_run,
    get_falsification_run,
    list_falsification_runs,
    submit_falsification_run,
    validate_falsification_run,
)
from tests.test_falsification import _fixture as _falsification_fixture
from tests.test_research_owner_rpc import _call_rpc, _stop_process


def _hash(path: Path) -> str:
    return "sha256:" + hashlib.sha256(path.read_bytes()).hexdigest()


def _request(config: dict, *, key: str = "falsification-typed-test") -> dict:
    return {
        "schema_version": "falsification_run_request_v1",
        "falsification_config": config,
        "request_key": key,
        "created_by": {"kind": "agent", "id": "falsification-test"},
    }


def _registry(tmp_path: Path) -> Registry:
    return Registry(tmp_path / "registry" / "research.duckdb")


def _artifacts(run_id: str, registry: Registry) -> dict:
    stages = [
        stage for stage in registry.get_run_stages(run_id)
        if stage["stage_name"] == "falsification_validation"
    ]
    assert len(stages) == 1
    return stages[0]["artifacts"]


def test_validate_submit_queue_execute_and_list(tmp_path) -> None:
    config, _ = _falsification_fixture(tmp_path)
    registry = _registry(tmp_path)
    try:
        request = _request(config)
        validation = validate_falsification_run(registry, request)
        assert validation["task_kind"] == "falsification"
        assert validation["hypothesis_ids"] == ["H-fixture-0"]
        assert validation["evaluation_mode"] == "full"
        assert validation["cube_run_id"] == "run_cube_fixture"
        assert registry.get_run(validation["run_id"]) is None

        first = submit_falsification_run(registry, request)
        assert first["status"] == "REGISTERED"
        assert first["dispatch_status"] == "NOT_QUEUED"
        assert first["reused"] is False

        second = submit_falsification_run(registry, request)
        assert second["run_id"] == first["run_id"]
        assert second["reused"] is True

        queued = registry.enqueue_research_run(
            first["run_id"], max_queued=4,
        )
        assert queued["task_kind"] == "falsification"
        assert registry.claim_research_tasks(limit=1) == [{
            "run_id": first["run_id"],
            "task_kind": "falsification",
        }]

        result = execute_falsification_run(registry, first["run_id"])
        registry.finish_research_dispatch(first["run_id"])
        assert result["status"] == "COMPLETE"
        status = get_falsification_run(registry, first["run_id"])
        assert status["status"] == "COMPLETE"
        assert status["dispatch_status"] == "DONE"
        assert status["progress"]["reports"] == 1
        assert status["progress"]["tests"] == 4
        assert status["progress"]["evidence"] == 48
        assert status["holdout_used"] is True
        assert status["status_counts"]["SUPPORTED_IN_SCOPE"] == 1
        assert status["artifacts"]["manifest"]
        assert status["artifacts"]["holdout_ledger"]

        listed = list_falsification_runs(registry, limit=10)
        assert listed["schema_version"] == "falsification_run_list_v1"
        assert [item["run_id"] for item in listed["items"]] == [
            first["run_id"],
        ]
        task_list = registry.list_task_runs(task_kind="all", limit=10)
        assert first["run_id"] in task_list[0]
    finally:
        registry.close()


def test_config_ref_is_hashed_and_same_identity_binds_new_request_key(
    tmp_path,
) -> None:
    config, _ = _falsification_fixture(tmp_path, evaluation_mode="report_only")
    config_path = tmp_path / "falsification.json"
    config_path.write_text(
        json.dumps(config, sort_keys=True, separators=(",", ":")),
        encoding="utf-8",
    )
    registry = _registry(tmp_path)
    try:
        request = _request(config, key="config-ref-first")
        request.pop("falsification_config")
        request["config_ref"] = {
            "uri": config_path.resolve().as_uri(),
            "content_hash": _hash(config_path),
        }
        first = submit_falsification_run(registry, request)

        second_request = json.loads(json.dumps(request))
        second_request["request_key"] = "config-ref-second"
        second = submit_falsification_run(registry, second_request)
        assert second["run_id"] == first["run_id"]
        assert second["reused"] is True

        config_path.write_bytes(config_path.read_bytes() + b"\n")
        with pytest.raises(Exception, match="hash changed"):
            validate_falsification_run(registry, request)
    finally:
        registry.close()


def test_prior_holdout_use_rejects_request_before_holdout_payload_read(
    tmp_path,
) -> None:
    config, refs = _falsification_fixture(tmp_path, prior_holdout_used=True)
    registry = _registry(tmp_path)
    try:
        holdout_path = artifact_path(refs["holdout"]["uri"])
        holdout_path.write_bytes(b"not the frozen holdout")
        with pytest.raises(HoldoutError, match="already used"):
            validate_falsification_run(registry, _request(config))
    finally:
        registry.close()


def test_registry_holdout_claim_blocks_new_tuned_candidate(tmp_path) -> None:
    config, refs = _falsification_fixture(tmp_path)
    tuned = json.loads(json.dumps(config))
    tuned["falsification_validation"]["seed"] = 43
    registry = _registry(tmp_path)
    try:
        first = submit_falsification_run(
            registry,
            _request(config, key="holdout-first"),
        )
        second = submit_falsification_run(
            registry,
            _request(tuned, key="holdout-tuned"),
        )
        execute_falsification_run(registry, first["run_id"])
        status = get_falsification_run(registry, first["run_id"])
        assert status["holdout_claim"]["hypothesis_ids"] == [
            "H-fixture-0",
        ]

        holdout_path = artifact_path(refs["holdout"]["uri"])
        holdout_path.write_bytes(b"holdout already consumed")
        with pytest.raises(HoldoutError, match="already claimed"):
            execute_falsification_run(registry, second["run_id"])
    finally:
        registry.close()


def test_fault_recovery_and_corrupt_output_are_rejected(tmp_path) -> None:
    config, _ = _falsification_fixture(tmp_path)
    registry = _registry(tmp_path)
    try:
        submitted = submit_falsification_run(registry, _request(config))

        def fail_after_execution(label, _details):
            if label == "after_execution":
                raise RuntimeError("simulated falsification crash")

        with pytest.raises(RuntimeError, match="simulated falsification crash"):
            execute_falsification_run(
                registry,
                submitted["run_id"],
                fault_hook=fail_after_execution,
            )
        failed = registry.get_run(submitted["run_id"])
        assert failed is not None and failed["status"] == "FAILED"
        failed_stage = registry.get_run_stages(submitted["run_id"])[-1]
        assert failed_stage["status"] == StageStatus.FAILED.value

        recovered = execute_falsification_run(registry, submitted["run_id"])
        assert recovered["status"] == "COMPLETE"
        stage = registry.get_run_stages(submitted["run_id"])[-1]
        assert stage["status"] == StageStatus.SUCCEEDED.value

        artifacts = _artifacts(submitted["run_id"], registry)
        artifact_path(artifacts["evidence"]["uri"]).unlink()
        with pytest.raises(ArtifactInvalidError):
            get_falsification_run(registry, submitted["run_id"])
    finally:
        registry.close()


def test_orphan_published_bundle_is_adopted_by_registry_run(tmp_path) -> None:
    config, _ = _falsification_fixture(tmp_path)
    registry = _registry(tmp_path)
    try:
        submitted = submit_falsification_run(registry, _request(config))
        published = write_falsification_bundle(
            config,
            root=registry.path.parent / "artifacts",
            code_revision=submitted["code_revision"],
        )
        assert published["status"] == "COMPLETE"
        assert registry.get_run(submitted["run_id"])["status"] == "REGISTERED"

        recovered = execute_falsification_run(registry, submitted["run_id"])
        assert recovered["status"] == "COMPLETE"
        assert recovered["cached"] is True
        stage = registry.get_run_stages(submitted["run_id"])[-1]
        assert stage["status"] == StageStatus.SUCCEEDED.value
        assert stage["metrics"]["reports"] == 1
    finally:
        registry.close()


def test_owner_rpc_executes_falsification_after_client_disconnect(
    tmp_path,
) -> None:
    config, _ = _falsification_fixture(tmp_path, evaluation_mode="report_only")
    registry = _registry(tmp_path)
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
                pytest.fail(
                    f"falsification owner exited early:\n{stdout}\n{stderr}"
                )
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
            pytest.fail("falsification owner did not become socket-ready")

        request = _request(config, key="owner-falsification")
        validated = _call_rpc(
            socket_path,
            database,
            "falsifications.validate",
            {"request": request},
        )
        assert validated["ok"] is True
        run_id = validated["data"]["run_id"]

        submitted = _call_rpc(
            socket_path,
            database,
            "falsifications.submit",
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
        assert executed["data"]["task_kind"] == "falsification"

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
        assert completed["progress"]["reports"] == 1

        listed = _call_rpc(
            socket_path,
            database,
            "runs.list",
            {"task_kind": "falsification", "limit": 10},
        )
        assert listed["ok"] is True
        assert listed["data"]["schema_version"] == "falsification_run_list_v1"
        assert [item["run_id"] for item in listed["data"]["items"]] == [run_id]
    finally:
        _stop_process(process)
