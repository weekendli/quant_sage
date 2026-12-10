"""S01 Scheduler RPC allowlist and real temporary-owner socket tests."""

from __future__ import annotations

import json
import os
import signal
import socket
import stat
import subprocess
import sys
import time
import uuid
from concurrent.futures import Future
from pathlib import Path
from typing import Any

import pytest

from quantsage_discovery.core import Registry
from quantsage_discovery.research.rpc import (
    ResearchOwner,
    RpcProtocolError,
)
from quantsage_discovery.research.scheduler_queries import InvalidCursorError
from quantsage_discovery.research.service import ResearchService

ROOT = Path(__file__).resolve().parents[1]
RPC_SCHEMA = "research_rpc_v1"


def _insert_run(
    registry: Registry,
    run_id: str,
    *,
    task_kind: str,
    status: str,
    created_at: str,
    study_id: str | None = None,
) -> None:
    registry._call(lambda connection: connection.execute(
        """
        INSERT INTO runs(
            run_id, config_json, config_hash, code_revision, graph_json,
            execution_json, status, created_at, updated_at, research_study_id
        ) VALUES(?, '{}', 'sha256:config', 'test-revision', ?, '{}', ?, ?, ?, ?)
        """,
        (
            run_id,
            json.dumps({"task_kind": task_kind}, separators=(",", ":")),
            status,
            created_at,
            created_at,
            study_id,
        ),
    ))


def _insert_queue(
    registry: Registry,
    run_id: str,
    *,
    status: str,
    task_kind: str,
    requested_at: str,
) -> None:
    registry._call(lambda connection: connection.execute(
        """
        INSERT INTO research_dispatch_queue(
            run_id, status, requested_at, updated_at, attempt, error_json, task_kind
        ) VALUES(?, ?, ?, ?, 0, NULL, ?)
        """,
        (run_id, status, requested_at, requested_at, task_kind),
    ))


def _insert_stage(
    registry: Registry,
    run_id: str,
    stage_run_id: str,
    *,
    inputs: dict | None = None,
    artifacts: dict | None = None,
) -> None:
    ref = {
        "artifact_id": f"{stage_run_id}-ref",
        "artifact_type": "parquet",
        "schema_version": "fixture_table_v1",
        "content_hash": f"sha256:{stage_run_id}",
        "uri": "file:///private/not-returned.parquet",
        "manifest_uri": "file:///private/not-returned-manifest.json",
    }
    registry._call(lambda connection: connection.execute(
        """
        INSERT INTO stage_runs(
          stage_run_id,run_id,stage_name,stage_version,partition_json,status,attempt,
          inputs_json,artifacts_json,metrics_json,work_key,research_role
        ) VALUES(?,?,?,?,?,?,?,?,?,?,?,?)
        """,
        (
            stage_run_id,
            run_id,
            "fixture_stage",
            "1",
            "{}",
            "SUCCEEDED",
            1,
            json.dumps(inputs or {"input": ref}, separators=(",", ":")),
            json.dumps(artifacts or {"artifact": ref}, separators=(",", ":")),
            '{"rows":1}',
            f"work-{stage_run_id}",
            "requested",
        ),
    ))


def _socket_fixture(registry: Registry) -> None:
    _insert_run(
        registry,
        "run_event_socket",
        task_kind="event",
        status="REGISTERED",
        created_at="2026-04-01T00:00:01+00:00",
    )
    _insert_queue(
        registry,
        "run_event_socket",
        status="QUEUED",
        task_kind="event",
        requested_at="2026-04-01T00:00:10+00:00",
    )
    _insert_run(
        registry,
        "run_composite_socket",
        task_kind="composite",
        status="COMPLETE",
        created_at="2026-04-01T00:00:02+00:00",
    )
    _insert_queue(
        registry,
        "run_composite_socket",
        status="DONE",
        task_kind="composite",
        requested_at="2026-04-01T00:00:09+00:00",
    )
    _insert_run(
        registry,
        "run_phenomenon_socket",
        task_kind="phenomenon",
        status="FAILED",
        created_at="2026-04-01T00:00:03+00:00",
    )
    _insert_queue(
        registry,
        "run_phenomenon_socket",
        status="FAILED",
        task_kind="phenomenon",
        requested_at="2026-04-01T00:00:08+00:00",
    )
    _insert_run(
        registry,
        "run_feature_socket",
        task_kind="feature",
        status="COMPLETE",
        created_at="2026-04-01T00:00:04+00:00",
        study_id="study_socket",
    )
    _insert_queue(
        registry,
        "run_orphan_socket",
        status="QUEUED",
        task_kind="feature",
        requested_at="2026-04-01T00:00:00+00:00",
    )
    _insert_stage(registry, "run_feature_socket", "stage_feature_socket")


def _stable_socket_fixture(registry: Registry) -> None:
    _insert_run(
        registry,
        "run_event_socket",
        task_kind="event",
        status="COMPLETE",
        created_at="2026-04-01T00:00:01+00:00",
    )
    _insert_queue(
        registry,
        "run_event_socket",
        status="DONE",
        task_kind="event",
        requested_at="2026-04-01T00:00:10+00:00",
    )
    _insert_run(
        registry,
        "run_composite_socket",
        task_kind="composite",
        status="COMPLETE",
        created_at="2026-04-01T00:00:02+00:00",
    )
    _insert_queue(
        registry,
        "run_composite_socket",
        status="DONE",
        task_kind="composite",
        requested_at="2026-04-01T00:00:09+00:00",
    )
    _insert_run(
        registry,
        "run_phenomenon_socket",
        task_kind="phenomenon",
        status="FAILED",
        created_at="2026-04-01T00:00:03+00:00",
    )
    _insert_queue(
        registry,
        "run_phenomenon_socket",
        status="FAILED",
        task_kind="phenomenon",
        requested_at="2026-04-01T00:00:08+00:00",
    )
    _insert_run(
        registry,
        "run_feature_socket",
        task_kind="feature",
        status="COMPLETE",
        created_at="2026-04-01T00:00:04+00:00",
        study_id="study_socket",
    )
    _insert_queue(
        registry,
        "run_orphan_socket",
        status="DONE",
        task_kind="feature",
        requested_at="2026-04-01T00:00:00+00:00",
    )
    _insert_stage(registry, "run_feature_socket", "stage_feature_socket")


def _envelope(value: Any) -> dict[str, Any]:
    assert isinstance(value, dict)
    assert value.get("schema_version") == RPC_SCHEMA
    assert isinstance(value.get("request_id"), str)
    assert type(value.get("ok")) is bool
    return value


def _call_rpc(
    socket_path: Path,
    database_path: Path,
    method: str,
    params: dict[str, Any],
    *,
    timeout: float = 4.0,
) -> dict[str, Any]:
    request_id = uuid.uuid4().hex
    request = {
        "schema_version": RPC_SCHEMA,
        "request_id": request_id,
        "database": str(database_path.resolve()),
        "method": method,
        "params": params,
    }
    payload = json.dumps(request, separators=(",", ":"), allow_nan=False).encode() + b"\n"
    with socket.socket(socket.AF_UNIX, socket.SOCK_STREAM) as client:
        client.settimeout(timeout)
        client.connect(str(socket_path))
        client.sendall(payload)
        response = bytearray()
        while b"\n" not in response:
            block = client.recv(65536)
            if not block:
                break
            response.extend(block)
            assert len(response) <= 16 * 1024 * 1024
        assert response.endswith(b"\n")
    value = _envelope(json.loads(response.split(b"\n", 1)[0]))
    assert value["request_id"] == request_id
    return value


def _wait_for_owner(
    process: subprocess.Popen[str],
    socket_path: Path,
    database_path: Path,
    timeout: float = 10.0,
) -> None:
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        if process.poll() is not None:
            stdout, stderr = process.communicate(timeout=1)
            pytest.fail(f"owner exited early: {process.returncode}\n{stdout}\n{stderr}")
        if socket_path.exists():
            try:
                response = _call_rpc(
                    socket_path,
                    database_path,
                    "owner.status",
                    {},
                    timeout=0.3,
                )
                if response["ok"]:
                    return
            except (OSError, TimeoutError, json.JSONDecodeError):
                pass
        time.sleep(0.02)
    pytest.fail("owner did not become ready")


def _stop_owner(process: subprocess.Popen[str]) -> None:
    if process.poll() is None:
        process.send_signal(signal.SIGTERM)
        try:
            process.wait(timeout=5)
        except subprocess.TimeoutExpired:
            process.kill()
            process.wait(timeout=5)


def test_rpc_allowlist_owner_evidence_and_legacy_runs_list(tmp_path):
    registry = Registry(tmp_path / "direct.duckdb")
    try:
        _socket_fixture(registry)
        socket_dir = tmp_path / "direct-owner"
        socket_dir.mkdir(mode=0o700)
        owner = ResearchOwner(registry.path, socket_dir / "owner.sock")
        owner._registry = registry
        owner._service = ResearchService(registry)
        owner._inflight["run_feature_socket"] = Future()

        summary = owner._dispatch("scheduler.summary", {})
        assert summary["schema_version"] == "scheduler_summary_v1"
        assert summary["owner"]["connected"] is True
        assert summary["owner"]["active_count"] == 1
        assert summary["owner"]["active_tasks"] == {"run_feature_socket": "feature"}
        assert summary["owner"]["dispatch_capacity"] == 32
        assert summary["owner"]["capacity_used"] == 2
        assert summary["owner"]["recovery"]["phase"] == "NOT_STARTED"

        page = owner._dispatch(
            "scheduler.tasks.list",
            {"view": "queued", "task_kind": "feature", "limit": 10},
        )
        assert page["schema_version"] == "scheduler_task_page_v1"
        assert [item["run_id"] for item in page["items"]] == ["run_orphan_socket"]
        assert page["items"][0]["queue_position"] == 1

        legacy = owner._dispatch("runs.list", {"limit": 10})
        assert legacy["schema_version"] == "run_page_v1"
        assert [item["run_id"] for item in legacy["items"]] == ["run_feature_socket"]

        with pytest.raises(RpcProtocolError) as unknown:
            owner._dispatch("scheduler.tasks.list", {"sql": "SELECT 1"})
        assert unknown.value.code == "INVALID_REQUEST"
        detail = owner._dispatch(
            "scheduler.tasks.get",
            {"run_id": "run_feature_socket"},
        )
        assert detail["schema_version"] == "scheduler_task_detail_v1"
        assert detail["execution"]["active_in_owner"] is True
        assert detail["references"]["stages_count"] == 1
        assert "/private/" not in json.dumps(detail)
        stages = owner._dispatch(
            "scheduler.tasks.stages",
            {"run_id": "run_feature_socket", "limit": 10},
        )
        assert stages["schema_version"] == "scheduler_stage_page_v1"
        assert stages["items"][0]["stage_run_id"] == "stage_feature_socket"
        refs = owner._dispatch(
            "scheduler.tasks.refs",
            {"run_id": "run_feature_socket", "section": "artifacts", "limit": 10},
        )
        assert refs["schema_version"] == "scheduler_ref_page_v1"
        assert refs["items"][0]["artifact_type"] == "parquet"
        assert "uri" not in json.dumps(refs)
        with pytest.raises(RpcProtocolError):
            owner._dispatch(
                "scheduler.tasks.refs",
                {"run_id": "run_feature_socket"},
            )
        with pytest.raises(RpcProtocolError):
            owner._dispatch(
                "scheduler.tasks.get",
                {"run_id": "run_feature_socket", "field_mask": "secret"},
            )
        with pytest.raises(Exception) as missing:
            owner._dispatch(
                "scheduler.tasks.get",
                {"run_id": "run_missing_socket"},
            )
        assert missing.value.code == "SCHEDULER_TASK_NOT_FOUND"
        with pytest.raises(InvalidCursorError):
            owner._dispatch("scheduler.tasks.list", {"cursor": "broken"})
        with pytest.raises(Exception, match="task_kind"):
            owner._dispatch("scheduler.tasks.list", {"task_kind": "falsification"})
    finally:
        registry.close()


def test_real_temporary_owner_socket_end_to_end(tmp_path):
    database_path = tmp_path / "socket.duckdb"
    registry = Registry(database_path)
    try:
        _stable_socket_fixture(registry)
    finally:
        registry.close()

    socket_dir = tmp_path / "owner"
    socket_dir.mkdir(mode=0o700)
    socket_path = socket_dir / "research.sock"
    process = subprocess.Popen(
        [
            sys.executable,
            "-m",
            "quantsage_discovery.cli",
            "research",
            "owner",
            "serve",
            "--database",
            str(database_path),
            "--socket",
            str(socket_path),
        ],
        cwd=ROOT,
        text=True,
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
    )
    try:
        _wait_for_owner(process, socket_path, database_path)
        socket_info = socket_path.stat()
        assert stat.S_IMODE(socket_info.st_mode) == 0o600
        assert socket_info.st_uid == os.getuid()

        summary = _call_rpc(socket_path, database_path, "scheduler.summary", {})
        assert summary["ok"] is True
        data = summary["data"]
        assert data["schema_version"] == "scheduler_summary_v1"
        assert data["task_counts"]["total"] == 5
        assert data["task_counts"]["not_queued"] == 1
        assert data["task_counts"]["orphaned"] == 1
        assert data["dispatch_counts"]["queued"] == 0
        assert data["dispatch_counts"]["done"] == 3
        assert data["dispatch_counts"]["failed"] == 1
        assert data["owner"]["connected"] is True
        assert data["owner"]["execution_workers"] == 2
        assert data["owner"]["dispatch_capacity"] == 32
        assert "pid" not in data["owner"]
        assert "database" not in data["owner"]
        assert "socket" not in data["owner"]
        assert str(database_path) not in json.dumps(data)

        terminal = _call_rpc(
            socket_path,
            database_path,
            "scheduler.tasks.list",
            {"view": "terminal", "limit": 10},
        )
        assert terminal["ok"] is True
        assert terminal["data"]["matched_count"] == 4
        orphan = next(
            item for item in terminal["data"]["items"]
            if item["run_id"] == "run_orphan_socket"
        )
        assert orphan["integrity_warnings"] == ["RUN_MISSING"]

        detail = _call_rpc(
            socket_path,
            database_path,
            "scheduler.tasks.get",
            {"run_id": "run_feature_socket"},
        )
        assert detail["ok"] is True
        assert detail["data"]["schema_version"] == "scheduler_task_detail_v1"
        assert detail["data"]["references"]["stages_count"] == 1
        assert "/private/" not in json.dumps(detail["data"])

        stages = _call_rpc(
            socket_path,
            database_path,
            "scheduler.tasks.stages",
            {"run_id": "run_feature_socket", "limit": 10},
        )
        assert stages["ok"] is True
        assert stages["data"]["matched_count"] == 1

        refs = _call_rpc(
            socket_path,
            database_path,
            "scheduler.tasks.refs",
            {"run_id": "run_feature_socket", "section": "inputs", "limit": 10},
        )
        assert refs["ok"] is True
        assert refs["data"]["items"][0]["role"] == "input"
        assert "uri" not in json.dumps(refs["data"])

        invalid_section = _call_rpc(
            socket_path,
            database_path,
            "scheduler.tasks.refs",
            {"run_id": "run_feature_socket", "section": "logs"},
        )
        assert invalid_section["ok"] is False
        assert invalid_section["error"]["code"] == "INVALID_CONFIG"

        missing_task = _call_rpc(
            socket_path,
            database_path,
            "scheduler.tasks.get",
            {"run_id": "run_missing_socket"},
        )
        assert missing_task["ok"] is False
        assert missing_task["error"]["code"] == "SCHEDULER_TASK_NOT_FOUND"

        legacy = _call_rpc(socket_path, database_path, "runs.list", {"limit": 10})
        assert legacy["ok"] is True
        assert [item["run_id"] for item in legacy["data"]["items"]] == [
            "run_feature_socket"
        ]

        unknown = _call_rpc(
            socket_path,
            database_path,
            "scheduler.tasks.list",
            {"database": str(database_path)},
        )
        assert unknown["ok"] is False
        assert unknown["error"]["code"] == "INVALID_REQUEST"
        assert unknown["error"]["details"]["unknown"] == ["database"]

        invalid_cursor = _call_rpc(
            socket_path,
            database_path,
            "scheduler.tasks.list",
            {"cursor": "broken"},
        )
        assert invalid_cursor["ok"] is False
        assert invalid_cursor["error"]["code"] == "INVALID_CURSOR"

        forbidden = _call_rpc(
            socket_path,
            database_path,
            "scheduler.sql",
            {"sql": "DELETE FROM runs"},
        )
        assert forbidden["ok"] is False
        assert forbidden["error"]["code"] == "INVALID_REQUEST"
    finally:
        _stop_owner(process)
