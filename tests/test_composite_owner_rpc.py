"""Typed Composite Run scheduling, owner routing, and recovery tests."""

from __future__ import annotations

import json
import subprocess
import sys
import time
from datetime import timedelta
from pathlib import Path

import pytest

from quantsage_discovery.core.artifacts import hash_path
from quantsage_discovery.research.composite_scheduling import (
    list_composite_runs,
    submit_composite_run,
    validate_composite_run,
)
from quantsage_discovery.research.detectors.runtime import run_event_detector
from quantsage_discovery.research.errors import (
    ArtifactInvalidError,
    DependencyNotReadyError,
    IdempotencyConflictError,
    SourceScopeMissingError,
)
from quantsage_discovery.research.event_scheduling import submit_event_run
from quantsage_discovery.research.rpc import ResearchOwner
from quantsage_discovery.research.service import ResearchService
from tests.detector_fixtures import (
    INSTRUMENT,
    SESSION,
    SESSION_START,
    TRADE_DATE,
    event_config,
    make_detector_source,
)
from tests.research_fixtures import (
    make_source_fixture,
    refresh_source_fixture_refs,
)
from tests.test_research_owner_rpc import _call_rpc, _stop_process

ROOT = Path(__file__).resolve().parents[1]
RULES = (
    ROOT
    / "configs/research/treasury_2025_q1/events/"
    "composite_rules.v2.uncalibrated.json"
)
CONFIRMATION = (
    ROOT
    / "configs/research/treasury_2025_q1/events/"
    "composite_rules.v2.confirmation.json"
)
ITEMS = (
    "spread_now",
    "obi_touch_now",
    "depth_level_now",
    "quote_interval_now",
    "obi_broad",
    "coverage_stress",
    "size_cost",
    "price_move_fast",
    "price_move_slow",
)


def test_real_smoke_request_pins_existing_composite_config_bytes() -> None:
    request = json.loads((
        ROOT / "docs/modules/composite_events/composite_run_request.real_smoke.json"
    ).read_text(encoding="utf-8"))
    config_path = Path(request["config_ref"]["uri"].removeprefix("file://"))
    assert config_path.is_file()
    assert hash_path(config_path) == request["config_ref"]["content_hash"]


def _rows(count: int = 13) -> list[dict]:
    values = (0.0, 0.1, -0.1, 0.2, -0.2, 0.4, -0.4)
    return [
        {
            "event_time": SESSION_START + timedelta(seconds=index),
            "available_time": SESSION_START + timedelta(seconds=index),
            "value": values[index % len(values)],
        }
        for index in range(count)
    ]


def _fixture(tmp_path: Path, *, max_batch_rows: int = 2):
    rows = _rows()
    fixture = make_detector_source(
        tmp_path / "source",
        rows=rows,
        item_ids=ITEMS,
        scope_end=rows[-1]["event_time"] + timedelta(seconds=2),
    )
    base_config = event_config(fixture, min_obs=2)
    base_config["event_engine"]["scope"]["session_filter"] = [SESSION]
    base = run_event_detector(
        fixture.registry,
        base_config,
        score_batch_rows=2,
    )

    source = make_source_fixture(
        tmp_path / "registered_source",
        source_id="detector_fixture_source",
        instrument_id=INSTRUMENT,
        trade_dates=(TRADE_DATE,),
    )
    access_path = source.paths["access_policy"]
    access = json.loads(access_path.read_text(encoding="utf-8"))
    access["split_refs"] = [{
        "uri": fixture.split_ref["uri"],
        "content_hash": fixture.split_ref["content_hash"],
    }]
    access_path.write_text(
        json.dumps(access, sort_keys=True, separators=(",", ":")) + "\n",
        encoding="utf-8",
    )
    session_policy_path = source.paths["session_policy"]
    session_policy = json.loads(session_policy_path.read_text(encoding="utf-8"))
    session_policy["sessions"] = [SESSION]
    session_policy_path.write_text(
        json.dumps(session_policy, sort_keys=True, separators=(",", ":")) + "\n",
        encoding="utf-8",
    )
    refresh_source_fixture_refs(source)
    for partition in source.document["coverage"]["partitions"]:
        if partition["instrument_id"] == INSTRUMENT:
            partition["session_ids"] = [SESSION]
    fixture.service.register_source(source.document)

    config = {
        "composite_engine": {
            "schema_version": "composite_engine_v1",
            "enabled": True,
            "rules_ref": {
                "uri": RULES.resolve().as_uri(),
                "content_hash": (
                    "sha256:c0839d8a151274a17d28c23ffbacb314"
                    "613ccbf481aa700d74d1cd0f67812db5"
                ),
            },
            "confirmation_ref": {
                "uri": CONFIRMATION.resolve().as_uri(),
                "content_hash": (
                    "sha256:19905ea938cafa61ed3bb2a1496c1a470"
                    "c570374fa434b9112d72809e29927ec"
                ),
            },
            "profile": "fast",
            "feature_set_ref": fixture.feature_set_ref,
            "feature_run_refs": [fixture.input_run_id],
            "base_detector_run_refs": [base["run_id"]],
            "item_outputs": {},
            "split_ref": fixture.split_ref,
            "scope": {
                "instruments": [INSTRUMENT],
                "start": fixture.scope["start"],
                "end": fixture.scope["end"],
                "session_filter": [SESSION],
            },
            "enabled_rule_types": [
                "directional_pressure",
                "liquidity_contraction",
                "price_impact",
                "pressure_price_divergence_proxy",
                "visible_liquidity_recovery_proxy",
                "activity_change",
                "cross_scale_divergence",
            ],
            "availability_mode": "research_only",
            "unknown_availability_policy": "event_time_replay",
            "missing_dependencies": "error",
            "resource_budget": {
                "max_batch_rows": max_batch_rows,
                "max_grids_per_partition": 100,
                "max_input_rows_per_partition": 100_000,
                "max_evidence_members": 64,
                "max_temporary_bytes": 1_000_000,
            },
            "step7_annotation": {
                "enabled": False,
                "regime_run_refs": [],
                "max_state_age": None,
                "state_mapping": None,
            },
        }
    }
    request = {
        "schema_version": "composite_run_request_v1",
        "composite_config": config,
        "request_key": "composite-request",
        "created_by": {"kind": "agent", "id": "composite-owner-test"},
        "execution_context": {
            "source_refs": ["detector_fixture_source@1"],
            "split_ref": fixture.split_ref,
            "scope": config["composite_engine"]["scope"],
        },
        "runtime_options": {},
    }
    return fixture, base, request


def _event_request(fixture) -> dict:
    config = event_config(fixture, min_obs=2)
    scope = config["event_engine"]["scope"]
    scope["session_filter"] = [SESSION]
    return {
        "schema_version": "event_run_request_v1",
        "event_config": config,
        "request_key": "event-composite-shared-queue",
        "created_by": {"kind": "agent", "id": "composite-owner-test"},
        "execution_context": {
            "source_refs": ["detector_fixture_source@1"],
            "split_ref": fixture.split_ref,
            "scope": scope,
        },
        "runtime_options": {"score_batch_rows": 2},
    }


def test_validate_submit_idempotency_and_scope_identity(tmp_path) -> None:
    fixture, _, request = _fixture(tmp_path)
    validation = validate_composite_run(fixture.registry, request)
    assert validation["valid"] is True
    assert validation["task_kind"] == "composite"
    assert fixture.registry.get_run(validation["run_id"]) is None
    assert fixture.registry.get_research_dispatch(validation["run_id"]) is None
    assert fixture.registry.get_run_stages(validation["run_id"]) == []

    first = submit_composite_run(fixture.registry, request)
    assert first["status"] == "REGISTERED"
    assert first["dispatch_status"] == "NOT_QUEUED"
    assert first["run_id"] == validation["run_id"]
    assert first["reused"] is False
    second = submit_composite_run(fixture.registry, request)
    assert second["run_id"] == first["run_id"]
    assert second["reused"] is True

    changed = json.loads(json.dumps(request))
    changed["composite_config"]["composite_engine"]["resource_budget"][
        "max_batch_rows"
    ] = 7
    with pytest.raises(IdempotencyConflictError):
        submit_composite_run(fixture.registry, changed)

    narrower = json.loads(json.dumps(request))
    narrower["request_key"] = "narrow-scope"
    narrower_end = (
        SESSION_START + timedelta(seconds=10)
    ).isoformat()
    for scope in (
        narrower["composite_config"]["composite_engine"]["scope"],
        narrower["execution_context"]["scope"],
    ):
        scope["end"] = narrower_end
    third = submit_composite_run(fixture.registry, narrower)
    assert third["run_id"] != first["run_id"]
    assert third["artifact_identity_hash"] != first["artifact_identity_hash"]
    assert third["base_identity_hash"] == first["base_identity_hash"]


def test_composite_uses_the_shared_typed_queue(tmp_path) -> None:
    fixture, _, request = _fixture(tmp_path)
    submitted = submit_composite_run(fixture.registry, request)
    submitted_event = submit_event_run(
        fixture.registry,
        _event_request(fixture),
    )
    fixture.registry.create_run(
        run_id="run_feature_composite_route",
        config={"fixture": True},
        config_hash="sha256:" + "8" * 64,
        data_snapshot_id=None,
        split_id=None,
        as_of_cutoff=None,
        code_revision="fixture",
        graph={"task_kind": "feature"},
    )
    feature = fixture.registry.enqueue_research_run(
        "run_feature_composite_route",
        max_queued=4,
    )
    composite = fixture.registry.enqueue_research_run(
        submitted["run_id"],
        max_queued=4,
    )
    event = fixture.registry.enqueue_research_run(
        submitted_event["run_id"],
        max_queued=4,
    )
    assert feature["task_kind"] == "feature"
    assert composite["task_kind"] == "composite"
    assert event["task_kind"] == "event"
    claimed = fixture.registry.claim_research_tasks(limit=3)
    assert {item["run_id"]: item["task_kind"] for item in claimed} == {
        "run_feature_composite_route": "feature",
        submitted["run_id"]: "composite",
        submitted_event["run_id"]: "event",
    }
    assert (
        fixture.registry.research_dispatch_kind_status()["composite"]["running"]
        == 1
    )


def test_worker_uses_frozen_inputs_and_reuses_complete_output(tmp_path) -> None:
    fixture, _, request = _fixture(tmp_path)
    service = ResearchService(fixture.registry)
    submitted = submit_composite_run(fixture.registry, request)
    queued = fixture.registry.enqueue_research_run(
        submitted["run_id"],
        max_queued=4,
    )
    assert queued["task_kind"] == "composite"
    assert fixture.registry.claim_research_tasks(limit=1) == [{
        "run_id": submitted["run_id"],
        "task_kind": "composite",
    }]

    completed = service.execute_run(submitted["run_id"])
    assert completed["status"] == "COMPLETE"
    status = service.get_run(submitted["run_id"])
    assert status["task_kind"] == "composite"
    assert status["status"] == "COMPLETE"
    assert status["progress"]["decisions"] > 0
    assert status["checkpoint_ref"] is not None

    cached = service.execute_run(submitted["run_id"])
    assert cached["status"] == "COMPLETE"
    assert cached["cached"] is True
    dispatch = fixture.registry.get_research_dispatch(submitted["run_id"])
    assert dispatch["attempt"] == 1


def test_frozen_payload_drift_fails_without_new_selection(tmp_path) -> None:
    fixture, _, request = _fixture(tmp_path)
    service = ResearchService(fixture.registry)
    submitted = submit_composite_run(fixture.registry, request)
    execution = fixture.registry.get_run(submitted["run_id"])["execution"]
    frozen = execution["frozen_inputs"]["raw_inputs"]["results"][0]
    value_path = Path(frozen["value_ref"]["uri"].removeprefix("file://"))
    value_path.write_bytes(b"changed after submit")
    with pytest.raises(Exception, match="hash changed|artifact"):
        service.execute_run(submitted["run_id"])
    run = fixture.registry.get_run(submitted["run_id"])
    assert run["status"] == "FAILED"
    assert (
        run["execution"]["frozen_inputs"]["raw_inputs"]["results"][0]
        ["result"]["result_id"]
        == frozen["result"]["result_id"]
    )


def test_latest_input_health_change_blocks_worker_and_keeps_identity(tmp_path) -> None:
    fixture, _, request = _fixture(tmp_path)
    service = ResearchService(fixture.registry)
    submitted = submit_composite_run(fixture.registry, request)
    execution = fixture.registry.get_run(submitted["run_id"])["execution"]
    result_id = execution["frozen_inputs"]["raw_inputs"]["results"][0][
        "result"
    ]["result_id"]
    fixture.registry.append_feature_result_health(
        result_id=result_id,
        status="invalid",
        reason="fixture health changed after submit",
    )
    with pytest.raises(DependencyNotReadyError, match="not healthy"):
        service.execute_run(submitted["run_id"])
    run = fixture.registry.get_run(submitted["run_id"])
    assert run["run_id"] == submitted["run_id"]
    assert run["status"] == "FAILED"


def test_corrupt_complete_output_and_run_status_are_reconciled(tmp_path) -> None:
    fixture, _, request = _fixture(tmp_path)
    service = ResearchService(fixture.registry)
    submitted = submit_composite_run(fixture.registry, request)
    completed = service.execute_run(submitted["run_id"])
    fixture.registry.finish_run(submitted["run_id"], "REGISTERED")
    status = service.get_run(submitted["run_id"])
    assert status["status"] == "COMPLETE"
    assert fixture.registry.get_run(submitted["run_id"])["status"] == "COMPLETE"

    trigger_path = Path(
        completed["artifacts"]["triggers"]["uri"].removeprefix("file://")
    )
    payload = trigger_path.read_bytes()
    trigger_path.unlink()
    try:
        with pytest.raises(ArtifactInvalidError, match="health"):
            service.get_run(submitted["run_id"])
        with pytest.raises(ArtifactInvalidError, match="health"):
            service.execute_run(submitted["run_id"])
    finally:
        trigger_path.write_bytes(payload)


def test_rpc_surface_and_composite_listing(tmp_path) -> None:
    fixture, _, request = _fixture(tmp_path)
    owner = ResearchOwner(fixture.registry.path, tmp_path / "owner.sock")
    owner._registry = fixture.registry
    owner._service = ResearchService(fixture.registry)

    validation = owner._dispatch("composites.validate", {"request": request})
    assert validation["task_kind"] == "composite"
    submitted = owner._dispatch("composites.submit", {"request": request})
    dispatched = owner._dispatch(
        "runs.execute",
        {"run_id": submitted["run_id"]},
    )
    assert dispatched["task_kind"] == "composite"
    assert dispatched["dispatch_status"] == "QUEUED"

    listed = owner._dispatch(
        "runs.list",
        {"task_kind": "composite", "limit": 10},
    )
    assert listed["schema_version"] == "composite_run_list_v1"
    assert listed["items"][0]["run_id"] == submitted["run_id"]
    alias = owner._dispatch("composites.list", {"limit": 10})
    assert alias["items"][0]["run_id"] == submitted["run_id"]
    direct = list_composite_runs(fixture.registry, limit=10)
    assert direct["items"][0]["run_id"] == submitted["run_id"]


def test_rpc_reuses_healthy_complete_composite_without_requeue(tmp_path) -> None:
    fixture, _, request = _fixture(tmp_path)
    service = ResearchService(fixture.registry)
    submitted = submit_composite_run(fixture.registry, request)
    assert service.execute_run(submitted["run_id"])["status"] == "COMPLETE"
    owner = ResearchOwner(fixture.registry.path, tmp_path / "owner.sock")
    owner._registry = fixture.registry
    owner._service = service
    result = owner._dispatch(
        "runs.execute",
        {"run_id": submitted["run_id"]},
    )
    assert result["dispatch_status"] == "DONE"
    assert result["completed"] is True
    assert result["reused"] is True
    assert fixture.registry.get_research_dispatch(submitted["run_id"]) is None


def test_source_authorization_is_checked_before_registration(tmp_path) -> None:
    fixture, _, request = _fixture(tmp_path)
    unauthorized = json.loads(json.dumps(request))
    unauthorized["request_key"] = "unknown-source"
    unauthorized["execution_context"]["source_refs"] = ["unknown_source@1"]
    with pytest.raises(SourceScopeMissingError):
        validate_composite_run(fixture.registry, unauthorized)
    assert fixture.registry.list_task_runs(task_kind="composite")[0] == []


def test_independent_owner_executes_after_client_disconnect(tmp_path) -> None:
    fixture, _, request = _fixture(tmp_path)
    submitted = submit_composite_run(fixture.registry, request)
    database = fixture.registry.path
    fixture.registry.close()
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
        cwd=ROOT,
        text=True,
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
    )
    try:
        deadline = time.monotonic() + 10
        while time.monotonic() < deadline:
            if process.poll() is not None:
                stdout, stderr = process.communicate(timeout=1)
                pytest.fail(f"composite owner exited early:\n{stdout}\n{stderr}")
            if socket_path.exists():
                try:
                    status = _call_rpc(
                        socket_path,
                        database,
                        "owner.status",
                        {},
                        timeout=0.25,
                    )
                    if status["ok"]:
                        break
                except (OSError, TimeoutError):
                    pass
            time.sleep(0.02)
        executed = _call_rpc(
            socket_path,
            database,
            "runs.execute",
            {"run_id": submitted["run_id"]},
        )
        assert executed["ok"] is True
        completed = None
        deadline = time.monotonic() + 20
        while time.monotonic() < deadline:
            response = _call_rpc(
                socket_path,
                database,
                "runs.get",
                {"run_id": submitted["run_id"]},
            )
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
    finally:
        _stop_process(process)


def test_owner_kill_after_composite_checkpoint_resumes_same_run(tmp_path) -> None:
    fixture, _, request = _fixture(tmp_path, max_batch_rows=1)
    submitted = submit_composite_run(fixture.registry, request)
    database = fixture.registry.path
    fixture.registry.close()
    socket_path = tmp_path / "owner" / "research.sock"
    socket_path.parent.mkdir(mode=0o700)
    marker = tmp_path / "composite-paused.json"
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
    if label != "after_fragment_checkpoint" or marker_path.exists():
        return
    marker_path.write_text(
        json.dumps({"label": label, **details}, default=str), encoding="utf-8"
    )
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
        cwd=ROOT,
        text=True,
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
    )
    restarted = None
    try:
        deadline = time.monotonic() + 10
        while time.monotonic() < deadline:
            if process.poll() is not None:
                stdout, stderr = process.communicate(timeout=1)
                pytest.fail(f"hook owner exited early:\n{stdout}\n{stderr}")
            if socket_path.exists():
                try:
                    ready = _call_rpc(
                        socket_path,
                        database,
                        "owner.status",
                        {},
                        timeout=0.25,
                    )
                    if ready["ok"]:
                        break
                except (OSError, TimeoutError):
                    pass
            time.sleep(0.02)
        executed = _call_rpc(
            socket_path,
            database,
            "runs.execute",
            {"run_id": submitted["run_id"]},
        )
        assert executed["ok"] is True
        deadline = time.monotonic() + 20
        while time.monotonic() < deadline and not marker.exists():
            if process.poll() is not None:
                stdout, stderr = process.communicate(timeout=1)
                pytest.fail(
                    f"owner exited before composite checkpoint:\n{stdout}\n{stderr}"
                )
            time.sleep(0.02)
        assert marker.exists()
        marker_document = json.loads(marker.read_text(encoding="utf-8"))
        assert marker_document["run_id"] == submitted["run_id"]
        process.kill()
        process.wait(timeout=5)
        release.touch()

        restarted = subprocess.Popen(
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
            cwd=ROOT,
            text=True,
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
        )
        deadline = time.monotonic() + 10
        while time.monotonic() < deadline:
            if restarted.poll() is not None:
                stdout, stderr = restarted.communicate(timeout=1)
                pytest.fail(
                    f"restarted composite owner exited early:\n{stdout}\n{stderr}"
                )
            if socket_path.exists():
                try:
                    ready = _call_rpc(
                        socket_path,
                        database,
                        "owner.status",
                        {},
                        timeout=0.25,
                    )
                    if ready["ok"]:
                        break
                except (OSError, TimeoutError):
                    pass
            time.sleep(0.02)
        completed = None
        deadline = time.monotonic() + 30
        while time.monotonic() < deadline:
            response = _call_rpc(
                socket_path,
                database,
                "runs.get",
                {"run_id": submitted["run_id"]},
            )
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
        assert completed["run_id"] == submitted["run_id"]
        assert completed["dispatch_status"] == "DONE"
        assert completed["dispatch_attempt"] >= 2
    finally:
        release.touch(exist_ok=True)
        if process.poll() is None:
            process.kill()
            process.wait(timeout=5)
        if restarted is not None:
            _stop_process(restarted)


def test_cli_composite_validation_uses_owner_rpc(tmp_path) -> None:
    fixture, _, request = _fixture(tmp_path)
    database = fixture.registry.path
    fixture.registry.close()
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
        cwd=ROOT,
        text=True,
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
    )
    try:
        deadline = time.monotonic() + 10
        while time.monotonic() < deadline:
            if process.poll() is not None:
                stdout, stderr = process.communicate(timeout=1)
                pytest.fail(f"owner exited early:\n{stdout}\n{stderr}")
            if socket_path.exists():
                try:
                    ready = _call_rpc(
                        socket_path,
                        database,
                        "owner.status",
                        {},
                        timeout=0.25,
                    )
                    if ready["ok"]:
                        break
                except (OSError, TimeoutError):
                    pass
            time.sleep(0.02)
        completed = subprocess.run(
            [
                sys.executable,
                "-m",
                "quantsage_discovery.cli",
                "research",
                "composites",
                "validate",
                "--database",
                str(database),
                "--socket",
                str(socket_path),
                "--input",
                "-",
            ],
            cwd=ROOT,
            input=json.dumps(request),
            text=True,
            capture_output=True,
            timeout=10,
            check=False,
        )
        assert completed.returncode == 0, completed.stderr
        response = json.loads(completed.stdout)
        assert response["ok"] is True
        assert response["data"]["task_kind"] == "composite"
    finally:
        _stop_process(process)
