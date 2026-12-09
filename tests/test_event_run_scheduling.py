"""Typed Event Run preparation, queue routing, and frozen-input acceptance."""

from __future__ import annotations

import json
import subprocess
import sys
import threading
import time
from concurrent.futures import ThreadPoolExecutor
from datetime import timedelta
from pathlib import Path

import duckdb
import pytest

from quantsage_discovery.core.artifacts import hash_path
from quantsage_discovery.core.errors import WorkflowError
from quantsage_discovery.core.registry import (
    _SCHEMA_V1_CHECKSUM,
    _SCHEMA_V1_DDL,
    Registry,
    _DatabaseOwner,
)
from quantsage_discovery.research.detectors.common import DetectorConfigError
from quantsage_discovery.research.detectors.runtime import run_event_detector
from quantsage_discovery.research.errors import (
    ArtifactInvalidError,
    CoverageInsufficientError,
    DependencyNotReadyError,
    IdempotencyConflictError,
    ResearchValidationError,
    SourceScopeMissingError,
)
from quantsage_discovery.research.event_scheduling import (
    list_event_runs,
    submit_event_run,
    validate_event_run,
)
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
    make_study_document,
    refresh_source_fixture_refs,
)
from tests.test_research_owner_rpc import _call_rpc, _stop_process


def _rows(count: int = 12):
    return [
        {
            "event_time": SESSION_START + timedelta(seconds=index),
            "available_time": SESSION_START + timedelta(seconds=index),
            "value": float((index % 5) - 2),
        }
        for index in range(count)
    ]


def _request(fixture, *, key: str = "event-request") -> dict:
    config = event_config(fixture)
    scope = config["event_engine"]["scope"]
    return {
        "schema_version": "event_run_request_v1",
        "event_config": config,
        "request_key": key,
        "created_by": {"kind": "agent", "id": "event-scheduling-test"},
        "execution_context": {
            "source_refs": ["detector_fixture_source@1"],
            "split_ref": fixture.split_ref,
            "scope": scope,
        },
        "runtime_options": {"score_batch_rows": 2},
    }


def _fixture(tmp_path: Path):
    rows = _rows()
    fixture = make_detector_source(
        tmp_path / "source",
        rows=rows,
        scope_end=rows[-1]["event_time"] + timedelta(seconds=2),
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
    return fixture


def test_real_smoke_request_pins_existing_config_bytes() -> None:
    root = Path(__file__).resolve().parents[1]
    request = json.loads((
        root / "docs/steps/06_event_detector/event_run_request.real_smoke.json"
    ).read_text(encoding="utf-8"))
    config_path = Path(
        request["config_ref"]["uri"].removeprefix("file://")
    )
    assert config_path.is_file()
    assert hash_path(config_path) == request["config_ref"]["content_hash"]


def test_validate_and_submit_are_distinct_and_idempotent(tmp_path) -> None:
    fixture = _fixture(tmp_path)
    request = _request(fixture)

    validation = validate_event_run(fixture.registry, request)
    assert validation["valid"] is True
    assert validation["task_kind"] == "event"
    assert fixture.registry.get_run(validation["run_id"]) is None
    assert fixture.registry.get_research_dispatch(validation["run_id"]) is None
    assert not fixture.registry.get_run_stages(validation["run_id"])

    first = submit_event_run(fixture.registry, request)
    assert first["status"] == "REGISTERED"
    assert first["dispatch_status"] == "NOT_QUEUED"
    assert first["run_id"] == validation["run_id"]
    assert first["reused"] is False
    assert fixture.registry.get_research_dispatch(first["run_id"]) is None
    assert fixture.registry.get_run_stages(first["run_id"]) == []

    same = submit_event_run(fixture.registry, request)
    assert same["run_id"] == first["run_id"]
    assert same["reused"] is True

    changed = json.loads(json.dumps(request))
    changed["runtime_options"]["score_batch_rows"] = 3
    with pytest.raises(IdempotencyConflictError):
        submit_event_run(fixture.registry, changed)


def test_same_identity_different_request_keys_share_one_run(tmp_path) -> None:
    fixture = _fixture(tmp_path)
    first = submit_event_run(fixture.registry, _request(fixture, key="first-key"))
    second = submit_event_run(fixture.registry, _request(fixture, key="second-key"))
    assert second["run_id"] == first["run_id"]
    assert second["request_key"] == "second-key"


def test_typed_queue_preserves_feature_and_event_routes(tmp_path) -> None:
    fixture = _fixture(tmp_path)
    event = submit_event_run(fixture.registry, _request(fixture))
    fixture.registry.create_run(
        run_id="run_feature_route",
        config={"fixture": "feature"},
        config_hash="sha256:" + "2" * 64,
        data_snapshot_id=None,
        split_id=None,
        as_of_cutoff=None,
        code_revision="fixture",
        graph={"schema_version": "feature_fixture_graph_v1", "task_kind": "feature"},
    )
    feature = fixture.registry.enqueue_research_run(
        "run_feature_route", max_queued=4,
    )
    event_dispatch = fixture.registry.enqueue_research_run(
        event["run_id"], max_queued=4,
    )
    assert feature["task_kind"] == "feature"
    assert event_dispatch["task_kind"] == "event"
    claimed = fixture.registry.claim_research_tasks(limit=2)
    assert {task["run_id"]: task["task_kind"] for task in claimed} == {
        "run_feature_route": "feature",
        event["run_id"]: "event",
    }
    assert fixture.registry.research_dispatch_kind_status()["event"]["running"] == 1


def test_unknown_task_kind_is_rejected_before_enqueue(tmp_path) -> None:
    with Registry(tmp_path / "unknown.duckdb") as registry:
        registry.create_run(
            run_id="run_unknown_kind",
            config={},
            config_hash="sha256:" + "4" * 64,
            data_snapshot_id=None,
            split_id=None,
            as_of_cutoff=None,
            code_revision="fixture",
            graph={"task_kind": "arbitrary_code_path"},
        )
        with pytest.raises(WorkflowError, match="no recognized execution task_kind"):
            registry.enqueue_research_run("run_unknown_kind", max_queued=4)
        assert registry.get_research_dispatch("run_unknown_kind") is None


def test_legacy_queue_row_defaults_to_feature(tmp_path) -> None:
    with Registry(tmp_path / "legacy.duckdb") as registry:
        registry.create_run(
            run_id="run_legacy_feature",
            config={},
            config_hash="sha256:" + "3" * 64,
            data_snapshot_id=None,
            split_id=None,
            as_of_cutoff=None,
            code_revision="fixture",
            graph={"schema_version": "legacy_feature_graph_v1"},
        )
        registry._call(lambda connection: connection.execute(
            "INSERT INTO research_dispatch_queue("
            "run_id,status,requested_at,updated_at,attempt,error_json"
            ") VALUES(?,?,?,?,?,?)",
            ("run_legacy_feature", "QUEUED", "then", "then", 0, None),
        ))
        dispatch = registry.get_research_dispatch("run_legacy_feature")
        assert dispatch["task_kind"] == "feature"


def test_v8_queue_rows_upgrade_to_feature_kind(tmp_path) -> None:
    path = tmp_path / "v8.duckdb"
    connection = duckdb.connect(str(path))
    connection.execute(
        "CREATE TABLE schema_migrations (version INTEGER PRIMARY KEY, "
        "checksum VARCHAR NOT NULL, applied_at VARCHAR NOT NULL, "
        "duckdb_version VARCHAR NOT NULL)"
    )
    for statement in _SCHEMA_V1_DDL.split(";"):
        if statement.strip():
            connection.execute(statement)
    connection.execute(
        "INSERT INTO schema_migrations VALUES (1,?,?,?)",
        [_SCHEMA_V1_CHECKSUM, "then", duckdb.__version__],
    )
    migration_owner = object.__new__(_DatabaseOwner)
    for version in range(2, 9):
        getattr(
            migration_owner, f"_apply_migration_v{version}",
        )(connection)
    connection.execute(
        "INSERT INTO runs(run_id,config_json,config_hash,data_snapshot_id,split_id,"
        "as_of_cutoff,code_revision,graph_json,execution_json,status,created_at,updated_at) "
        "VALUES('run_v8_feature','{}','hash',NULL,NULL,NULL,'rev','{}','{}','COMPLETE',"
        "'then','then')"
    )
    connection.execute(
        "INSERT INTO research_dispatch_queue("
        "run_id,status,requested_at,updated_at,attempt,error_json"
        ") VALUES('run_v8_feature','DONE','then','then',1,NULL)"
    )
    connection.close()

    with Registry(path) as upgraded:
        assert upgraded.schema_version == 9
        assert upgraded.get_research_dispatch("run_v8_feature")["task_kind"] == "feature"
        assert upgraded.get_run_task_kind("run_v8_feature") == "feature"


def test_event_list_rejects_silently_ignored_feature_filters(tmp_path) -> None:
    fixture = _fixture(tmp_path)
    owner = ResearchOwner(fixture.registry.path, tmp_path / "owner.sock")
    owner._registry = fixture.registry
    owner._service = ResearchService(fixture.registry)
    with pytest.raises(ResearchValidationError, match="typed event/all listing"):
        owner._dispatch(
            "runs.list",
            {"task_kind": "event", "status": "COMPLETE"},
        )


def test_worker_consumes_frozen_payload_and_reuses_complete_run(tmp_path) -> None:
    fixture = _fixture(tmp_path)
    service = ResearchService(fixture.registry)
    submitted = submit_event_run(fixture.registry, _request(fixture))
    queued = fixture.registry.enqueue_research_run(
        submitted["run_id"], max_queued=4,
    )
    assert queued["task_kind"] == "event"
    claimed = fixture.registry.claim_research_tasks(limit=1)
    assert claimed == [{"run_id": submitted["run_id"], "task_kind": "event"}]

    result = service.execute_run(submitted["run_id"])
    assert result["status"] == "COMPLETE"
    status = service.get_run(submitted["run_id"])
    assert status["task_kind"] == "event"
    assert status["status"] == "COMPLETE"
    assert status["progress"]["scores"] > 0
    assert status["checkpoint_ref"] is not None

    cached = service.execute_run(submitted["run_id"])
    assert cached["status"] == "COMPLETE"
    assert cached["cached"] is True
    assert fixture.registry.get_research_dispatch(submitted["run_id"])["attempt"] == 1


def test_compatibility_revision_changes_execution_identity(tmp_path) -> None:
    fixture = _fixture(tmp_path)
    first = run_event_detector(
        fixture.registry,
        event_config(fixture),
        code_revision="compatible-a",
    )
    second = run_event_detector(
        fixture.registry,
        event_config(fixture),
        code_revision="compatible-b",
    )
    assert first["run_id"] != second["run_id"]
    assert first["manifest"]["execution_identity_hash"] != (
        second["manifest"]["execution_identity_hash"]
    )
    assert first["manifest"]["execution_identity"]["code_revision"] == "compatible-a"
    assert second["manifest"]["execution_identity"]["code_revision"] == "compatible-b"


def test_stage_success_reconciles_run_and_corrupt_artifacts_are_not_complete(
    tmp_path,
) -> None:
    fixture = _fixture(tmp_path)
    service = ResearchService(fixture.registry)
    submitted = submit_event_run(
        fixture.registry, _request(fixture, key="stage-run-window"),
    )
    completed = service.execute_run(submitted["run_id"])
    fixture.registry.finish_run(submitted["run_id"], "REGISTERED")
    reconciled = service.execute_run(submitted["run_id"])
    assert reconciled["cached"] is True
    assert fixture.registry.get_run(submitted["run_id"])["status"] == "COMPLETE"

    score_path = Path(
        completed["artifacts"]["scores"]["uri"].removeprefix("file://")
    )
    payload = score_path.read_bytes()
    score_path.unlink()
    try:
        with pytest.raises(ArtifactInvalidError, match="health"):
            service.get_run(submitted["run_id"])
    finally:
        score_path.write_bytes(payload)


def test_running_checkpoint_exposes_real_progress(tmp_path) -> None:
    fixture = _fixture(tmp_path)
    service = ResearchService(fixture.registry)
    submitted = submit_event_run(
        fixture.registry, _request(fixture, key="running-progress"),
    )
    entered = threading.Event()
    release = threading.Event()

    def hook(label, _details):
        if label == "after_score_checkpoint":
            entered.set()
            assert release.wait(timeout=10)

    with ThreadPoolExecutor(max_workers=1) as pool:
        future = pool.submit(
            service.execute_run, submitted["run_id"], fault_hook=hook,
        )
        assert entered.wait(timeout=10)
        status = service.get_run(submitted["run_id"])
        assert status["status"] == "RUNNING"
        assert status["progress"]["scores"] > 0
        assert status["checkpoint_progress"]["status"] == "RUNNING"
        assert status["last_progress_at"] is not None
        release.set()
        assert future.result(timeout=30)["status"] == "COMPLETE"


def test_payload_drift_fails_without_selecting_replacement(tmp_path) -> None:
    fixture = _fixture(tmp_path)
    service = ResearchService(fixture.registry)
    submitted = submit_event_run(fixture.registry, _request(fixture, key="drift"))
    execution = fixture.registry.get_run(submitted["run_id"])["execution"]
    frozen_result = execution["frozen_inputs"]["results"][0]
    value_uri = frozen_result["value_ref"]["uri"]
    payload = Path(value_uri.removeprefix("file://"))
    payload.write_bytes(b"changed after submit")

    with pytest.raises(DetectorConfigError, match="hash changed|artifact"):
        service.execute_run(submitted["run_id"])
    assert fixture.registry.get_run(submitted["run_id"])["status"] == "FAILED"
    assert (
        fixture.registry.get_run(submitted["run_id"])["execution"]["frozen_inputs"]
        ["results"][0]["result"]["result_id"]
        == "result_input_0"
    )


def test_concurrent_executors_share_one_identity_and_producer(tmp_path) -> None:
    fixture = _fixture(tmp_path)
    service = ResearchService(fixture.registry)
    submitted = submit_event_run(
        fixture.registry, _request(fixture, key="concurrent-producer"),
    )
    stored = fixture.registry.get_run(submitted["run_id"])

    def execute(_index: int):
        if _index == 1:
            return run_event_detector(
                fixture.registry,
                stored["config"],
                code_revision=stored["code_revision"],
            )
        return service.execute_run(submitted["run_id"])

    with ThreadPoolExecutor(max_workers=2) as pool:
        results = list(pool.map(execute, range(2)))
    assert all(result["status"] == "COMPLETE" for result in results)
    assert {result["run_id"] for result in results} == {submitted["run_id"]}
    stages = [
        stage for stage in fixture.registry.get_run_stages(submitted["run_id"])
        if stage["stage_name"] == "research_step_6"
    ]
    assert len(stages) == 1
    assert stages[0]["status"] == "SUCCEEDED"
    assert stages[0]["attempt"] == 1


def test_owner_rpc_surface_and_event_listing(tmp_path) -> None:
    fixture = _fixture(tmp_path)
    owner = ResearchOwner(
        fixture.registry.path,
        tmp_path / "owner.sock",
    )
    owner._registry = fixture.registry
    owner._service = ResearchService(fixture.registry)
    request = _request(fixture, key="rpc-surface")

    validation = owner._dispatch("events.validate", {"request": request})
    assert validation["valid"] is True
    submitted = owner._dispatch("events.submit", {"request": request})
    assert submitted["status"] == "REGISTERED"
    dispatched = owner._dispatch(
        "runs.execute", {"run_id": submitted["run_id"]},
    )
    assert dispatched["task_kind"] == "event"
    assert dispatched["dispatch_status"] == "QUEUED"

    listed = owner._dispatch(
        "runs.list", {"task_kind": "event", "limit": 10},
    )
    assert listed["schema_version"] == "event_run_list_v1"
    assert listed["items"][0]["run_id"] == submitted["run_id"]
    direct = list_event_runs(fixture.registry, limit=10)
    assert direct["items"][0]["run_id"] == submitted["run_id"]


def test_rpc_execute_reuses_healthy_complete_event_without_requeue(tmp_path) -> None:
    fixture = _fixture(tmp_path)
    service = ResearchService(fixture.registry)
    submitted = submit_event_run(
        fixture.registry, _request(fixture, key="rpc-completed"),
    )
    assert service.execute_run(submitted["run_id"])["status"] == "COMPLETE"
    owner = ResearchOwner(
        fixture.registry.path,
        tmp_path / "owner.sock",
    )
    owner._registry = fixture.registry
    owner._service = service
    result = owner._dispatch(
        "runs.execute", {"run_id": submitted["run_id"]},
    )
    assert result["dispatch_status"] == "DONE"
    assert result["completed"] is True
    assert result["reused"] is True
    assert fixture.registry.get_research_dispatch(submitted["run_id"]) is None


def test_non_success_executor_result_marks_dispatch_failed(tmp_path) -> None:
    fixture = _fixture(tmp_path)
    submitted = submit_event_run(
        fixture.registry, _request(fixture, key="non-success"),
    )
    fixture.registry.enqueue_research_run(submitted["run_id"], max_queued=4)
    fixture.registry.claim_research_tasks(limit=1)
    owner = ResearchOwner(fixture.registry.path, tmp_path / "owner.sock")
    owner._registry = fixture.registry
    owner._service = ResearchService(fixture.registry)
    owner._service.execute_run = lambda *_args, **_kwargs: {"status": "FAILED"}
    owner._execute_queued_run(submitted["run_id"], "event")
    dispatch = fixture.registry.get_research_dispatch(submitted["run_id"])
    assert dispatch["status"] == "FAILED"
    assert dispatch["error"]["code"] == "EXECUTION_ERROR"


def test_event_scope_and_source_authorization_mismatch_is_rejected(tmp_path) -> None:
    fixture = _fixture(tmp_path)
    request = _request(fixture)
    request["execution_context"]["source_refs"] = ["different_source@1"]
    with pytest.raises(Exception, match="authorize"):
        validate_event_run(fixture.registry, request)

    request = _request(fixture)
    request["execution_context"]["scope"]["instruments"] = ["OTHER"]
    with pytest.raises(Exception, match="scope"):
        validate_event_run(fixture.registry, request)

    assert fixture.registry.list_task_runs(task_kind="event")[0] == []


def test_missing_instrument_session_and_partial_range_are_rejected(tmp_path) -> None:
    fixture = _fixture(tmp_path)

    missing_instrument = _request(fixture, key="missing-instrument")
    missing_instrument["event_config"]["event_engine"]["scope"]["instruments"] = ["OTHER"]
    missing_instrument["execution_context"]["scope"]["instruments"] = ["OTHER"]
    with pytest.raises(CoverageInsufficientError, match="instrument"):
        validate_event_run(fixture.registry, missing_instrument)

    missing_session = _request(fixture, key="missing-session")
    for scope in (
        missing_session["event_config"]["event_engine"]["scope"],
        missing_session["execution_context"]["scope"],
    ):
        scope["session_filter"] = ["synthetic:2026-01-05:missing_session"]
    with pytest.raises(CoverageInsufficientError, match="session"):
        validate_event_run(fixture.registry, missing_session)

    partial = _request(fixture, key="partial-range")
    for scope in (
        partial["event_config"]["event_engine"]["scope"],
        partial["execution_context"]["scope"],
    ):
        scope["start"] = (SESSION_START - timedelta(seconds=1)).isoformat()
        scope["end"] = (
            SESSION_START + timedelta(seconds=14)
        ).isoformat()
    with pytest.raises(CoverageInsufficientError, match="not fully covered|partially covered"):
        validate_event_run(fixture.registry, partial)

    assert fixture.registry.list_task_runs(task_kind="event")[0] == []


def test_execution_identity_isolates_publication_scopes(tmp_path) -> None:
    fixture = _fixture(tmp_path)
    first = submit_event_run(fixture.registry, _request(fixture, key="full-scope"))

    narrow = _request(fixture, key="narrow-scope")
    narrow_end = (SESSION_START + timedelta(seconds=10)).isoformat()
    narrow["event_config"]["event_engine"]["scope"]["end"] = narrow_end
    narrow["execution_context"]["scope"]["end"] = narrow_end
    second = submit_event_run(fixture.registry, narrow)

    assert first["run_id"] != second["run_id"]
    assert (
        fixture.registry.get_run(first["run_id"])["config"]["scope"]["end"]
        != fixture.registry.get_run(second["run_id"])["config"]["scope"]["end"]
    )
    assert first["request_hash"] != second["request_hash"]
    assert second["execution_identity_hash"] != first["execution_identity_hash"]
    assert second["identity_hash"] == first["identity_hash"]


def test_invalid_latest_result_health_blocks_submit(tmp_path) -> None:
    fixture = _fixture(tmp_path)
    result_id = fixture.registry.list_run_result_links(
        fixture.input_run_id
    )[0]["result_id"]
    fixture.registry.append_feature_result_health(
        result_id=result_id, status="invalid", reason="fixture became unavailable",
    )
    with pytest.raises(DependencyNotReadyError, match="not healthy"):
        validate_event_run(fixture.registry, _request(fixture, key="invalid-health"))
    assert fixture.registry.list_task_runs(task_kind="event")[0] == []


def test_split_without_read_ranges_and_unauthorized_source_are_rejected(tmp_path) -> None:
    fixture = _fixture(tmp_path)
    request = _request(fixture, key="missing-read-ranges")
    split_path = Path(fixture.split_ref["uri"].removeprefix("file://"))
    split_document = json.loads(split_path.read_text(encoding="utf-8"))
    split_document.pop("read_ranges")
    split_path.write_text(
        json.dumps(split_document, sort_keys=True, separators=(",", ":")) + "\n",
        encoding="utf-8",
    )
    new_split_ref = {
        **fixture.split_ref,
        "content_hash": hash_path(split_path),
    }
    request["event_config"]["event_engine"]["split_ref"] = new_split_ref
    request["execution_context"]["split_ref"] = new_split_ref
    with pytest.raises(CoverageInsufficientError, match="read_ranges"):
        validate_event_run(fixture.registry, request)

    other = _fixture(tmp_path / "other")
    unauthorized = _request(other, key="unknown-source")
    unauthorized["execution_context"]["source_refs"] = ["unknown_source@1"]
    with pytest.raises(Exception, match="source_refs|unknown"):
        validate_event_run(other.registry, unauthorized)


def test_study_allowed_scope_is_enforced_when_bound(tmp_path) -> None:
    fixture = _fixture(tmp_path)
    study = make_study_document(
        study_id="event_scope_study",
        source_refs=("detector_fixture_source@1",),
        instrument_id=INSTRUMENT,
    )
    study["feature_set_refs"] = ["detector_fixture@1"]
    study["limits"]["allowed_scope"] = [{
        "instruments": [INSTRUMENT],
        "start": SESSION_START.isoformat(),
        "end": (SESSION_START + timedelta(seconds=5)).isoformat(),
        "session_filter": [SESSION],
    }]
    created = fixture.service.create_study(study)
    request = _request(fixture, key="study-scope")
    request["execution_context"]["study_id"] = "event_scope_study"
    request["execution_context"]["study_revision"] = created["revision"]
    with pytest.raises(SourceScopeMissingError, match="allowed_scope"):
        validate_event_run(fixture.registry, request)


def test_independent_owner_executes_after_submit_client_exits(tmp_path) -> None:
    fixture = _fixture(tmp_path)
    submitted = submit_event_run(
        fixture.registry, _request(fixture, key="independent-owner"),
    )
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
        cwd=Path(__file__).resolve().parents[1],
        text=True,
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
    )
    try:
        deadline = time.monotonic() + 10
        while time.monotonic() < deadline:
            if process.poll() is not None:
                stdout, stderr = process.communicate(timeout=1)
                pytest.fail(f"event owner exited early:\n{stdout}\n{stderr}")
            if socket_path.exists():
                try:
                    status = _call_rpc(
                        socket_path, database, "owner.status", {}, timeout=0.25,
                    )
                    if status["ok"]:
                        break
                except (OSError, TimeoutError):
                    pass
            time.sleep(0.02)
        else:
            pytest.fail("event owner did not become responsive")
        registered = _call_rpc(
            socket_path,
            database,
            "runs.get",
            {"run_id": submitted["run_id"]},
        )
        assert registered["ok"] is True
        assert registered["data"]["status"] == "REGISTERED"
        assert registered["data"]["dispatch_status"] == "NOT_QUEUED"

        executed = _call_rpc(
            socket_path,
            database,
            "runs.execute",
            {"run_id": submitted["run_id"]},
        )
        assert executed["ok"] is True
        assert executed["data"]["task_kind"] == "event"
        completed = None
        deadline = time.monotonic() + 60
        while time.monotonic() < deadline:
            response = _call_rpc(
                socket_path,
                database,
                "runs.get",
                {"run_id": submitted["run_id"]},
            )
            assert response["ok"] is True
            completed = response["data"]
            if (
                completed["status"] == "COMPLETE"
                and completed["dispatch_status"] == "DONE"
            ) or (
                completed["status"] == "FAILED"
                and completed["dispatch_status"] == "FAILED"
            ):
                break
            time.sleep(0.05)
        assert completed is not None
        assert completed["status"] == "COMPLETE", json.dumps(completed, sort_keys=True)
        assert completed["dispatch_status"] == "DONE"
        assert completed["progress"]["scores"] > 0
    finally:
        _stop_process(process)


def test_owner_kill_after_checkpoint_resumes_without_new_identity(tmp_path) -> None:
    fixture = _fixture(tmp_path)
    submitted = submit_event_run(
        fixture.registry, _request(fixture, key="kill-recovery"),
    )
    database = fixture.registry.path
    fixture.registry.close()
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
    if label != "after_group_checkpoint" or marker_path.exists():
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
        cwd=Path(__file__).resolve().parents[1],
        text=True,
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
    )
    restarted = None
    try:
        deadline = time.monotonic() + 10
        while time.monotonic() < deadline and not socket_path.exists():
            if process.poll() is not None:
                stdout, stderr = process.communicate(timeout=1)
                pytest.fail(f"hook owner exited early:\n{stdout}\n{stderr}")
            time.sleep(0.02)
        while time.monotonic() < deadline:
            try:
                ready = _call_rpc(
                    socket_path, database, "owner.status", {}, timeout=0.25,
                )
                if ready["ok"]:
                    break
            except (OSError, TimeoutError):
                time.sleep(0.02)
        else:
            pytest.fail("hook owner did not become responsive")
        executed = _call_rpc(
            socket_path,
            database,
            "runs.execute",
            {"run_id": submitted["run_id"]},
        )
        assert executed["ok"] is True
        deadline = time.monotonic() + 15
        while time.monotonic() < deadline and not marker.exists():
            if process.poll() is not None:
                stdout, stderr = process.communicate(timeout=1)
                pytest.fail(f"hook owner exited before checkpoint:\n{stdout}\n{stderr}")
            time.sleep(0.02)
        if not marker.exists():
            current = _call_rpc(
                socket_path,
                database,
                "runs.get",
                {"run_id": submitted["run_id"]},
            )
            pytest.fail(
                "event owner did not reach the checkpoint hook: "
                + json.dumps(current, sort_keys=True)
            )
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
            cwd=Path(__file__).resolve().parents[1],
            text=True,
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
        )
        deadline = time.monotonic() + 10
        while time.monotonic() < deadline:
            if restarted.poll() is not None:
                stdout, stderr = restarted.communicate(timeout=1)
                pytest.fail(f"restarted event owner exited early:\n{stdout}\n{stderr}")
            if socket_path.exists():
                try:
                    status = _call_rpc(
                        socket_path, database, "owner.status", {}, timeout=0.25,
                    )
                    if status["ok"]:
                        break
                except (OSError, TimeoutError):
                    pass
            time.sleep(0.02)

        completed = None
        deadline = time.monotonic() + 60
        while time.monotonic() < deadline:
            response = _call_rpc(
                socket_path,
                database,
                "runs.get",
                {"run_id": submitted["run_id"]},
            )
            assert response["ok"] is True
            completed = response["data"]
            if (
                completed["status"] == "COMPLETE"
                and completed["dispatch_status"] == "DONE"
            ) or (
                completed["status"] == "FAILED"
                and completed["dispatch_status"] == "FAILED"
            ):
                break
            time.sleep(0.05)
        assert completed is not None
        assert completed["status"] == "COMPLETE", json.dumps(completed, sort_keys=True)
        assert completed["run_id"] == submitted["run_id"]
        assert completed["dispatch_status"] == "DONE"
        assert completed["dispatch_attempt"] >= 2
        assert completed["progress"]["scores"] > 0
    finally:
        release.touch(exist_ok=True)
        if process.poll() is None:
            process.kill()
            process.wait(timeout=5)
        if restarted is not None:
            _stop_process(restarted)
