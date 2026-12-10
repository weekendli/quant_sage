"""S02 bounded Scheduler detail, stage, reference, and progress tests."""

from __future__ import annotations

import json

import pytest

from quantsage_discovery.core import Registry
from quantsage_discovery.core.artifacts import ArtifactStore
from quantsage_discovery.research.errors import ResearchValidationError
from quantsage_discovery.research.scheduler_queries import (
    InvalidCursorError,
    SchedulerQueries,
    SchedulerTaskNotFoundError,
)

RUN_CREATED = "2026-05-01T00:00:00+00:00"
RUN_UPDATED = "2026-05-01T00:05:00+00:00"


def _json(value) -> str:
    return json.dumps(value, sort_keys=True, separators=(",", ":"))


def _insert_run(
    registry: Registry,
    run_id: str,
    *,
    task_kind: str,
    status: str,
    config: dict | None = None,
    request: dict | None = None,
    plan: dict | None = None,
    execution: dict | None = None,
    summary: dict | None = None,
    study_id: str | None = None,
    graph: dict | None = None,
) -> None:
    graph = graph or {"task_kind": task_kind}

    def insert(connection):
        connection.execute(
            """
            INSERT INTO runs(
              run_id,config_json,config_hash,data_snapshot_id,split_id,as_of_cutoff,
              code_revision,graph_json,execution_json,status,created_at,updated_at,
              research_study_id,request_key,request_hash,plan_hash,
              research_request_json,research_plan_json,research_summary_json
            ) VALUES(?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)
            """,
            (
                run_id,
                _json(config or {"schema_version": f"{task_kind}_config_v1"}),
                f"sha256:config:{run_id}",
                None,
                None,
                None,
                "fixture-revision",
                _json(graph),
                _json(execution or {}),
                status,
                RUN_CREATED,
                RUN_UPDATED,
                study_id,
                f"request-{run_id}",
                f"sha256:request:{run_id}",
                f"sha256:plan:{run_id}",
                _json(request or {}),
                _json(plan or {}),
                _json(summary or {}),
            ),
        )

    registry._call(insert)


def _insert_queue(
    registry: Registry,
    run_id: str,
    *,
    task_kind: str,
    status: str = "DONE",
    attempt: int = 1,
    error: dict | None = None,
) -> None:
    registry._call(lambda connection: connection.execute(
        """
        INSERT INTO research_dispatch_queue(
          run_id,status,requested_at,updated_at,attempt,error_json,task_kind
        ) VALUES(?,?,?,?,?,?,?)
        """,
        (
            run_id,
            status,
            "2026-05-01T00:01:00+00:00",
            "2026-05-01T00:02:00+00:00",
            attempt,
            None if error is None else _json(error),
            task_kind,
        ),
    ))


def _insert_stage(
    registry: Registry,
    run_id: str,
    stage_run_id: str,
    *,
    name: str = "stage",
    status: str = "SUCCEEDED",
    attempt: int = 1,
    inputs: dict | None = None,
    artifacts: dict | None = None,
    metrics: dict | None = None,
    error: dict | str | None = None,
    started_at: str | None = None,
    finished_at: str | None = None,
) -> None:
    registry._call(lambda connection: connection.execute(
        """
        INSERT INTO stage_runs(
          stage_run_id,run_id,stage_name,stage_version,partition_json,status,attempt,
          started_at,finished_at,inputs_json,artifacts_json,metrics_json,error_json,
          work_key,research_role
        ) VALUES(?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)
        """,
        (
            stage_run_id,
            run_id,
            name,
            "1",
            "{}",
            status,
            attempt,
            started_at,
            finished_at,
            _json(inputs or {}),
            _json(artifacts or {}),
            _json(metrics or {}),
            None if error is None else _json(error),
            f"work-{stage_run_id}",
            "requested",
        ),
    ))


def _ref(identifier: str, *, content_hash: str | None = None) -> dict:
    return {
        "artifact_id": identifier,
        "artifact_type": "parquet",
        "schema_version": "fixture_table_v1",
        "uri": "file:///private/should-not-leak.parquet",
        "content_hash": content_hash or f"sha256:{identifier}",
        "manifest_uri": "file:///private/should-not-leak-manifest.json",
    }


def _four_kind_fixture(registry: Registry) -> dict[str, str]:
    feature = "run_feature_detail"
    _insert_run(
        registry,
        feature,
        task_kind="feature",
        status="COMPLETE",
        study_id="study_feature",
        config={
            "schema_version": "feature_config_v1",
            "feature_set_ref": "feature_set@1",
            "secret": "must-not-leak",
        },
        request={
            "schema_version": "research_request_v1",
            "study_id": "study_feature",
            "study_revision": 3,
        },
        plan={
            "feature_set_ref": "feature_set@1",
            "feature_set_hash": "sha256:feature-set",
            "source_refs": ["source@1"],
            "split_id": "train",
            "split_ref": {
                "content_hash": "sha256:split",
                "uri": "file:///private/split.json",
            },
            "scope": {
                "instruments": ["T2603"],
                "start": "2026-01-05T01:00:00+00:00",
                "end": "2026-01-05T02:00:00+00:00",
            },
            "selected_item_ids": ["a", "b"],
        },
        summary={"requested": 2},
    )
    _insert_queue(registry, feature, task_kind="feature")
    _insert_stage(
        registry,
        feature,
        "stage_feature_a",
        name="research_step_3",
        status="SUCCEEDED",
        inputs={"raw": _ref("input_feature")},
        artifacts={"value": _ref("artifact_feature")},
        metrics={"rows": 10},
    )

    event = "run_event_detail"
    _insert_run(
        registry,
        event,
        task_kind="event",
        status="RUNNING",
        execution={
            "schema_version": "event_execution_v1",
            "task_kind": "event",
            "request_hash": "sha256:event-request",
            "identity_hash": "sha256:event-identity",
            "request": {
                "schema_version": "event_run_request_v1",
                "config_ref": {
                    "uri": "file:///private/event-config.yaml",
                    "content_hash": "sha256:event-config",
                },
                "event_config": {
                    "feature_set_ref": "feature_set@1",
                    "availability_mode": "research_only",
                    "split_ref": {
                        "split_id": "train",
                        "content_hash": "sha256:split",
                        "uri": "file:///private/event-split.json",
                    },
                    "scope": {"instruments": ["T2603"]},
                    "items": [{"item_id": "a"}, {"item_id": "b"}],
                },
                "execution_context": {
                    "study_id": "study_event",
                    "study_revision": 2,
                    "source_refs": ["source@1"],
                },
            },
            "source_refs": ["source@1"],
            "quality_flags": ["research_only", "availability_unverified"],
        },
    )
    _insert_queue(registry, event, task_kind="event", status="RUNNING")
    _insert_stage(
        registry,
        event,
        "stage_event",
        name="research_step_6",
        status="RUNNING",
        metrics={"scores": 4, "triggers": 1, "episodes": 0},
    )

    composite = "run_composite_detail"
    _insert_run(
        registry,
        composite,
        task_kind="composite",
        status="PARTIAL",
        execution={
            "schema_version": "composite_execution_v1",
            "task_kind": "composite",
            "request_hash": "sha256:composite-request",
            "partition_count": 4,
            "artifact_identity_hash": "sha256:artifact-identity",
            "config": {
                "profile": "fast",
                "feature_set_ref": "feature_set@1",
                "split_ref": {
                    "split_id": "train",
                    "content_hash": "sha256:split",
                },
                "scope": {"instruments": ["T2603"]},
            },
            "request": {
                "schema_version": "composite_run_request_v1",
                "execution_context": {
                    "study_id": "study_composite",
                    "study_revision": 1,
                    "source_refs": ["source@1"],
                },
            },
            "source_refs": ["source@1"],
        },
    )
    _insert_queue(registry, composite, task_kind="composite")
    _insert_stage(
        registry,
        composite,
        "stage_composite",
        name="composite_engine",
        status="FAILED",
        metrics={"partitions": 2},
        error={"code": "PARTIAL_FAILURE", "message": "one partition failed"},
    )

    phenomenon = "run_phenomenon_detail"
    _insert_run(
        registry,
        phenomenon,
        task_kind="phenomenon",
        status="COMPLETE",
        execution={
            "schema_version": "phenomenon_execution_v1",
            "task_kind": "phenomenon",
            "request_hash": "sha256:phenomenon-request",
            "partition_count": 1,
            "config": {
                "split_ref": {
                    "split_id": "train",
                    "content_hash": "sha256:split",
                },
                "scope": {"instruments": ["T2603"]},
            },
            "request": {
                "schema_version": "phenomenon_run_request_v1",
                "execution_context": {
                    "source_refs": ["source@1"],
                },
            },
            "source_refs": ["source@1"],
            "fact_count": 10,
        },
    )
    _insert_queue(registry, phenomenon, task_kind="phenomenon")
    _insert_stage(
        registry,
        phenomenon,
        "stage_phenomenon",
        name="phenomenon_discovery",
        metrics={"facts": 10, "phenomena": 2},
    )
    return {
        "feature": feature,
        "event": event,
        "composite": composite,
        "phenomenon": phenomenon,
    }


def test_four_kinds_context_configuration_errors_and_reference_projection(tmp_path):
    with Registry(tmp_path / "research.duckdb") as registry:
        ids = _four_kind_fixture(registry)
        queries = SchedulerQueries(registry)

        feature = queries.detail(ids["feature"])
        assert feature["context"]["study_id"]["value"] == "study_feature"
        assert feature["context"]["study_revision"]["value"] == 3
        assert feature["context"]["feature_set_ref"]["value"] == "feature_set@1"
        assert feature["context"]["source_refs"]["items"] == ["source@1"]
        assert feature["context"]["split_ref"]["value"] == {
            "split_id": "train",
            "content_hash": "sha256:split",
        }
        assert "must-not-leak" not in json.dumps(feature)
        assert "/private/" not in json.dumps(feature)
        assert feature["configuration"]["hashes"]["feature_set"] == "sha256:feature-set"
        assert feature["configuration"]["restrictions"]["research_only"] is None
        assert feature["configuration"]["restrictions"]["availability_unverified"] is None
        assert feature["references"]["stages_count"] == 1
        assert feature["references"]["inputs_count"] == 1
        assert feature["references"]["artifacts_count"] == 1
        assert feature["progress"]["completed"] == 1
        assert feature["progress"]["total"] == 1
        assert feature["progress"]["percent"] == 1.0

        event = queries.detail(ids["event"])
        assert event["context"]["study_id"]["value"] == "study_event"
        assert event["context"]["feature_set_ref"]["value"] == "feature_set@1"
        assert event["configuration"]["summary"]["selected_item_count"] == 2
        assert event["configuration"]["refs"] == [{
            "content_hash": "sha256:event-config",
            "schema_version": None,
            "alias": "config_ref",
        }]
        assert event["configuration"]["restrictions"] == {
            "availability_mode": "research_only",
            "quality_flags": ["availability_unverified", "research_only"],
            "research_only": True,
            "availability_unverified": True,
        }
        assert "/private/" not in json.dumps(event)
        assert event["progress"]["metrics"]["scores"] == 4
        assert event["execution"]["current_stage"]["status"] == "RUNNING"

        composite = queries.detail(ids["composite"])
        assert composite["context"]["study_id"]["value"] == "study_composite"
        assert composite["configuration"]["summary"] == {
            "profile": "fast",
            "partition_count": 4,
        }
        assert composite["errors"]["stage"]["code"] == "PARTIAL_FAILURE"
        assert composite["progress"]["completed"] is None
        assert composite["progress"]["total"] == 4
        assert composite["progress"]["percent"] is None
        assert "PROGRESS_UNKNOWN" in composite["progress"]["warnings"]

        phenomenon = queries.detail(ids["phenomenon"])
        assert phenomenon["context"]["feature_set_ref"] is None
        assert phenomenon["context"]["source_refs"]["items"] == ["source@1"]
        assert phenomenon["configuration"]["summary"]["fact_count"] == 10
        assert phenomenon["progress"]["total"] is None
        assert phenomenon["progress"]["percent"] is None
        assert "PROGRESS_UNKNOWN" in phenomenon["progress"]["warnings"]

        page = queries.stages(ids["feature"], limit=10)
        assert page["matched_count"] == 1
        assert page["items"][0]["metrics"] == {"rows": 10}
        inputs = queries.refs(ids["feature"], section="inputs", limit=10)
        assert inputs["items"][0]["ref_id"] == "input_feature"
        assert inputs["items"][0]["health"]["status"] == "unverified"
        assert "uri" not in json.dumps(inputs)
        artifacts = queries.refs(ids["feature"], section="artifacts", limit=10)
        assert artifacts["items"][0]["role"] == "artifact"
        assert artifacts["items"][0]["ref_id"] == "artifact_feature"


def test_progress_unknown_zero_work_inconsistent_and_times_not_invented(tmp_path):
    with Registry(tmp_path / "progress.duckdb") as registry:
        zero = "run_feature_zero_work"
        _insert_run(registry, zero, task_kind="feature", status="COMPLETE", study_id="s")
        _insert_queue(registry, zero, task_kind="feature")
        queries = SchedulerQueries(registry)
        detail = queries.detail(zero)
        assert detail["progress"]["completed"] == 0
        assert detail["progress"]["total"] == 0
        assert detail["progress"]["percent"] is None
        assert detail["progress"]["zero_work"] is True
        assert "NO_WORK" in detail["progress"]["warnings"]

        updated_only = "run_event_dispatch_updated_only"
        _insert_run(
            registry,
            updated_only,
            task_kind="event",
            status="RUNNING",
            execution={
                "schema_version": "event_execution_v1",
                "task_kind": "event",
                "request": {
                    "event_config": {
                        "split_ref": {"split_id": "train", "content_hash": "h"},
                        "scope": {},
                    },
                    "execution_context": {"source_refs": ["source@1"]},
                },
            },
        )
        _insert_queue(
            registry,
            updated_only,
            task_kind="event",
            status="RUNNING",
        )
        detail = queries.detail(updated_only)
        assert detail["times"]["dispatch_updated_at"]["value"] is not None
        assert detail["progress"]["last_progress_at"] is None
        assert detail["times"]["started_at"]["value"] is None
        assert detail["times"]["finished_at"]["value"] is None

        event = "run_event_inconsistent"
        _insert_run(
            registry,
            event,
            task_kind="event",
            status="RUNNING",
            execution={
                "schema_version": "event_execution_v1",
                "task_kind": "event",
                "request": {
                    "event_config": {
                        "split_ref": {"split_id": "train", "content_hash": "h"},
                        "scope": {},
                    },
                    "execution_context": {"source_refs": ["source@1"]},
                },
            },
        )
        _insert_queue(
            registry,
            event,
            task_kind="event",
            status="RUNNING",
            error={"code": "DISPATCH_FAILURE", "message": "/tmp/private/secret"},
        )
        _insert_stage(
            registry,
            event,
            "stage_event_old",
            status="FAILED",
            attempt=1,
            started_at="2026-04-01T00:00:00+00:00",
            finished_at="2026-04-01T00:01:00+00:00",
            error={"code": "STAGE_FAILURE", "message": "x" * 6000},
        )
        checkpoint = tmp_path / "artifacts/.checkpoints/event_engine/run_event_inconsistent.json"
        checkpoint.parent.mkdir(parents=True)
        checkpoint.write_text(
            _json({
                "progress": {
                    "completed_groups": 5,
                    "total_groups": 3,
                    "updated_at": "2026-05-01T00:02:00+00:00",
                }
            }),
            encoding="utf-8",
        )
        detail = queries.detail(event)
        assert detail["progress"]["completed"] is None
        assert detail["progress"]["total"] is None
        assert detail["progress"]["percent"] is None
        assert detail["progress"]["last_progress_at"].startswith("2026-05-01T00:02:00")
        assert "PROGRESS_INCONSISTENT" in detail["progress"]["warnings"]
        assert detail["times"]["started_at"]["value"] is None
        assert detail["times"]["finished_at"]["value"] is None
        assert detail["errors"]["dispatch"]["message"].find("/tmp") == -1
        assert detail["errors"]["stage"]["truncated"] is True
        assert len(detail["errors"]["stage"]["message"]) <= 4096


def test_checkpoint_normal_corrupt_oversize_and_symlink_escape(tmp_path):
    with Registry(tmp_path / "research.duckdb") as registry:
        run_id = "run_event_checkpoint"
        _insert_run(
            registry,
            run_id,
            task_kind="event",
            status="RUNNING",
            execution={
                "schema_version": "event_execution_v1",
                "task_kind": "event",
                "request": {
                    "event_config": {
                        "split_ref": {"split_id": "train", "content_hash": "h"},
                        "scope": {},
                    },
                    "execution_context": {"source_refs": ["source@1"]},
                },
            },
        )
        _insert_stage(registry, run_id, "stage_event", status="RUNNING")
        checkpoint_root = tmp_path / "artifacts/.checkpoints/event_engine"
        checkpoint_root.mkdir(parents=True)
        checkpoint = checkpoint_root / f"{run_id}.json"
        checkpoint.write_text(
            _json({
                "progress": {
                    "completed_groups": 2,
                    "total_groups": 4,
                    "scores": 12,
                    "updated_at": "2026-05-01T00:04:00+00:00",
                }
            }),
            encoding="utf-8",
        )
        queries = SchedulerQueries(registry)
        detail = queries.detail(run_id)
        assert detail["progress"]["completed"] == 2
        assert detail["progress"]["total"] == 4
        assert detail["progress"]["percent"] == 0.5
        assert detail["progress"]["source"] == "event_checkpoint"
        assert "CHECKPOINT_MISSING" not in detail["progress"]["warnings"]

        registry._call(lambda connection: connection.execute(
            "UPDATE stage_runs SET metrics_json=? WHERE stage_run_id='stage_event'",
            (_json({"scores": 12, "triggers": 1, "episodes": 0}),),
        ))
        detail = queries.detail(run_id)
        assert detail["progress"]["completed"] == 2
        assert detail["progress"]["total"] == 4
        assert detail["progress"]["source"] == "event_checkpoint"

        checkpoint.write_text("{broken", encoding="utf-8")
        detail = queries.detail(run_id)
        assert "CHECKPOINT_INVALID" in detail["progress"]["warnings"]
        assert detail["summary"]["run_status"] == "RUNNING"

        checkpoint.write_bytes(b"x" * (256 * 1024 + 1))
        detail = queries.detail(run_id)
        assert "CHECKPOINT_TOO_LARGE" in detail["progress"]["warnings"]

        checkpoint.unlink()
        outside = tmp_path / "outside.json"
        outside.write_text('{"progress":{"completed_groups":1,"total_groups":1}}')
        checkpoint.symlink_to(outside)
        detail = queries.detail(run_id)
        assert "CHECKPOINT_PATH_UNSAFE" in detail["progress"]["warnings"]
        assert str(outside) not in json.dumps(detail)

        composite = "run_composite_checkpoint"
        _insert_run(
            registry,
            composite,
            task_kind="composite",
            status="RUNNING",
            execution={
                "schema_version": "composite_execution_v1",
                "task_kind": "composite",
                "partition_count": 6,
                "config": {
                    "split_ref": {"split_id": "train", "content_hash": "h"},
                    "scope": {},
                },
                "request": {
                    "execution_context": {"source_refs": ["source@1"]},
                },
            },
        )
        _insert_stage(registry, composite, "stage_composite_running", status="RUNNING")
        composite_checkpoint = (
            tmp_path
            / "artifacts/.checkpoints/composite_engine"
            / composite
            / "checkpoint.json"
        )
        composite_checkpoint.parent.mkdir(parents=True)
        composite_checkpoint.write_text(
            _json({
                "grids_processed": 12,
                "groups_complete": 3,
                "fragment_count": 4,
                "complete": False,
                "last_progress_at": "2026-05-01T00:03:00+00:00",
            }),
            encoding="utf-8",
        )
        detail = queries.detail(composite)
        assert detail["progress"]["completed"] == 3
        assert detail["progress"]["total"] == 6
        assert detail["progress"]["percent"] == 0.5
        assert detail["progress"]["source"] == "composite_checkpoint"


def test_non_finite_metrics_are_omitted_without_breaking_rpc_json(tmp_path):
    with Registry(tmp_path / "non-finite.duckdb") as registry:
        run_id = "run_feature_non_finite"
        _insert_run(registry, run_id, task_kind="feature", status="RUNNING", study_id="s")
        _insert_stage(
            registry,
            run_id,
            "stage_non_finite",
            status="RUNNING",
            metrics={"rows": 3, "bad": float("nan")},
        )
        detail = SchedulerQueries(registry).detail(run_id)
        assert detail["progress"]["metrics"] == {"rows": 3}
        json.dumps(detail, allow_nan=False)


def test_blocked_and_empty_artifact_rows_remain_distinct(tmp_path):
    with Registry(tmp_path / "blocked.duckdb") as registry:
        run_id = "run_feature_blocked_empty"
        _insert_run(registry, run_id, task_kind="feature", status="BLOCKED", study_id="s")
        _insert_stage(
            registry,
            run_id,
            "stage_blocked",
            status="BLOCKED",
            inputs={},
            artifacts={},
            error={"code": "DEPENDENCY_BLOCKED", "message": "waiting for dependency"},
        )
        queries = SchedulerQueries(registry)
        detail = queries.detail(run_id)
        assert detail["summary"]["run_status"] == "BLOCKED"
        assert detail["execution"]["current_stage"]["status"] == "BLOCKED"
        assert detail["errors"]["stage"]["code"] == "DEPENDENCY_BLOCKED"
        assert detail["references"]["inputs_count"] == 0
        assert detail["references"]["artifacts_count"] == 0
        assert queries.refs(run_id, section="artifacts")["items"] == []


def test_invalid_reference_json_is_isolated_to_a_local_warning(tmp_path):
    with Registry(tmp_path / "invalid-refs.duckdb") as registry:
        run_id = "run_feature_invalid_refs"
        _insert_run(registry, run_id, task_kind="feature", status="FAILED", study_id="s")
        _insert_stage(registry, run_id, "stage_invalid_refs", status="FAILED")
        registry._call(lambda connection: connection.execute(
            "UPDATE stage_runs SET inputs_json='{broken',artifacts_json='[]' "
            "WHERE stage_run_id='stage_invalid_refs'"
        ))
        queries = SchedulerQueries(registry)
        detail = queries.detail(run_id)
        assert detail["references"]["inputs_count"] == 0
        assert detail["references"]["artifacts_count"] == 0
        assert "INPUT_REFS_INVALID" in {
            item["code"] for item in detail["warnings"]
        }
        inputs = queries.refs(run_id, section="inputs")
        artifacts = queries.refs(run_id, section="artifacts")
        assert inputs["items"] == []
        assert artifacts["items"] == []
        assert inputs["warnings"] == ["INPUT_REFS_INVALID"]
        assert artifacts["warnings"] == ["ARTIFACT_REFS_INVALID"]


def test_duplicate_reference_identity_keeps_distinct_roles_and_aliases(tmp_path):
    with Registry(tmp_path / "duplicate-refs.duckdb") as registry:
        run_id = "run_feature_duplicate_refs"
        _insert_run(registry, run_id, task_kind="feature", status="COMPLETE", study_id="s")
        shared = _ref("shared-ref")
        _insert_stage(
            registry,
            run_id,
            "stage_duplicate_refs",
            inputs={"first": shared, "second": shared},
            artifacts={"output": shared},
        )
        queries = SchedulerQueries(registry)
        inputs = queries.refs(run_id, section="inputs")
        artifacts = queries.refs(run_id, section="artifacts")
        assert [(item["role"], item["alias"], item["ref_id"]) for item in inputs["items"]] == [
            ("input", "first", "shared-ref"),
            ("input", "second", "shared-ref"),
        ]
        assert [(item["role"], item["alias"], item["ref_id"]) for item in artifacts["items"]] == [
            ("artifact", "output", "shared-ref"),
        ]


def test_artifact_refs_are_unverified_and_browsing_does_not_scan(tmp_path, monkeypatch):
    with Registry(tmp_path / "research.duckdb") as registry:
        run_id = "run_feature_refs"
        _insert_run(registry, run_id, task_kind="feature", status="COMPLETE", study_id="s")
        payload = tmp_path / "artifact.parquet"
        payload.write_bytes(b"fixture artifact remains unchanged")
        present_ref = _ref("present")
        present_ref["uri"] = payload.resolve().as_uri()
        missing_ref = _ref("missing")
        missing_ref["uri"] = "file:///definitely/missing/artifact.parquet"
        _insert_stage(
            registry,
            run_id,
            "stage_refs",
            inputs={"present": present_ref},
            artifacts={"missing": missing_ref},
        )

        def forbidden(*_args, **_kwargs):
            raise AssertionError("scheduler browsing must not verify artifacts")

        monkeypatch.setattr(ArtifactStore, "verify", forbidden)
        monkeypatch.setattr(Registry, "get_run", forbidden)
        monkeypatch.setattr(Registry, "get_run_stages", forbidden)
        before = registry._call(lambda connection: (
            connection.execute(
                "SELECT run_id,status,updated_at FROM runs ORDER BY run_id"
            ).fetchall(),
            connection.execute(
                "SELECT run_id,status,attempt,updated_at FROM research_dispatch_queue "
                "ORDER BY run_id"
            ).fetchall(),
            connection.execute(
                "SELECT stage_run_id,status,attempt,inputs_json,artifacts_json "
                "FROM stage_runs ORDER BY stage_run_id"
            ).fetchall(),
        ))
        payload_before = payload.read_bytes()
        queries = SchedulerQueries(registry)
        detail = queries.detail(run_id)
        inputs = queries.refs(run_id, section="inputs")
        artifacts = queries.refs(run_id, section="artifacts")
        after = registry._call(lambda connection: (
            connection.execute(
                "SELECT run_id,status,updated_at FROM runs ORDER BY run_id"
            ).fetchall(),
            connection.execute(
                "SELECT run_id,status,attempt,updated_at FROM research_dispatch_queue "
                "ORDER BY run_id"
            ).fetchall(),
            connection.execute(
                "SELECT stage_run_id,status,attempt,inputs_json,artifacts_json "
                "FROM stage_runs ORDER BY stage_run_id"
            ).fetchall(),
        ))
        assert detail["references"]["artifacts_health"] == "unverified"
        assert inputs["items"][0]["health"] == {
            "status": "unverified",
            "checked_at": None,
        }
        assert artifacts["items"][0]["ref_id"] == "missing"
        assert artifacts["items"][0]["health"]["status"] == "unverified"
        assert after == before
        assert payload.read_bytes() == payload_before


def test_orphan_unknown_cursor_mixing_and_redacted_errors(tmp_path):
    with Registry(tmp_path / "research.duckdb") as registry:
        _insert_queue(
            registry,
            "run_orphan_detail",
            task_kind="feature",
            status="DONE",
            error={"code": "ORPHAN", "message": "owner path /tmp/private/socket"},
        )
        queries = SchedulerQueries(registry)
        detail = queries.detail("run_orphan_detail")
        assert detail["summary"]["run_status"] is None
        assert "RUN_MISSING" in detail["summary"]["integrity_warnings"]
        assert detail["errors"]["dispatch"]["code"] == "ORPHAN"
        assert "/tmp/private" not in detail["errors"]["dispatch"]["message"]
        orphan_stages = queries.stages("run_orphan_detail")
        orphan_refs = queries.refs("run_orphan_detail", section="artifacts")
        assert orphan_stages["items"] == []
        assert orphan_stages["warnings"] == ["RUN_MISSING"]
        assert orphan_refs["matched_count"] == 0
        assert orphan_refs["warnings"] == ["RUN_MISSING"]

        with pytest.raises(SchedulerTaskNotFoundError) as missing:
            queries.detail("run_does_not_exist")
        assert missing.value.code == "SCHEDULER_TASK_NOT_FOUND"
        _insert_run(
            registry,
            "run_falsification_detail",
            task_kind="falsification",
            status="COMPLETE",
        )
        with pytest.raises(SchedulerTaskNotFoundError):
            queries.detail("run_falsification_detail")
        with pytest.raises(SchedulerTaskNotFoundError):
            queries.stages("run_falsification_detail")
        with pytest.raises(SchedulerTaskNotFoundError):
            queries.refs("run_falsification_detail", section="inputs")
        with pytest.raises(ResearchValidationError):
            queries.detail("../escape")

        run_id = "run_feature_cursor"
        _insert_run(registry, run_id, task_kind="feature", status="COMPLETE", study_id="s")
        for index in range(3):
            _insert_stage(registry, run_id, f"stage_cursor_{index}")
        first = queries.stages(run_id, limit=1)
        cursor = first["next_cursor"]
        assert cursor
        with pytest.raises(InvalidCursorError):
            queries.stages(run_id, limit=2, cursor=cursor)
        with pytest.raises(InvalidCursorError):
            queries.stages("run_orphan_detail", limit=1, cursor=cursor)
        with pytest.raises(InvalidCursorError):
            queries.refs(run_id, section="inputs", limit=1, cursor=cursor)


def test_large_run_is_bounded_and_does_not_materialize_stage_graph(tmp_path, monkeypatch):
    with Registry(tmp_path / "large.duckdb") as registry:
        run_id = "run_feature_large"
        _insert_run(
            registry,
            run_id,
            task_kind="feature",
            status="RUNNING",
            study_id="large_study",
            config={
                "schema_version": "feature_config_v1",
                "feature_set_ref": "large_set@1",
                "secret": "x" * 100_000,
            },
            request={
                "schema_version": "research_request_v1",
                "study_id": "large_study",
                "study_revision": 1,
            },
            plan={
                "feature_set_ref": "large_set@1",
                "source_refs": ["source@1"],
                "split_ref": {"split_id": "train", "content_hash": "sha256:split"},
                "scope": {"instruments": ["T2603"]},
                "selected_item_ids": ["a"],
            },
        )

        def insert_stages(connection):
            rows = []
            for index in range(30_000):
                inputs = (
                    {"input": _ref(f"input-{index}")}
                    if index < 150
                    else {}
                )
                artifacts = (
                    {"artifact": _ref(f"artifact-{index}")}
                    if index < 150
                    else {}
                )
                metrics = (
                    {"payload": "m" * 20_000}
                    if index == 0
                    else {"rows": index}
                )
                error = (
                    {"code": "LONG_ERROR", "message": "e" * 10_000}
                    if index == 0
                    else None
                )
                rows.append((
                    f"stage_large_{index:05d}",
                    run_id,
                    f"step_{index % 12}",
                    "1",
                    "{}",
                    "RUNNING" if index == 0 else "SUCCEEDED",
                    1,
                    _json(inputs),
                    _json(artifacts),
                    _json(metrics),
                    None if error is None else _json(error),
                    f"work-{index}",
                    "requested",
                ))
            connection.executemany(
                """
                INSERT INTO stage_runs(
                  stage_run_id,run_id,stage_name,stage_version,partition_json,status,
                  attempt,inputs_json,artifacts_json,metrics_json,error_json,
                  work_key,research_role
                ) VALUES(?,?,?,?,?,?,?,?,?,?,?,?,?)
                """,
                rows,
            )

        registry._call(insert_stages)

        def forbidden(*_args, **_kwargs):
            raise AssertionError("large Scheduler views must not rebuild the execution graph")

        monkeypatch.setattr(Registry, "get_run", forbidden)
        monkeypatch.setattr(Registry, "get_run_stages", forbidden)
        queries = SchedulerQueries(registry)
        detail = queries.detail(run_id)
        encoded = json.dumps(detail, separators=(",", ":"))
        assert detail["references"]["stages_count"] == 30_000
        assert detail["references"]["inputs_count"] == 150
        assert detail["references"]["artifacts_count"] == 150
        assert "x" * 1000 not in encoded
        assert len(encoded.encode("utf-8")) < 512 * 1024

        stage_page = queries.stages(run_id, limit=100)
        assert stage_page["matched_count"] == 30_000
        assert len(stage_page["items"]) == 100
        assert stage_page["truncated"] is True
        second = queries.stages(run_id, limit=100, cursor=stage_page["next_cursor"])
        assert not ({item["stage_run_id"] for item in stage_page["items"]}
                    & {item["stage_run_id"] for item in second["items"]})

        ref_page = queries.refs(run_id, section="inputs", limit=100)
        assert ref_page["matched_count"] == 150
        assert len(ref_page["items"]) == 100
        with pytest.raises(InvalidCursorError):
            queries.refs(
                run_id,
                section="artifacts",
                limit=100,
                cursor=ref_page["next_cursor"],
            )
        with pytest.raises(InvalidCursorError):
            queries.stages(
                run_id,
                limit=100,
                cursor=ref_page["next_cursor"],
            )
        next_refs = queries.refs(
            run_id,
            section="inputs",
            limit=100,
            cursor=ref_page["next_cursor"],
        )
        assert len(next_refs["items"]) == 50
        assert next_refs["truncated"] is False

        first_stage = queries.stages(run_id, limit=1)
        assert first_stage["items"][0]["stage_run_id"] == "stage_large_00000"
        assert first_stage["items"][0]["warnings"] == ["STAGE_METRICS_TRUNCATED"]
        assert first_stage["items"][0]["error"]["code"] == "LONG_ERROR"
        assert len(first_stage["items"][0]["error"]["message"].encode("utf-8")) <= 4096
