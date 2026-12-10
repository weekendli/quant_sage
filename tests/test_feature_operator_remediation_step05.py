"""Correct-behavior regressions for the Step 05 A2/unit remediation."""

from __future__ import annotations

import json
from datetime import UTC, datetime, timedelta
from typing import Any

import pyarrow as pa
import pyarrow.parquet as pq
import pytest

from quantsage_discovery.core import Registry
from quantsage_discovery.core.artifacts import artifact_path
from quantsage_discovery.core.errors import ArtifactValidationError
from quantsage_discovery.research import l2_primitives
from quantsage_discovery.research.business_windows import register_business_catalog
from quantsage_discovery.research.errors import ResearchValidationError
from quantsage_discovery.research.feature_schemas import normalize_duration
from quantsage_discovery.research.l2_primitives import register_l2_primitive_catalog
from quantsage_discovery.research.providers import make_feature_values_table
from quantsage_discovery.research.service import ResearchService
from quantsage_discovery.research.statistical_windows import (
    CATALOG_VERSION,
    FORMULA_REF,
    IMPLEMENTATION_VERSION,
    INPUT_VIEW_POLICY,
    STATISTICAL_AUDIT_SCHEMA_V2,
    STATISTICAL_AUDIT_SCHEMA_VERSION,
    STATISTICAL_AUDIT_SCHEMA_VERSION_V2,
    compute_statistical_window,
    ensure_dispatch_supported,
    metric_documents,
    register_statistical_catalog,
    statistical_template_document,
    validate_statistical_audit_parquet_v2,
    validate_statistical_input,
)
from tests.research_execution_fixtures import RUN_START, make_execution_environment
from tests.research_planning_fixtures import (
    make_plan_request,
    make_planning_study_document,
    split_ref_from_fixture,
)
from tests.test_feature_operator_remediation_step04 import (
    _business_execution_document,
    _register_role_templates,
)

START = datetime(2026, 1, 5, 1, 30, tzinfo=UTC)
SESSION = "s"
SAMPLE_VALUES = {
    0: 0.0,
    1: 1.0,
    2: 2.0,
    3: 3.0,
    7: 7.0,
    8: 8.0,
    9: 9.0,
    10: 10.0,
}


def _table(
    values: dict[int, float | None] | list[float | None],
) -> Any:
    rows = values.items() if isinstance(values, dict) else enumerate(values)
    return make_feature_values_table([
        {
            "event_time": START + timedelta(seconds=second),
            "available_time": None,
            "instrument_id": "T2603",
            "trade_date": "2026-01-05",
            "session_id": SESSION,
            "value": value,
        }
        for second, value in rows
    ])


def _feature(
    metric: str,
    *,
    window: str = "5s",
    stride: str = "5s",
    max_age: str = "5s",
    min_samples: int = 1,
) -> dict[str, Any]:
    prefix = "" if metric.startswith(("c22.", "tsf.")) else "stat."
    return {
        "metric_ref": f"{prefix}{metric}@{CATALOG_VERSION}",
        "time_policy": {"profile_window": normalize_duration(window, "W")},
        "sampling": {
            "interval": normalize_duration("1s", "interval"),
            "evaluation_stride": normalize_duration(stride, "stride"),
            "max_feature_age": normalize_duration(max_age, "age"),
        },
        "validity": {"min_samples": min_samples},
        "unit": "dimensionless",
    }


def _partition(start: float = 10, end: float = 11) -> dict[str, Any]:
    return {
        "instrument_id": "T2603",
        "trade_date": "2026-01-05",
        "session_id": SESSION,
        "start": (START + timedelta(seconds=start)).isoformat(),
        "end": (START + timedelta(seconds=end)).isoformat(),
    }


def _read_scope() -> dict[str, Any]:
    return {"session_start": START.isoformat()}


def _context(
    *,
    second: float = 4.5,
    end_second: float | None = None,
    event_id: str = "asof-bridge-gap",
    affected_fields: list[str] | None = None,
    dependency_fields: list[str] | None = None,
    boundary: str = "point",
) -> dict[str, Any]:
    at = START + timedelta(seconds=second)
    end = START + timedelta(seconds=end_second) if end_second is not None else at
    return {
        "session_start": START.isoformat(),
        "authorized_start": START.isoformat(),
        "dependency_fields": {
            "input": set(dependency_fields or ["bid_price_1", "ask_price_1"]),
        },
        "gap_events": [{
            "event_id": event_id,
            "event_kind": "QUARANTINED_RECORD",
            "certainty": "OBSERVED",
            "exchange": "CFFEX",
            "instrument_id": "T2603",
            "trade_date": START.date(),
            "session_id": SESSION,
            "start_time": at,
            "end_time": end,
            "boundary": boundary,
            "reason_codes": ["INVALID_L1_BOOK"],
            "affected_fields": affected_fields or ["bid_price_1", "ask_price_1"],
            "evidence_record_id": f"record-{event_id}",
        }],
        "gap_manifest_ref": {
            "uri": "file:///frozen/gap_manifest.json",
            "content_hash": "sha256:" + "c" * 64,
        },
        "warning_flags": {},
    }


def test_step05_remediation_versions_and_units_are_new() -> None:
    assert CATALOG_VERSION == "3.0.0"
    assert IMPLEMENTATION_VERSION == "statistical_windows_v5"
    assert FORMULA_REF == "quantsage_statistical_descriptions@3"
    assert INPUT_VIEW_POLICY == "step05_input_whitelist@3"
    assert STATISTICAL_AUDIT_SCHEMA_VERSION == "statistical_window_audit_v3"


def test_sampling_bridge_gap_invalidates_mean_and_no_gap_control_is_7_4() -> None:
    output = compute_statistical_window(
        _feature("mean"),
        {"table": _table(SAMPLE_VALUES)},
        _partition(),
        _read_scope(),
        gap_context=_context(),
    )
    assert output.values["value"].to_pylist() == [None]
    assert output.audit["invalid_reason"].to_pylist() == ["KNOWN_SOURCE_GAP"]
    assert output.audit["source_gap_event_ids"].to_pylist() == [["asof-bridge-gap"]]
    assert output.audit["source_gap_evidence_record_ids"].to_pylist() == [
        ["record-asof-bridge-gap"],
    ]

    control = compute_statistical_window(
        _feature("mean"),
        {"table": _table(SAMPLE_VALUES)},
        _partition(),
        _read_scope(),
    )
    assert control.values["value"].to_pylist() == [pytest.approx(7.4)]
    assert control.audit["invalid_reason"].to_pylist() == [None]
    assert control.audit["n_total"].to_pylist() == [5]
    assert control.audit["n_valid"].to_pylist() == [5]
    assert control.audit["count_basis"].to_pylist() == ["window_sample_slots"]

    unrelated = compute_statistical_window(
        _feature("mean"),
        {"table": _table(SAMPLE_VALUES)},
        _partition(),
        _read_scope(),
        gap_context=_context(affected_fields=["TRADEVOLUME"]),
    )
    assert unrelated.values["value"].to_pylist() == [pytest.approx(7.4)]


@pytest.mark.parametrize(
    ("context", "expected_reason"),
    [
        (_context(second=3), "KNOWN_SOURCE_GAP"),
        (
            _context(
                second=4,
                end_second=5,
                boundary="closed_open",
                event_id="interval-bridge",
            ),
            "KNOWN_SOURCE_GAP",
        ),
        (_context(second=2, event_id="before-match"), None),
        (_context(second=6, event_id="at-cell-end"), "KNOWN_SOURCE_GAP"),
    ],
)
def test_sampling_bridge_gap_boundaries_are_conservative(
    context: dict[str, Any],
    expected_reason: str | None,
) -> None:
    output = compute_statistical_window(
        _feature("mean"),
        {"table": _table(SAMPLE_VALUES)},
        _partition(),
        _read_scope(),
        gap_context=context,
    )
    assert output.audit["invalid_reason"].to_pylist() == [expected_reason]


def test_sampling_recovers_after_bridge_gap_leaves_the_window() -> None:
    values = {**SAMPLE_VALUES, **{second: float(second) for second in range(11, 16)}}
    feature = _feature("mean")
    invalid = compute_statistical_window(
        feature,
        {"table": _table(values)},
        _partition(10, 16),
        _read_scope(),
        gap_context=_context(),
    )
    assert invalid.values["value"].to_pylist() == [None, pytest.approx(13.0)]
    assert invalid.audit["invalid_reason"].to_pylist() == [KNOWN := "KNOWN_SOURCE_GAP", None]
    assert KNOWN == "KNOWN_SOURCE_GAP"


def test_sample_age_equal_to_limit_is_usable_and_over_limit_is_stale() -> None:
    exact = compute_statistical_window(
        _feature("mean", window="1s", stride="1s", max_age="1s"),
        {"table": _table({0: 5.0})},
        _partition(1, 2),
        _read_scope(),
    )
    assert exact.values["value"].to_pylist() == [pytest.approx(5.0)]
    assert exact.audit["invalid_reason"].to_pylist() == [None]

    over = compute_statistical_window(
        _feature("mean", window="1s", stride="1s", max_age="500ms"),
        {"table": _table({0: 5.0})},
        _partition(1, 2),
        _read_scope(),
    )
    assert over.values["value"].to_pylist() == [None]
    assert over.audit["invalid_reason"].to_pylist() == ["STALE_DATA"]


def test_parent_audit_gap_and_sampling_gap_are_union_and_conflicts_fail() -> None:
    table = _table(SAMPLE_VALUES)
    parent = pa.table({
        "event_time": pa.array(
            table["event_time"].to_pylist(),
            pa.timestamp("us", tz="UTC"),
        ),
        "invalid_reason": pa.array(
            [
                "KNOWN_SOURCE_GAP"
                if time == START + timedelta(seconds=3)
                else None
                for time in table["event_time"].to_pylist()
            ],
            pa.string(),
        ),
        "source_gap_event_ids": pa.array(
            [
                ["parent-gap"] if time == START + timedelta(seconds=3) else []
                for time in table["event_time"].to_pylist()
            ],
            pa.list_(pa.string()),
        ),
        "source_gap_evidence_record_ids": pa.array(
            [
                ["parent-record"] if time == START + timedelta(seconds=3) else []
                for time in table["event_time"].to_pylist()
            ],
            pa.list_(pa.string()),
        ),
    })
    output = compute_statistical_window(
        _feature("mean"),
        {"table": table},
        _partition(),
        _read_scope(),
        input_audit=parent,
        gap_context=_context(event_id="sampling-gap"),
    )
    assert output.values["value"].to_pylist() == [None]
    assert output.audit["invalid_reason"].to_pylist() == ["KNOWN_SOURCE_GAP"]
    assert output.audit["source_gap_event_ids"].to_pylist() == [[
        "parent-gap", "sampling-gap",
    ]]
    assert output.audit["source_gap_evidence_record_ids"].to_pylist() == [[
        "parent-record", "record-sampling-gap",
    ]]


@pytest.mark.parametrize(
    ("metric", "expected"),
    [("mean", 7.4), ("std", pytest.approx(2.701851217221259)), ("q95", 9.8)],
)
def test_mean_std_and_quantile_share_the_prevalidated_sample_grid(
    metric: str,
    expected: float,
) -> None:
    control = compute_statistical_window(
        _feature(metric),
        {"table": _table(SAMPLE_VALUES)},
        _partition(),
        _read_scope(),
    )
    assert control.values["value"].to_pylist() == [expected]

    invalid = compute_statistical_window(
        _feature(metric),
        {"table": _table(SAMPLE_VALUES)},
        _partition(),
        _read_scope(),
        gap_context=_context(),
    )
    assert invalid.values["value"].to_pylist() == [None]
    assert invalid.audit["invalid_reason"].to_pylist() == ["KNOWN_SOURCE_GAP"]


@pytest.mark.parametrize("metric", ["c22.CO_f1ecac", "tsf.crossing_points"])
def test_shape_backends_are_not_called_when_sampling_bridge_is_invalid(
    monkeypatch,
    metric: str,
) -> None:
    import quantsage_discovery.research.statistical_windows as module

    calls = []

    def unexpected(*args, **kwargs):
        calls.append((args, kwargs))
        raise AssertionError("backend must not run for an invalid sample grid")

    if metric.startswith("c22."):
        monkeypatch.setattr(module, "run_catch22_metric_detailed", unexpected)
    else:
        monkeypatch.setattr(module, "run_tsfeature_metrics_detailed", unexpected)
    output = compute_statistical_window(
        _feature(
            metric,
            window="300s",
            stride="300s",
            max_age="300s",
            min_samples=256,
        ),
        {"table": _table({0: 1.0, 300: 2.0})},
        _partition(300, 301),
        _read_scope(),
        gap_context=_context(second=0.5),
    )
    assert calls == []
    assert output.values["value"].to_pylist() == [None]
    assert output.audit["invalid_reason"].to_pylist() == ["KNOWN_SOURCE_GAP"]


def test_whitelist_accepts_new_f10_f12_units_and_rejects_old_units() -> None:
    mean_ref = [f"stat.mean@{CATALOG_VERSION}"]
    validate_statistical_input({
        "feature_id": "feature_f10",
        "version": 1,
        "kind": "business",
        "family": "F10",
        "unit": "dimensionless",
        "template_ref": f"business_volume_to_depth@{CATALOG_VERSION}",
    }, mean_ref)
    validate_statistical_input({
        "feature_id": "feature_f12",
        "version": 1,
        "kind": "business",
        "family": "F12",
        "unit": "ticks",
        "template_ref": f"business_flow_impact_eff@{CATALOG_VERSION}",
    }, mean_ref)

    with pytest.raises(ResearchValidationError, match="family or unit"):
        validate_statistical_input({
            "feature_id": "feature_f10_old",
            "version": 1,
            "kind": "business",
            "family": "F10",
            "unit": "source_size_unit",
            "template_ref": f"business_volume_to_depth@{CATALOG_VERSION}",
        }, mean_ref)
    with pytest.raises(ResearchValidationError, match="family or unit"):
        validate_statistical_input({
            "feature_id": "feature_f12_old",
            "version": 1,
            "kind": "business",
            "family": "F12",
            "unit": "dimensionless",
            "template_ref": f"business_flow_impact_eff@{CATALOG_VERSION}",
        }, mean_ref)


def test_frozen_mean_resolves_source_unit_and_audit_reports_concrete_units(tmp_path) -> None:
    registry = Registry(tmp_path / "research.duckdb")
    service = ResearchService(registry)
    try:
        register_l2_primitive_catalog(service)
        register_statistical_catalog(service)
        document = _freeze_document(feature_set_id="unit_propagation", metric="mean")
        draft = service.save_feature_set(document)
        frozen = service.freeze_feature_set(
            "unit_propagation@1",
            expected_revision=draft["draft_revision"],
        )
        output = next(
            output
            for item in frozen["resolved_items"]
            if item["item_id"] == "profile"
            for output in item["outputs"]
        )
        feature = service.get_feature(output["feature_ref"])
        assert feature["unit"] == "quoted_price_unit"

        result = compute_statistical_window(
            {**feature, "metric_ref": f"stat.mean@{CATALOG_VERSION}"},
            {"table": _table(list(range(21)))},
            _partition(10, 21),
            _read_scope(),
            input_feature=service.get_feature(feature["input_feature_refs"][0]),
        )
        assert set(result.audit["input_unit"].to_pylist()) == {"quoted_price_unit"}
        assert set(result.audit["output_unit"].to_pylist()) == {"quoted_price_unit"}
    finally:
        registry.close()


def _freeze_document(*, feature_set_id: str, metric: str) -> dict[str, Any]:
    return {
        "schema_version": "feature_set_v1",
        "feature_set_id": feature_set_id,
        "version": 1,
        "name": feature_set_id,
        "description": "Step 05 remediation unit fixture.",
        "items": [
            {
                "item_id": "input",
                "alias": "input",
                "recipe": {
                    "template_ref": f"l2_mid@{l2_primitives.CATALOG_VERSION}",
                    "step": 3,
                    "parameters": {},
                },
            },
            {
                "item_id": "profile",
                "alias": "profile",
                "recipe": {
                    "template_ref": f"statistical_trailing@{CATALOG_VERSION}",
                    "step": 5,
                    "parameters": {},
                    "input": {"item_id": "input"},
                    "profile_window": "10s",
                    "sampling": {
                        "axis": "clock_time",
                        "interval": "1s",
                        "evaluation_stride": "5s",
                        "max_feature_age": "2s",
                    },
                    "validity": {"min_samples": 1},
                    "metrics": [f"stat.{metric}@{CATALOG_VERSION}"],
                },
            },
        ],
        "created_by": {"kind": "agent", "id": "step05-remediation"},
        "change_reason": "Exercise concrete source-unit propagation.",
    }


def test_v3_f12_to_v5_statistical_artifact_integration_and_cache(tmp_path) -> None:
    registry, service, source, _, _ = make_execution_environment(tmp_path)
    try:
        _register_role_templates(service, include_volume=False)
        register_business_catalog(service)
        register_statistical_catalog(service)
        document = _business_execution_document(
            feature_set_id="f12_to_statistical",
            template_ref=f"business_flow_impact_eff@{CATALOG_VERSION}",
            include_volume=False,
        )
        document["items"].append({
            "item_id": "f12_mean",
            "alias": "f12_mean",
            "recipe": {
                "template_ref": f"statistical_trailing@{CATALOG_VERSION}",
                "step": 5,
                "parameters": {},
                "input": {"item_id": "f12"},
                "profile_window": "1s",
                "sampling": {
                    "axis": "clock_time",
                    "interval": "1s",
                    "evaluation_stride": "1s",
                    "max_feature_age": "5s",
                },
                "validity": {"min_samples": 1},
                "metrics": [f"stat.mean@{CATALOG_VERSION}"],
            },
        })
        draft = service.save_feature_set(document)
        service.freeze_feature_set(
            "f12_to_statistical@1",
            expected_revision=draft["draft_revision"],
        )
        study = service.create_study(make_planning_study_document(
            study_id="f12_to_statistical_study",
            feature_set_ref="f12_to_statistical@1",
        ))
        request = make_plan_request(
            split_ref_from_fixture(source),
            study_id=study["study_id"],
            feature_set_ref="f12_to_statistical@1",
            selected_item_ids=["f12_mean"],
            include_selection=True,
        )
        plan = service.plan_run(request)
        submitted = service.submit_run(
            request,
            request_key="f12-to-statistical-first",
            expected_plan_hash=plan["plan_hash"],
        )
        first = service.execute_run(submitted["run_id"])
        first_work = next(
            work for work in first["item_executions"]
            if work["item_ids"] == ["f12_mean"]
        )
        assert first_work["state"] == "SUCCEEDED"
        result = registry.get_feature_result(first_work["result_refs"][0])
        result_feature = service.get_feature(result["feature_ref"])
        assert result_feature["unit"] == "ticks"
        audit = pq.read_table(artifact_path(
            next(
                artifact["artifact_ref"]["uri"]
                for artifact in result["artifacts"]
                if artifact["artifact_ref"]["artifact_type"]
                == "statistical_window_audit"
            )
        ))
        storage = json.loads(audit.schema.metadata[b"quantsage.audit.storage"])
        valid_rows = [
            row for row in audit.to_pylist()
            if row["event_time"] == datetime.fromisoformat(RUN_START) + timedelta(seconds=20)
        ]
        assert valid_rows == []
        assert storage["policy"] == "exceptions_v1"
        assert storage["input_unit"] == "ticks"
        assert storage["output_unit"] == "ticks"

        values = pq.read_table(artifact_path(
            next(
                artifact["artifact_ref"]["uri"]
                for artifact in result["artifacts"]
                if artifact["artifact_ref"]["artifact_type"] == "feature_values"
            )
        ))
        by_time = dict(zip(
            values["event_time"].to_pylist(),
            values["value"].to_pylist(),
            strict=True,
        ))
        assert by_time[datetime.fromisoformat(RUN_START) + timedelta(seconds=20)] \
            == pytest.approx(400.0 / 9.0)

        queried = service.read_results(
            first_work["result_refs"],
            columns=["event_time", "value"],
            scope=request["scope"],
            limit=100,
        )
        assert queried["rows"]
        assert any(
            row["value"] == pytest.approx(400.0 / 9.0)
            for row in queried["rows"]
        )
        coverage = service.study_coverage(
            study["study_id"],
            revision=study["revision"],
            source_refs=request["source_refs"],
            scope=request["scope"],
            feature_set_ref="f12_to_statistical@1",
            item_ids=["f12_mean"],
            verify=True,
        )
        target = coverage["targets"][0]
        assert target["execution_status"] in {"SUCCEEDED", "COMPLETE"}
        assert target["valid_points"] >= 1
        assert target["active_result_refs"] == first_work["result_refs"]

        second_plan = service.plan_run(request)
        second_submission = service.submit_run(
            request,
            request_key="f12-to-statistical-second",
            expected_plan_hash=second_plan["plan_hash"],
        )
        second = service.execute_run(second_submission["run_id"])
        second_work = next(
            work for work in second["item_executions"]
            if work["item_ids"] == ["f12_mean"]
        )
        assert second_work["state"] == "CACHED"
        assert second_work["result_refs"] == first_work["result_refs"]
    finally:
        registry.close()


def test_old_statistical_implementation_gate_and_v2_audit_read(tmp_path) -> None:
    with pytest.raises(
        ArtifactValidationError,
        match="Historical completed results remain queryable",
    ):
        ensure_dispatch_supported({
            "implementation": {
                "implementation_version": "statistical_windows_v4",
            },
        })
    path = tmp_path / "statistical-audit-v2.parquet"
    pq.write_table(STATISTICAL_AUDIT_SCHEMA_V2.empty_table(), path)
    validate_statistical_audit_parquet_v2(path)
    assert STATISTICAL_AUDIT_SCHEMA_VERSION_V2 == "statistical_window_audit_v2"


def test_old_v4_statistical_recomputation_is_blocked_in_a_serialized_run(tmp_path) -> None:
    registry, service, source, _, _ = make_execution_environment(tmp_path)
    try:
        _register_role_templates(service, include_volume=False)
        register_business_catalog(service)
        register_statistical_catalog(service)
        service.register_provider({
            "schema_version": "provider_v1",
            "provider_id": "quantsage_statistical_windows",
            "version": "2.0.0",
            "provider_key": "builtin.statistical_windows",
            "implementation_version": "statistical_windows_v4",
            "supported_steps": [5],
        })
        old_template = statistical_template_document()
        old_template.update({
            "version": "2.0.0",
            "provider_ref": "quantsage_statistical_windows@2.0.0",
            "formula_ref": "quantsage_statistical_descriptions@2",
        })
        service.register_template(old_template)
        old_metric = next(
            document for document in metric_documents()
            if document["metric_id"] == "stat.mean"
        )
        old_metric.update({
            "version": "2.0.0",
            "provider_ref": "quantsage_statistical_windows@2.0.0",
            "formula_ref": "quantsage_statistical_descriptions@2",
        })
        service.register_metric(old_metric)

        document = _business_execution_document(
            feature_set_id="statistical_v4_recompute",
            template_ref=f"business_flow_impact_eff@{CATALOG_VERSION}",
            include_volume=False,
        )
        document["items"].append({
            "item_id": "old_stat",
            "alias": "old_stat",
            "recipe": {
                "template_ref": "statistical_trailing@2.0.0",
                "step": 5,
                "parameters": {},
                "input": {"item_id": "f12"},
                "profile_window": "1s",
                "sampling": {
                    "axis": "clock_time",
                    "interval": "1s",
                    "evaluation_stride": "1s",
                    "max_feature_age": "5s",
                },
                "validity": {"min_samples": 1},
                "metrics": ["stat.mean@2.0.0"],
            },
        })
        draft = service.save_feature_set(document)
        service.freeze_feature_set(
            "statistical_v4_recompute@1",
            expected_revision=draft["draft_revision"],
        )
        study = service.create_study(make_planning_study_document(
            study_id="statistical_v4_recompute_study",
            feature_set_ref="statistical_v4_recompute@1",
        ))
        request = make_plan_request(
            split_ref_from_fixture(source),
            study_id=study["study_id"],
            feature_set_ref="statistical_v4_recompute@1",
            selected_item_ids=["old_stat"],
            include_selection=True,
        )
        plan = service.plan_run(request)
        submitted = service.submit_run(
            request,
            request_key="statistical-v4-recompute",
            expected_plan_hash=plan["plan_hash"],
        )
        run = service.execute_run(submitted["run_id"])
        old_work = next(
            work for work in run["item_executions"]
            if work["item_ids"] == ["old_stat"]
        )
        assert old_work["state"] == "BLOCKED"
        stage = registry.get_stage_run_by_id(old_work["stage_run_id"])
        assert stage["error"]["code"] == "UNSUPPORTED_IMPLEMENTATION_VERSION"
        assert "statistical_windows_v4" in stage["error"]["message"]
    finally:
        registry.close()
