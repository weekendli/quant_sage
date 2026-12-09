"""Step 10 Discovery Cube tests over serialized artifacts."""

from __future__ import annotations

import hashlib
import json
from copy import deepcopy
from datetime import UTC, datetime, timedelta
from pathlib import Path

import pyarrow as pa
import pyarrow.parquet as pq
import pytest

from quantsage_discovery.core.artifacts import artifact_path
from quantsage_discovery.research.detectors.common import DetectorConfigError
from quantsage_discovery.research.discovery_cube import (
    CubeConfigError,
    CubeDependencyError,
    CubeResourceError,
    HorizonSpec,
    SeriesPoint,
    _price_label,
    execute_cube,
    generate_cube_candidates,
    load_hypothesis_source,
    resolve_cube_config,
    write_cube_bundle,
)
from quantsage_discovery.research.discovery_cube_schemas import (
    CUBE_CELL_SCHEMA,
    CUBE_EVIDENCE_SCHEMA,
    CUBE_RESULT_SCHEMA,
    CUBE_TRIAL_SCHEMA,
    empty_cube_cells,
    empty_cube_evidence,
    empty_cube_results,
    empty_cube_trials,
)

START = datetime(2025, 1, 2, 1, 30, tzinfo=UTC)
SPLIT_ID = "cube_fixture_split"

SERIES_SCHEMA = pa.schema([
    pa.field("event_time", pa.timestamp("us", tz="UTC"), nullable=False),
    pa.field("available_time", pa.timestamp("us", tz="UTC")),
    pa.field("instrument_id", pa.string(), nullable=False),
    pa.field("trade_date", pa.string(), nullable=False),
    pa.field("session_id", pa.string(), nullable=False),
    pa.field("value", pa.float64()),
])

PRICE_SCHEMA = pa.schema([
    pa.field("event_time", pa.timestamp("us", tz="UTC"), nullable=False),
    pa.field("available_time", pa.timestamp("us", tz="UTC")),
    pa.field("instrument_id", pa.string(), nullable=False),
    pa.field("trade_date", pa.string(), nullable=False),
    pa.field("session_id", pa.string(), nullable=False),
    pa.field("price", pa.float64()),
])


def _hash(path: Path) -> str:
    return "sha256:" + hashlib.sha256(path.read_bytes()).hexdigest()


def _manifest(
    *,
    path: Path,
    artifact_type: str,
    schema_version: str,
    run_id: str,
    stage_run_id: str,
    row_count: int,
    time_min: datetime,
    time_max: datetime,
) -> dict:
    content_hash = _hash(path)
    artifact_id = "art_" + content_hash.removeprefix("sha256:")
    manifest_path = path.with_name(path.name + ".manifest.json")
    manifest = {
        "artifact_id": artifact_id,
        "artifact_type": artifact_type,
        "schema_version": schema_version,
        "uri": path.resolve().as_uri(),
        "content_hash": content_hash,
        "manifest_uri": manifest_path.resolve().as_uri(),
        "run_id": run_id,
        "stage_run_id": stage_run_id,
        "stage_name": "fixture_upstream",
        "stage_version": schema_version,
        "cache_key": content_hash,
        "config_hash": content_hash,
        "code_revision": "fixture",
        "input_artifact_ids": [],
        "data_snapshot_id": "snapshot_fixture",
        "split_id": SPLIT_ID,
        "partition_keys": {"instruments": "T2503"},
        "time_min": time_min.isoformat(),
        "time_max": time_max.isoformat(),
        "row_count": row_count,
        "quality_flags": [
            "availability_unverified",
            "event_time_assumed_replay",
        ],
        "created_at": START.isoformat(),
    }
    manifest_path.write_text(
        json.dumps(manifest, sort_keys=True, separators=(",", ":")) + "\n",
        encoding="utf-8",
    )
    return {
        "artifact_id": artifact_id,
        "artifact_type": artifact_type,
        "schema_version": schema_version,
        "uri": path.resolve().as_uri(),
        "content_hash": content_hash,
        "manifest_uri": manifest_path.resolve().as_uri(),
        "run_id": run_id,
        "stage_run_id": stage_run_id,
        "stage_name": "fixture_upstream",
        "stage_version": schema_version,
        "cache_key": content_hash,
        "row_count": row_count,
        "time_min": time_min.isoformat(),
        "time_max": time_max.isoformat(),
    }


def _write_json(
    path: Path,
    value: dict,
    *,
    artifact_type: str,
    schema_version: str,
) -> dict:
    path.write_text(
        json.dumps(value, sort_keys=True, separators=(",", ":")) + "\n",
        encoding="utf-8",
    )
    return _manifest(
        path=path,
        artifact_type=artifact_type,
        schema_version=schema_version,
        run_id="run_fixture",
        stage_run_id="stage_fixture",
        row_count=len(value.get("cards", [])),
        time_min=START,
        time_max=START + timedelta(days=7),
    )


def _write_split(workspace: Path) -> dict:
    path = workspace / "split.json"
    value = {
        "schema_version": "split_manifest_v1",
        "split_id": SPLIT_ID,
        "read_ranges": [{
            "instruments": ["T2503"],
            "start": START.isoformat(),
            "end": (START + timedelta(days=7)).isoformat(),
        }],
    }
    path.write_text(
        json.dumps(value, sort_keys=True, separators=(",", ":")) + "\n",
        encoding="utf-8",
    )
    return {
        "uri": path.resolve().as_uri(),
        "content_hash": _hash(path),
        "split_id": SPLIT_ID,
    }


def _card(
    hypothesis_id: str,
    *,
    feature_refs: list[str] | None = None,
    horizons: list[str] | None = None,
) -> dict:
    return {
        "schema_version": "hypothesis_card_v1",
        "hypothesis_id": hypothesis_id,
        "hypothesis_version": "1",
        "generator": "G5",
        "question": "Does the condition change the feature/outcome relation?",
        "source_phenomenon_ids": ["P-fixture"],
        "observables": {
            "observable_ids": ["alpha", "active"],
            "feature_refs": feature_refs or ["feature:alpha@1"],
            "event_refs": [],
            "condition_refs": ["condition:active@1"],
        },
        "outcome": {
            "outcome_id": "mid_return",
            "target_ref": "price:mid@1",
            "horizons": horizons or ["60s"],
            "direction": "two_sided",
        },
        "effect": {
            "measure": "difference_in_conditional_mean",
            "sample_unit": "independent_trading_day",
            "minimum_sample_size": 3,
        },
        "competing_explanations": [
            {"explanation_id": "selection", "statement": "selection"},
            {"explanation_id": "latent_state", "statement": "latent state"},
        ],
        "controls": [
            {
                "control_id": "condition_false_same_session",
                "ref": "control:condition_false_same_session@1",
            }
        ],
        "falsifiers": [
            {
                "falsifier_id": "matched_control_effect_disappears",
                "statement": "effect disappears against matched controls",
            }
        ],
        "status": "proposed",
        "mechanism_speculative": True,
        "provenance": {
            "split_id": SPLIT_ID,
            "generated_by": "rule_based",
        },
        "search": {
            "discovery_dataset_id": "cube-fixture",
            "search_family_id": "cube-family",
            "seed": 42,
            "registered_before_test": True,
        },
        "proposed_at": START.isoformat(),
        "quality_flags": [
            "availability_unverified",
            "event_time_assumed_replay",
        ],
    }


def _hypothesis_registry(
    workspace: Path,
    cards: list[dict] | None = None,
) -> dict:
    return _write_json(
        workspace / "hypotheses.json",
        {
            "schema_version": "hypothesis_registry_v1",
            "split_id": SPLIT_ID,
            "discovery_dataset_id": "cube-fixture",
            "search_family_id": "cube-family",
            "cards": cards or [_card("H-fixture")],
            "proposal_log": [],
        },
        artifact_type="hypothesis_registry",
        schema_version="hypothesis_registry_v1",
    )


def _series_rows(
    *,
    days: tuple[str, ...] = ("2025-01-02", "2025-01-03", "2025-01-06"),
    condition: bool = False,
) -> list[dict]:
    rows = []
    for day in days:
        at = datetime.fromisoformat(f"{day}T01:30:00+00:00")
        for second in range(0, 100, 10):
            rows.append({
                "event_time": at + timedelta(seconds=second),
                "available_time": at + timedelta(seconds=second),
                "instrument_id": "T2503",
                "trade_date": day,
                "session_id": "session",
                "value": 1.0 if condition and second <= 40 else 0.0,
            })
    return rows


def _feature_rows() -> list[dict]:
    rows = []
    for day in ("2025-01-02", "2025-01-03", "2025-01-06"):
        at = datetime.fromisoformat(f"{day}T01:30:00+00:00")
        for second in range(0, 100, 10):
            rows.append({
                "event_time": at + timedelta(seconds=second),
                "available_time": at + timedelta(seconds=second),
                "instrument_id": "T2503",
                "trade_date": day,
                "session_id": "session",
                "value": 2.0,
            })
    return rows


def _price_rows() -> list[dict]:
    rows = []
    for day in ("2025-01-02", "2025-01-03", "2025-01-06"):
        at = datetime.fromisoformat(f"{day}T01:30:00+00:00")
        for second in range(0, 181, 10):
            price = 100.0 + min(second, 60) * 0.01
            rows.append({
                "event_time": at + timedelta(seconds=second),
                "available_time": at + timedelta(seconds=second),
                "instrument_id": "T2503",
                "trade_date": day,
                "session_id": "session",
                "price": price,
            })
    return rows


def _write_parquet(
    path: Path,
    rows: list[dict],
    schema: pa.Schema,
    *,
    artifact_type: str,
    schema_version: str,
) -> dict:
    table = (
        pa.Table.from_pylist(rows, schema=schema)
        if rows else pa.Table.from_arrays(
            [pa.array([], type=field.type) for field in schema],
            schema=schema,
        )
    )
    pq.write_table(table, path, compression="zstd")
    times = [row["event_time"] for row in rows if isinstance(row["event_time"], datetime)]
    return _manifest(
        path=path,
        artifact_type=artifact_type,
        schema_version=schema_version,
        run_id="run_series_fixture",
        stage_run_id="stage_series_fixture",
        row_count=len(rows),
        time_min=min(times) if times else START,
        time_max=max(times) if times else START,
    )


def _fixture(
    workspace: Path,
    *,
    price_rows: list[dict] | None = None,
    feature_rows: list[dict] | None = None,
    cards: list[dict] | None = None,
) -> dict:
    workspace.mkdir(parents=True, exist_ok=True)
    hypothesis_ref = _hypothesis_registry(workspace, cards)
    feature_ref = _write_parquet(
        workspace / "features.parquet",
        feature_rows if feature_rows is not None else _feature_rows(),
        SERIES_SCHEMA,
        artifact_type="feature_values",
        schema_version="fixture_feature_values_v1",
    )
    condition_ref = _write_parquet(
        workspace / "conditions.parquet",
        _series_rows(condition=True),
        SERIES_SCHEMA,
        artifact_type="condition_state_table",
        schema_version="fixture_condition_state_v1",
    )
    price_ref = _write_parquet(
        workspace / "prices.parquet",
        price_rows if price_rows is not None else _price_rows(),
        PRICE_SCHEMA,
        artifact_type="price_observation_table",
        schema_version="fixture_price_table_v1",
    )
    split_ref = _write_split(workspace)
    return {
        "hypothesis_ref": hypothesis_ref,
        "feature_ref": feature_ref,
        "condition_ref": condition_ref,
        "price_ref": price_ref,
        "split_ref": split_ref,
    }


def _config(
    fixture: dict,
    *,
    mode: str = "discovery_evaluate",
    max_cells: int = 16,
    max_per_hypothesis: int = 8,
    max_series_rows: int = 100_000,
    price_ref: dict | None = None,
) -> dict:
    config = {
        "schema_version": "discovery_cube_v1",
        "enabled": True,
        "hypothesis_registry_ref": fixture["hypothesis_ref"],
        "split_ref": fixture["split_ref"],
        "discovery_dataset_id": "cube-fixture",
        "search_family_id": "cube-family",
        "evaluation_mode": mode,
        "discovery_scope": {
            "instruments": ["T2503"],
            "start": START.isoformat(),
            "end": (START + timedelta(days=7)).isoformat(),
        },
        "features": [{
            "feature_id": "alpha",
            "ref": "feature:alpha@1",
            "series_ref": fixture["feature_ref"],
        }],
        "conditions": [{
            "condition_id": "active",
            "ref": "condition:active@1",
            "series_ref": fixture["condition_ref"],
        }],
        "horizons": [
            {"basis": "clock_time", "size": "1m"},
            {"basis": "clock_time", "size": "5m"},
        ],
        "price_series_ref": price_ref or fixture["price_ref"],
        "outcome_transform": "price_return",
        "horizon_alignment": "backward_asof",
        "outcome_max_age": "15s",
        "resource_budget": {
            "max_cells": max_cells,
            "max_cells_per_hypothesis": max_per_hypothesis,
            "max_series_rows": max_series_rows,
            "max_bootstrap_iterations": 200,
        },
        "minimum_samples": 3,
        "minimum_days": 3,
        "seed": 42,
        "metric": "difference_in_conditional_mean",
        "control_definition": "condition_false_same_session_nearest",
        "availability_mode": "research_only",
        "missing_dependencies": "error",
    }
    if mode == "plan_only":
        config["features"][0].pop("series_ref")
        config["conditions"][0].pop("series_ref")
        config.pop("price_series_ref")
    return {"discovery_cube": config}


def _table(result: dict, alias: str) -> pa.Table:
    return pq.read_table(artifact_path(result["artifacts"][alias]["uri"]))


def test_plan_only_budget_is_deterministic_and_logs_rejected_trials(
    tmp_path,
) -> None:
    cards = [_card("H-a", horizons=["1m", "5m"]), _card("H-b", horizons=["1m", "5m"])]
    fixture = _fixture(tmp_path, cards=cards)
    document = _config(fixture, mode="plan_only", max_cells=3, max_per_hypothesis=2)
    fixture["condition_ref"]  # ensure the artifact fixture was materialized
    resolved = resolve_cube_config(document)
    _, source_cards, _ = load_hypothesis_source(resolved)
    first = generate_cube_candidates(resolved, source_cards)
    second = generate_cube_candidates(resolved, source_cards)
    assert len(first.cells) == 3
    assert len(first.trials) == 4
    assert sum(row["status"] == "BUDGET_REJECTED" for row in first.trials) == 1
    assert [row["cube_cell_id"] for row in first.cells] == [
        row["cube_cell_id"] for row in second.cells
    ]
    assert [row["trial_id"] for row in first.trials] == [
        row["trial_id"] for row in second.trials
    ]


def test_decision_time_horizon_and_scope_are_exact() -> None:
    at = START
    rows = [
        SeriesPoint(at, at, "T2503", "2025-01-02", "session", 100.0, "r0"),
        SeriesPoint(
            at + timedelta(seconds=60),
            at + timedelta(seconds=60),
            "T2503",
            "2025-01-02",
            "session",
            110.0,
            "r1",
        ),
    ]
    label = _price_label(
        rows=rows,
        decision_time=at,
        horizon=HorizonSpec("clock_time", "1m", timedelta(minutes=1), 60_000_000_000),
        scope={
            "instruments": ["T2503"],
            "start": at.isoformat(),
            "end": (at + timedelta(minutes=5)).isoformat(),
        },
        alignment="backward_asof",
        max_age=timedelta(seconds=5),
        transform="price_return",
    )
    assert label.status == "VALID"
    assert label.outcome_value == pytest.approx(0.1)
    assert label.decision_time == at
    assert label.target_time == at + timedelta(minutes=1)
    censored = _price_label(
        rows=rows,
        decision_time=at + timedelta(minutes=4),
        horizon=HorizonSpec("clock_time", "5m", timedelta(minutes=5), 300_000_000_000),
        scope={
            "instruments": ["T2503"],
            "start": at.isoformat(),
            "end": (at + timedelta(minutes=5)).isoformat(),
        },
        alignment="backward_asof",
        max_age=timedelta(seconds=5),
        transform="price_return",
    )
    assert censored.status == "CENSORED"
    assert censored.reason == "HORIZON_CROSSES_DISCOVERY_SCOPE"


def test_delayed_availability_and_at_or_after_label_policy_are_explicit() -> None:
    at = START
    delayed = [
        SeriesPoint(
            at,
            at + timedelta(seconds=6),
            "T2503",
            "2025-01-02",
            "session",
            100.0,
            "r0",
        ),
        SeriesPoint(
            at + timedelta(seconds=60),
            at + timedelta(seconds=60),
            "T2503",
            "2025-01-02",
            "session",
            110.0,
            "r1",
        ),
    ]
    unavailable = _price_label(
        rows=delayed,
        decision_time=at + timedelta(seconds=1),
        horizon=HorizonSpec("clock_time", "1m", timedelta(minutes=1), 60_000_000_000),
        scope={
            "instruments": ["T2503"],
            "start": at.isoformat(),
            "end": (at + timedelta(minutes=5)).isoformat(),
        },
        alignment="backward_asof",
        max_age=timedelta(seconds=5),
        transform="price_return",
    )
    assert unavailable.status == "CENSORED"
    assert unavailable.reason == "START_PRICE_UNAVAILABLE"

    rows = [
        SeriesPoint(at, at, "T2503", "2025-01-02", "session", 100.0, "s"),
        SeriesPoint(
            at + timedelta(seconds=70),
            at + timedelta(seconds=70),
            "T2503",
            "2025-01-02",
            "session",
            110.0,
            "e",
        ),
    ]
    waited = _price_label(
        rows=rows,
        decision_time=at,
        horizon=HorizonSpec("clock_time", "1m", timedelta(minutes=1), 60_000_000_000),
        scope={
            "instruments": ["T2503"],
            "start": at.isoformat(),
            "end": (at + timedelta(minutes=5)).isoformat(),
        },
        alignment="at_or_after",
        max_age=timedelta(seconds=5),
        transform="price_return",
    )
    assert waited.status == "VALID"
    assert waited.horizon_age_ms == 10_000
    assert "after_target_execution_delay" in waited.quality_flags


def test_serialized_artifacts_evaluate_condition_and_matched_control(tmp_path) -> None:
    fixture = _fixture(tmp_path)
    execution = execute_cube(_config(fixture))
    assert len(execution.cells) == 1
    assert len(execution.trials) == 1
    result = execution.results[0]
    assert result["status"] == "PROMISING_FOR_VALIDATION"
    assert result["direction"] == "positive"
    assert result["n_events"] == 3
    assert result["n_days"] == 3
    assert result["effect_matched"] > 0
    assert result["ci_low"] > 0
    assert execution.evidence
    assert all(
        row["evidence_role"] == "matched_conditional_outcome"
        for row in execution.evidence
        if row["evidence_role"] != "source_hypothesis"
    )


def test_insufficient_coverage_is_explicit_not_fake_significance(tmp_path) -> None:
    fixture = _fixture(
        tmp_path,
        feature_rows=[],
        price_rows=_price_rows(),
    )
    execution = execute_cube(_config(fixture))
    result = execution.results[0]
    assert result["status"] == "INSUFFICIENT_COVERAGE"
    assert result["status_reason"] == "NO_FEATURE_OBSERVATIONS_IN_DISCOVERY_SCOPE"
    assert result["effect_matched"] is None
    assert result["ci_low"] is None


def test_holdout_rewrite_does_not_change_candidate_grid(tmp_path) -> None:
    cards = [_card("H-a", horizons=["1m", "5m"])]
    first = _fixture(tmp_path / "first", cards=cards)
    changed_prices = deepcopy(_price_rows())
    for row in changed_prices:
        row["price"] *= 2
    second = _fixture(tmp_path / "second", cards=cards, price_rows=changed_prices)
    first_candidates = generate_cube_candidates(
        resolve_cube_config(_config(first, mode="plan_only")),
        load_hypothesis_source(
            resolve_cube_config(_config(first, mode="plan_only"))
        )[1],
    )
    second_candidates = generate_cube_candidates(
        resolve_cube_config(_config(second, mode="plan_only")),
        load_hypothesis_source(
            resolve_cube_config(_config(second, mode="plan_only"))
        )[1],
    )
    assert [row["cube_cell_id"] for row in first_candidates.cells] == [
        row["cube_cell_id"] for row in second_candidates.cells
    ]


def test_variant_cells_have_unique_ids_and_all_trials_remain(tmp_path) -> None:
    cards = [_card("H-a", horizons=["1m", "5m"])]
    fixture = _fixture(tmp_path, cards=cards)
    execution = execute_cube(_config(fixture, mode="plan_only", max_cells=16))
    assert len(execution.cells) == 2
    assert len({row["cube_cell_id"] for row in execution.cells}) == 2
    assert len(execution.trials) == 2
    assert [row["status"] for row in execution.trials] == ["ACCEPTED", "ACCEPTED"]


def test_series_row_budget_fails_before_publication(tmp_path) -> None:
    fixture = _fixture(tmp_path)
    with pytest.raises(CubeResourceError, match="max_series_rows"):
        execute_cube(_config(fixture, max_series_rows=2))


def test_input_tamper_is_rejected(tmp_path) -> None:
    fixture = _fixture(tmp_path)
    path = artifact_path(fixture["hypothesis_ref"]["uri"])
    path.write_text("{}\n", encoding="utf-8")
    with pytest.raises(CubeDependencyError, match="content hash changed"):
        execute_cube(_config(fixture))


def test_bundle_schema_cache_and_pre_manifest_recovery(tmp_path) -> None:
    fixture = _fixture(tmp_path / "fixture")
    document = _config(fixture)

    def stop(label, _details):
        if label == "after_core_outputs":
            raise RuntimeError("simulated cube crash")

    with pytest.raises(RuntimeError, match="simulated cube crash"):
        write_cube_bundle(
            document,
            root=tmp_path / "artifacts",
            fault_hook=stop,
        )
    first = write_cube_bundle(document, root=tmp_path / "artifacts")
    second = write_cube_bundle(document, root=tmp_path / "artifacts")
    assert first["status"] == "COMPLETE"
    assert second["cached"] is True
    assert _table(first, "cells").schema.equals(CUBE_CELL_SCHEMA, check_metadata=False)
    assert _table(first, "trials").schema.equals(CUBE_TRIAL_SCHEMA, check_metadata=False)
    assert _table(first, "results").schema.equals(
        CUBE_RESULT_SCHEMA, check_metadata=False,
    )
    assert _table(first, "evidence").schema.equals(
        CUBE_EVIDENCE_SCHEMA, check_metadata=False,
    )
    manifest = json.loads(
        artifact_path(first["artifacts"]["manifest"]["uri"]).read_text(
            encoding="utf-8"
        )
    )
    assert manifest["holdout_used_for_candidate_generation"] is False
    assert manifest["search_family_size"] == 1


def test_empty_schema_helpers_are_complete() -> None:
    assert empty_cube_cells().schema.equals(CUBE_CELL_SCHEMA)
    assert empty_cube_trials().schema.equals(CUBE_TRIAL_SCHEMA)
    assert empty_cube_results().schema.equals(CUBE_RESULT_SCHEMA)
    assert empty_cube_evidence().schema.equals(CUBE_EVIDENCE_SCHEMA)


def test_strict_config_rejects_unknown_and_event_time_horizon(tmp_path) -> None:
    fixture = _fixture(tmp_path)
    document = _config(fixture, mode="plan_only")
    document["discovery_cube"]["unknown"] = True
    with pytest.raises(DetectorConfigError, match="unknown fields"):
        resolve_cube_config(document)
    document = _config(fixture, mode="plan_only")
    document["discovery_cube"]["horizons"][0]["basis"] = "event_time"
    with pytest.raises(CubeConfigError, match="clock_time"):
        resolve_cube_config(document)
