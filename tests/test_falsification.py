"""Serialized acceptance tests for Step11 falsification and validation."""

from __future__ import annotations

import hashlib
import json
from datetime import UTC, datetime, timedelta
from pathlib import Path

import pyarrow as pa
import pyarrow.parquet as pq
import pytest

from quantsage_discovery.core.artifacts import artifact_path
from quantsage_discovery.research.discovery_cube_schemas import (
    CUBE_CELL_SCHEMA,
    CUBE_EVIDENCE_SCHEMA,
    CUBE_MANIFEST_SCHEMA_VERSION,
    CUBE_RESULT_SCHEMA,
    CUBE_TRIAL_SCHEMA,
)
from quantsage_discovery.research.falsification import (
    FalsificationConfigError,
    FalsificationDependencyError,
    FalsificationHoldoutError,
    execute_falsification,
    resolve_falsification_config,
    write_falsification_bundle,
)
from quantsage_discovery.research.falsification_schemas import (
    FALSIFICATION_EVIDENCE_SCHEMA,
    FALSIFICATION_REPORT_SCHEMA,
    FALSIFICATION_TEST_SCHEMA,
    empty_falsification_evidence,
    empty_falsification_reports,
    empty_falsification_tests,
)

SPLIT_ID = "falsification_fixture_split"
START = datetime(2025, 1, 1, tzinfo=UTC)
DISCOVERY_DAYS = (
    "2025-01-02", "2025-01-03", "2025-01-06",
    "2025-01-07", "2025-01-08", "2025-01-09",
)
DEVELOPMENT_DAYS = (
    "2025-01-10", "2025-01-13", "2025-01-14",
    "2025-01-15", "2025-01-16", "2025-01-17",
)
HOLDOUT_DAYS = (
    "2025-01-20", "2025-01-21", "2025-01-22",
    "2025-01-23", "2025-01-24", "2025-01-27",
)


def _hash(path: Path) -> str:
    return "sha256:" + hashlib.sha256(path.read_bytes()).hexdigest()


def _manifest(
    path: Path,
    *,
    artifact_type: str,
    schema_version: str,
    split_id: str = SPLIT_ID,
    row_count: int,
) -> dict:
    digest = _hash(path)
    return {
        "artifact_id": "art_" + digest.removeprefix("sha256:"),
        "artifact_type": artifact_type,
        "schema_version": schema_version,
        "uri": path.resolve().as_uri(),
        "content_hash": digest,
        "manifest_uri": path.with_name("manifest.json").resolve().as_uri(),
        "run_id": "run_falsification_fixture",
        "stage_run_id": "stage_falsification_fixture",
        "stage_name": "falsification_fixture",
        "stage_version": "fixture_v1",
        "cache_key": digest,
        "config_hash": digest,
        "code_revision": "fixture",
        "input_artifact_ids": [],
        "data_snapshot_id": "snapshot_fixture",
        "split_id": split_id,
        "partition_keys": {},
        "time_min": START.isoformat(),
        "time_max": (START + timedelta(days=30)).isoformat(),
        "row_count": row_count,
        "quality_flags": ["research_only", "availability_unverified"],
        "created_at": START.isoformat(),
    }


def _write_json_artifact(
    root: Path,
    name: str,
    document: dict,
    *,
    artifact_type: str,
    schema_version: str,
    split_id: str = SPLIT_ID,
) -> dict:
    directory = root / name
    directory.mkdir(parents=True)
    payload = directory / "payload"
    payload.write_text(
        json.dumps(document, sort_keys=True, separators=(",", ":")) + "\n",
        encoding="utf-8",
    )
    manifest = _manifest(
        payload,
        artifact_type=artifact_type,
        schema_version=schema_version,
        split_id=split_id,
        row_count=1,
    )
    (directory / "manifest.json").write_text(
        json.dumps(manifest, sort_keys=True, separators=(",", ":")) + "\n",
        encoding="utf-8",
    )
    return manifest


def _write_parquet_artifact(
    root: Path,
    name: str,
    rows: list[dict],
    *,
    schema: pa.Schema,
    artifact_type: str,
    schema_version: str,
    split_id: str = SPLIT_ID,
) -> dict:
    directory = root / name
    directory.mkdir(parents=True)
    payload = directory / "payload"
    if rows:
        table = pa.Table.from_pylist(rows, schema=schema)
    else:
        table = pa.Table.from_arrays(
            [pa.array([], type=field.type) for field in schema],
            schema=schema,
        )
    pq.write_table(table, payload, compression="zstd")
    manifest = _manifest(
        payload,
        artifact_type=artifact_type,
        schema_version=schema_version,
        split_id=split_id,
        row_count=len(rows),
    )
    (directory / "manifest.json").write_text(
        json.dumps(manifest, sort_keys=True, separators=(",", ":")) + "\n",
        encoding="utf-8",
    )
    return manifest


def _manifest_ref(manifest: dict) -> dict:
    return {
        "artifact_id": manifest["artifact_id"],
        "artifact_type": manifest["artifact_type"],
        "schema_version": manifest["schema_version"],
        "uri": manifest["uri"],
        "content_hash": manifest["content_hash"],
        "manifest_uri": manifest["manifest_uri"],
        "row_count": manifest["row_count"],
        "time_min": manifest["time_min"],
        "time_max": manifest["time_max"],
    }


def _write_split(root: Path) -> dict:
    path = root / "split.json"
    document = {
        "schema_version": "split_manifest_v1",
        "split_id": SPLIT_ID,
        "read_ranges": [{
            "instruments": ["T2503"],
            "start": "2025-01-01T00:00:00+00:00",
            "end": "2025-01-31T00:00:00+00:00",
        }],
    }
    path.write_text(
        json.dumps(document, sort_keys=True, separators=(",", ":")) + "\n",
        encoding="utf-8",
    )
    return {
        "uri": path.resolve().as_uri(),
        "content_hash": _hash(path),
        "split_id": SPLIT_ID,
    }


def _cell(cell_id: str, hypothesis_id: str) -> dict:
    return {
        "cube_cell_id": cell_id,
        "hypothesis_id": hypothesis_id,
        "feature_id": "alpha",
        "feature_ref": "feature:alpha@1",
        "condition_id": "active",
        "condition_ref": "condition:active@1",
        "condition_expr": "active",
        "horizon_basis": "clock_time",
        "horizon": "1m",
        "horizon_ns": 60_000_000_000,
        "outcome_id": "mid_return",
        "outcome_direction": "two_sided",
        "sample_unit": "independent_trading_day",
        "control_definition": "condition_false_same_session_nearest",
        "metric": "difference_in_conditional_mean",
        "fit_split": "discovery",
        "status": "REGISTERED",
        "search_family_id": "family-fixture",
        "registered_before_test": True,
        "details_json": "{}",
    }


def _trial(cell_id: str, hypothesis_id: str, index: int) -> dict:
    return {
        "trial_id": f"trial-{index}",
        "ordinal": index,
        "hypothesis_id": hypothesis_id,
        "cube_cell_id": cell_id,
        "feature_id": "alpha",
        "condition_id": "active",
        "horizon_ns": 60_000_000_000,
        "horizon": "1m",
        "outcome_id": "mid_return",
        "status": "COMPLETE",
        "reason_code": None,
        "reason": None,
        "search_family_id": "family-fixture",
        "registered_before_test": True,
        "details_json": "{}",
    }


def _result(cell_id: str, hypothesis_id: str, index: int) -> dict:
    return {
        "result_id": f"result-{index}",
        "cube_cell_id": cell_id,
        "hypothesis_id": hypothesis_id,
        "feature_id": "alpha",
        "condition_id": "active",
        "horizon_basis": "clock_time",
        "horizon": "1m",
        "horizon_ns": 60_000_000_000,
        "outcome_id": "mid_return",
        "status": "PLANNED",
        "status_reason": "EVALUATION_NOT_REQUESTED",
        "direction": None,
        "effect_matched": None,
        "effect_unconditioned": None,
        "ci_low": None,
        "ci_high": None,
        "n_events": 0,
        "n_controls": 0,
        "n_days": 0,
        "coverage": None,
        "censored": 0,
        "search_family_size": 1,
        "bootstrap_iterations": 0,
        "outcome_transform": "price_return",
        "quality_flags": ["research_only"],
    }


def _evidence_row(
    *,
    hypothesis_id: str,
    cell_id: str,
    day: str,
    role: str,
    value: float | None,
    data_split: str,
    target_delay: int = 60,
) -> dict:
    decision = datetime.fromisoformat(f"{day}T01:30:00+00:00")
    return {
        "evidence_id": f"source-{hypothesis_id}-{data_split}-{role}-{day}",
        "cube_cell_id": cell_id,
        "hypothesis_id": hypothesis_id,
        "evidence_role": role,
        "source_id": "fixture",
        "source_ref": f"fixture:{hypothesis_id}:{data_split}:{role}:{day}",
        "instrument_id": "T2503",
        "trade_date": day,
        "session_id": "session",
        "decision_time": decision,
        "event_time": decision,
        "available_time": decision,
        "target_time": decision + timedelta(seconds=target_delay),
        "horizon_age_ms": 0,
        "outcome_value": value,
        "matched_control_ref": (
            f"control-{day}" if role == "event_outcome" else None
        ),
        "status": "AVAILABLE" if value is not None else "UNAVAILABLE",
        "details_json": json.dumps({"data_split": data_split}, sort_keys=True),
    }


def _evidence_rows(
    hypotheses: list[tuple[str, str]],
    *,
    discovery_effect: float = 1.0,
    development_effect: float = 1.0,
    holdout_effect: float = 1.0,
    placebo_effect: float = 0.0,
    null_hypotheses: set[str] | None = None,
) -> dict[str, list[dict]]:
    null_hypotheses = null_hypotheses or set()
    output = {
        "discovery": [],
        "development": [],
        "holdout": [],
        "placebo": [],
    }
    for hypothesis_id, cell_id in hypotheses:
        for days, key, effect in (
            (DISCOVERY_DAYS, "discovery", discovery_effect),
            (DEVELOPMENT_DAYS, "development", development_effect),
            (HOLDOUT_DAYS, "holdout", holdout_effect),
        ):
            for index, day in enumerate(days):
                event = effect
                control = 0.0
                if hypothesis_id in null_hypotheses:
                    event = 0.03 if index % 2 == 0 else -0.03
                output[key].append(_evidence_row(
                    hypothesis_id=hypothesis_id,
                    cell_id=cell_id,
                    day=day,
                    role="event_outcome",
                    value=event,
                    data_split=key,
                ))
                output[key].append(_evidence_row(
                    hypothesis_id=hypothesis_id,
                    cell_id=cell_id,
                    day=day,
                    role="matched_control",
                    value=control,
                    data_split=key,
                ))
        for day in HOLDOUT_DAYS:
            output["placebo"].append(_evidence_row(
                hypothesis_id=hypothesis_id,
                cell_id=cell_id,
                day=day,
                role="event_outcome",
                value=placebo_effect,
                data_split="placebo",
            ))
            output["placebo"].append(_evidence_row(
                hypothesis_id=hypothesis_id,
                cell_id=cell_id,
                day=day,
                role="placebo",
                value=0.0,
                data_split="placebo",
            ))
    return output


def _fixture(
    tmp_path: Path,
    *,
    hypothesis_count: int = 1,
    evaluation_mode: str = "full",
    holdout_effect: float = 1.0,
    prior_holdout_used: bool = False,
    crossing_target: bool = False,
    placebo_effect: float = 0.0,
) -> tuple[dict, dict[str, dict]]:
    root = tmp_path / "artifacts"
    root.mkdir()
    split_ref = _write_split(tmp_path)
    hypotheses = [
        (f"H-fixture-{index}", f"cell-{index}")
        for index in range(hypothesis_count)
    ]
    cube_manifest = _write_json_artifact(
        root,
        "cube_manifest",
        {
            "schema_version": CUBE_MANIFEST_SCHEMA_VERSION,
            "run_id": "run_cube_fixture",
            "split_id": SPLIT_ID,
            "counts": {"trial_rows": hypothesis_count},
        },
        artifact_type="cube_manifest",
        schema_version=CUBE_MANIFEST_SCHEMA_VERSION,
    )
    cells = _write_parquet_artifact(
        root,
        "cells",
        [_cell(cell, hypothesis) for hypothesis, cell in hypotheses],
        schema=CUBE_CELL_SCHEMA,
        artifact_type="cube_cell_table",
        schema_version="cube_cell_table_v1",
    )
    trials = _write_parquet_artifact(
        root,
        "trials",
        [
            _trial(cell, hypothesis, index)
            for index, (hypothesis, cell) in enumerate(hypotheses)
        ],
        schema=CUBE_TRIAL_SCHEMA,
        artifact_type="cube_trial_table",
        schema_version="cube_trial_table_v1",
    )
    results = _write_parquet_artifact(
        root,
        "results",
        [
            _result(cell, hypothesis, index)
            for index, (hypothesis, cell) in enumerate(hypotheses)
        ],
        schema=CUBE_RESULT_SCHEMA,
        artifact_type="cube_result_table",
        schema_version="cube_result_table_v1",
    )
    evidence = _evidence_rows(
        hypotheses,
        holdout_effect=holdout_effect,
        placebo_effect=placebo_effect,
        null_hypotheses=(
            {hypothesis for hypothesis, _ in hypotheses}
            if hypothesis_count > 1 and holdout_effect == 0.0
            else set()
        ),
    )
    if crossing_target and evidence["holdout"]:
        evidence["holdout"][0]["target_time"] = datetime(
            2025, 1, 29, 0, 0, tzinfo=UTC
        )
    refs = {
        "cube_manifest": _manifest_ref(cube_manifest),
        "trials": _manifest_ref(trials),
        "cells": _manifest_ref(cells),
        "results": _manifest_ref(results),
    }
    for key in ("discovery", "development", "holdout", "placebo"):
        refs[key] = _manifest_ref(_write_parquet_artifact(
            root,
            f"evidence_{key}",
            evidence[key],
            schema=CUBE_EVIDENCE_SCHEMA,
            artifact_type="cube_evidence_table",
            schema_version="cube_evidence_table_v1",
        ))
    prior_ref = None
    if prior_holdout_used:
        prior = _write_json_artifact(
            root,
            "prior_ledger",
            {
                "schema_version": "falsification_holdout_ledger_v1",
                "used_hypotheses": [{
                    "hypothesis_id": hypotheses[0][0],
                    "split_id": SPLIT_ID,
                    "first_used_at": "2025-01-02T00:00:00+00:00",
                    "access_id": "previous-access",
                }],
            },
            artifact_type="falsification_holdout_ledger",
            schema_version="falsification_holdout_ledger_v1",
        )
        prior_ref = _manifest_ref(prior)
    config = {
        "falsification_validation": {
            "schema_version": "falsification_validation_v1",
            "enabled": True,
            "evaluation_mode": evaluation_mode,
            "cube_manifest_ref": refs["cube_manifest"],
            "cube_trials_ref": refs["trials"],
            "cube_cells_ref": refs["cells"],
            "cube_results_ref": refs["results"],
            "discovery_evidence_ref": refs["discovery"],
            **(
                {"development_evidence_ref": refs["development"]}
                if evaluation_mode == "full"
                else {}
            ),
            **(
                {"holdout_evidence_ref": refs["holdout"]}
                if evaluation_mode == "full"
                else {}
            ),
            **(
                {"placebo_evidence_ref": refs["placebo"]}
                if evaluation_mode == "full"
                else {}
            ),
            **(
                {"prior_holdout_ledger_ref": prior_ref}
                if prior_ref is not None
                else {}
            ),
            "split_ref": split_ref,
            "split_policy": {
                "discovery": {
                    "start": "2025-01-01T00:00:00+00:00",
                    "end": "2025-01-10T00:00:00+00:00",
                },
                "development": {
                    "start": "2025-01-10T00:00:00+00:00",
                    "end": "2025-01-18T00:00:00+00:00",
                },
                "final_holdout": {
                    "start": "2025-01-20T00:00:00+00:00",
                    "end": "2025-01-28T00:00:00+00:00",
                },
                "purge": "0s",
                "embargo": "0s",
            },
            "search_family_id": "family-fixture",
            "experiments": [
                {
                    "hypothesis_id": hypothesis,
                    "hypothesis_version": "1",
                    "cube_cell_ids": [cell],
                    "expected_effect": "positive",
                    "alpha": 0.05,
                    "minimum_blocks": 3,
                }
                for hypothesis, cell in hypotheses
            ],
            "multiple_testing": {
                "method": "benjamini_hochberg",
                "family_alpha": 0.05,
            },
            "resource_budget": {
                "max_hypotheses": 64,
                "max_rows": 100_000,
                "max_bootstrap_iterations": 200,
            },
            "seed": 42,
            "availability_mode": "research_only",
            "missing_dependencies": "error",
        }
    }
    return config, refs


def test_strict_config_and_schema_empty_outputs(tmp_path: Path) -> None:
    config, _ = _fixture(tmp_path)
    resolved = resolve_falsification_config(config)
    assert resolved.config["split_policy"]["discovery"]["start"].startswith("2025-01-01")
    invalid = json.loads(json.dumps(config))
    invalid["falsification_validation"]["unknown"] = True
    with pytest.raises(FalsificationConfigError, match="unknown fields"):
        resolve_falsification_config(invalid)
    assert empty_falsification_reports().schema.equals(
        FALSIFICATION_REPORT_SCHEMA, check_metadata=False
    )
    assert empty_falsification_tests().schema.equals(
        FALSIFICATION_TEST_SCHEMA, check_metadata=False
    )
    assert empty_falsification_evidence().schema.equals(
        FALSIFICATION_EVIDENCE_SCHEMA, check_metadata=False
    )


def test_injected_effect_is_supported_in_scope(tmp_path: Path) -> None:
    config, _ = _fixture(tmp_path)
    result = execute_falsification(config)
    assert result.reports[0]["status"] == "SUPPORTED_IN_SCOPE"
    assert result.reports[0]["effect"] == pytest.approx(1.0)
    assert result.reports[0]["holdout_effect"] == pytest.approx(1.0)
    assert result.reports[0]["n_independent_blocks_est"] == 18
    assert result.reports[0]["n_trials_in_family"] == 1
    assert result.reports[0]["adjusted_p_value"] <= 0.05
    assert result.holdout_ledger["used_hypotheses"][0]["hypothesis_id"] == "H-fixture-0"


def test_reversed_holdout_fails_replication(tmp_path: Path) -> None:
    config, _ = _fixture(tmp_path, holdout_effect=-1.0)
    result = execute_falsification(config)
    assert result.reports[0]["status"] == "FAILED_REPLICATION"
    assert result.reports[0]["status_reason"] == "HOLDOUT_DIRECTION_REVERSED"
    assert result.reports[0]["holdout_effect"] == pytest.approx(-1.0)


def test_structural_placebo_can_falsify_candidate(tmp_path: Path) -> None:
    config, _ = _fixture(tmp_path, placebo_effect=1.0)
    result = execute_falsification(config)
    assert result.reports[0]["status"] == "FALSIFIED_BY_TEST"
    assert result.reports[0]["placebo_effect"] == pytest.approx(1.0)


def test_multiple_testing_null_universe_does_not_claim_support(tmp_path: Path) -> None:
    config, _ = _fixture(
        tmp_path,
        hypothesis_count=8,
        holdout_effect=0.0,
    )
    # Use weak alternating event means: day-block null behavior remains
    # deliberately non-significant after BH across all eight candidates.
    for experiment in config["falsification_validation"]["experiments"]:
        experiment["expected_effect"] = "nonzero"
    result = execute_falsification(config)
    assert len(result.reports) == 8
    assert not any(
        row["status"] == "SUPPORTED_IN_SCOPE" for row in result.reports
    )
    assert all(row["multiple_testing_method"] == "benjamini_hochberg" for row in result.reports)
    assert result.quality["multiple_testing"]["method"] == "benjamini_hochberg"


def test_crossing_holdout_target_is_excluded(tmp_path: Path) -> None:
    config, _ = _fixture(tmp_path, crossing_target=True)
    result = execute_falsification(config)
    holdout_tests = [
        row for row in result.tests if row["split_role"] == "final_holdout"
        and row["method"] == "frozen_holdout"
    ]
    assert holdout_tests
    assert holdout_tests[0]["n_rows"] == 11
    assert not any(
        row["target_time"] >= datetime(2025, 1, 28, tzinfo=UTC)
        for row in result.evidence
        if row["target_time"] is not None
    )


def test_prior_holdout_use_rejects_new_candidate(tmp_path: Path) -> None:
    config, _ = _fixture(tmp_path, prior_holdout_used=True)
    with pytest.raises(FalsificationHoldoutError, match="already used"):
        execute_falsification(config)


def test_report_only_plan_only_cube_is_not_testable(tmp_path: Path) -> None:
    config, _ = _fixture(tmp_path, evaluation_mode="report_only")
    # Plan-only evidence has no outcome values.
    discovery_ref = config["falsification_validation"]["discovery_evidence_ref"]
    path = artifact_path(discovery_ref["uri"])
    rows = pq.read_table(path).to_pylist()
    for row in rows:
        row["outcome_value"] = None
    pq.write_table(pa.Table.from_pylist(rows, schema=CUBE_EVIDENCE_SCHEMA), path)
    manifest_path = artifact_path(discovery_ref["manifest_uri"])
    manifest = json.loads(manifest_path.read_text(encoding="utf-8"))
    digest = _hash(path)
    manifest["content_hash"] = digest
    manifest["artifact_id"] = "art_" + digest.removeprefix("sha256:")
    manifest["cache_key"] = digest
    manifest_path.write_text(json.dumps(manifest, sort_keys=True), encoding="utf-8")
    discovery_ref.update({
        "content_hash": digest,
        "artifact_id": manifest["artifact_id"],
    })
    result = execute_falsification(config)
    assert result.reports[0]["status"] == "NOT_TESTABLE"
    assert result.reports[0]["status_reason"] == "EVALUATION_NOT_REQUESTED"
    assert result.quality["holdout_used"] is False


def test_full_mode_requires_placebo_and_empty_evidence_is_not_testable(
    tmp_path: Path,
) -> None:
    config, _ = _fixture(tmp_path)
    missing_placebo = json.loads(json.dumps(config))
    missing_placebo["falsification_validation"].pop(
        "placebo_evidence_ref"
    )
    with pytest.raises(FalsificationConfigError, match="placebo_evidence_ref"):
        resolve_falsification_config(missing_placebo)

    empty = _write_parquet_artifact(
        tmp_path / "artifacts",
        "empty_discovery",
        [],
        schema=CUBE_EVIDENCE_SCHEMA,
        artifact_type="cube_evidence_table",
        schema_version="cube_evidence_table_v1",
    )
    config["falsification_validation"]["discovery_evidence_ref"] = (
        _manifest_ref(empty)
    )
    result = execute_falsification(config)
    assert result.reports[0]["status"] == "NOT_TESTABLE"
    assert result.reports[0]["status_reason"] == "NO_EVIDENCE_ROWS"


def test_tampered_input_is_rejected(tmp_path: Path) -> None:
    config, refs = _fixture(tmp_path)
    path = artifact_path(refs["discovery"]["uri"])
    path.write_bytes(path.read_bytes() + b"\n")
    with pytest.raises(FalsificationDependencyError, match="hash changed"):
        execute_falsification(config)


def test_invalid_evidence_row_yields_invalid_data_not_support(tmp_path: Path) -> None:
    config, _ = _fixture(tmp_path)
    discovery_ref = config["falsification_validation"]["discovery_evidence_ref"]
    path = artifact_path(discovery_ref["uri"])
    rows = pq.read_table(path).to_pylist()
    rows[0]["status"] = "INVALID"
    pq.write_table(pa.Table.from_pylist(rows, schema=CUBE_EVIDENCE_SCHEMA), path)
    manifest_path = artifact_path(discovery_ref["manifest_uri"])
    manifest = json.loads(manifest_path.read_text(encoding="utf-8"))
    digest = _hash(path)
    manifest["content_hash"] = digest
    manifest["artifact_id"] = "art_" + digest.removeprefix("sha256:")
    manifest["cache_key"] = digest
    manifest_path.write_text(
        json.dumps(manifest, sort_keys=True, separators=(",", ":")) + "\n",
        encoding="utf-8",
    )
    discovery_ref.update({
        "artifact_id": manifest["artifact_id"],
        "content_hash": digest,
    })
    result = execute_falsification(config)
    assert result.reports[0]["status"] == "INVALID_DATA"
    assert result.reports[0]["status_reason"] == "invalid_evidence"


def test_bundle_is_schema_complete_and_cached(tmp_path: Path) -> None:
    config, _ = _fixture(tmp_path)
    first = write_falsification_bundle(
        config,
        root=tmp_path / "output",
        code_revision="fixture-v1",
    )
    assert first["status"] == "COMPLETE"
    for alias in ("registry", "reports", "tests", "evidence", "holdout_ledger", "quality", "manifest"):
        assert alias in first["artifacts"]
    reports = pq.read_table(
        artifact_path(first["artifacts"]["reports"]["uri"])
    )
    tests = pq.read_table(
        artifact_path(first["artifacts"]["tests"]["uri"])
    )
    evidence = pq.read_table(
        artifact_path(first["artifacts"]["evidence"]["uri"])
    )
    assert reports.schema.equals(FALSIFICATION_REPORT_SCHEMA, check_metadata=False)
    assert tests.schema.equals(FALSIFICATION_TEST_SCHEMA, check_metadata=False)
    assert evidence.schema.equals(FALSIFICATION_EVIDENCE_SCHEMA, check_metadata=False)
    second = write_falsification_bundle(
        config,
        root=tmp_path / "output",
        code_revision="fixture-v1",
    )
    assert second["cached"] is True
    assert second["run_id"] == first["run_id"]


def test_invalid_split_gap_is_rejected(tmp_path: Path) -> None:
    config, _ = _fixture(tmp_path)
    config["falsification_validation"]["split_policy"]["purge"] = "240h"
    with pytest.raises(FalsificationConfigError, match="purge/embargo"):
        resolve_falsification_config(config)
