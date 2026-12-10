"""Serialized multi-day FeatureResult fixtures for Step 07 tests."""

from __future__ import annotations

import hashlib
import json
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import Any

import pyarrow.parquet as pq

from quantsage_discovery.core.registry import Registry
from quantsage_discovery.research.catalog import FeatureCatalog
from quantsage_discovery.research.providers import FEATURE_VALUES_SCHEMA_VERSION
from quantsage_discovery.research.service import ResearchService
from tests.detector_fixtures import _artifact_ref, _audit_table, _value_table
from tests.research_catalog_fixtures import (
    feature_set_document,
    recipe_item,
    register_synthetic_catalog,
)

INSTRUMENT = "T2603"
SESSION_SUFFIX = "continuous_morning"


def _hash(path: Path) -> str:
    return "sha256:" + hashlib.sha256(path.read_bytes()).hexdigest()


@dataclass
class RegimeSourceFixture:
    registry: Registry
    service: ResearchService
    catalog: FeatureCatalog
    feature_set_ref: str
    input_run_id: str
    split_ref: dict[str, str]
    feature_items: tuple[str, ...]
    trading_days: tuple[str, ...]
    scope: dict[str, Any]
    day_rows: dict[str, list[dict[str, Any]]]


def _day_rows(
    trade_date: str,
    *,
    feature_index: int,
    seconds: int = 36,
    constant: bool = False,
) -> list[dict[str, Any]]:
    day = datetime.fromisoformat(trade_date).replace(
        hour=1, minute=30, tzinfo=UTC
    )
    rows = []
    for second in range(seconds):
        segment = (second // 9) % 3
        if constant:
            value = float(feature_index)
        elif feature_index == 0:
            value = [0.0, 2.0, -2.0][segment] + (second % 3) * 0.05
        else:
            value = [1.0, -1.0, 2.0][segment] - (second % 4) * 0.04
        rows.append({
            "event_time": day + timedelta(seconds=second),
            "available_time": day + timedelta(seconds=second),
            "value": value,
        })
    return rows


def make_regime_source(
    workspace: Path,
    *,
    trading_days: tuple[str, ...],
    inference_date: str,
    feature_count: int = 2,
    fitting_allowed: bool = True,
    audit_with_availability: bool = True,
    constant_values: bool = False,
    audit_gap: tuple[int, int] | None = None,
) -> RegimeSourceFixture:
    workspace.mkdir(parents=True, exist_ok=True)
    registry = Registry(workspace / "research.duckdb")
    service = ResearchService(registry)
    register_synthetic_catalog(service)
    feature_items = tuple(f"regime_signal_{index}" for index in range(feature_count))
    document = feature_set_document(
        feature_set_id="regime_fixture",
        items=[
            recipe_item(
                item_id,
                alias=item_id,
                step=3,
                parameters={"scale": index + 1},
            )
            for index, item_id in enumerate(feature_items)
        ],
    )
    draft = service.save_feature_set(document)
    frozen = service.freeze_feature_set(
        "regime_fixture@1", expected_revision=draft["draft_revision"]
    )
    split_path = workspace / "split.json"
    split_days = []
    for trade_date in trading_days:
        start = datetime.fromisoformat(trade_date).replace(
            hour=1, minute=30, tzinfo=UTC
        )
        split_days.append({
            "trade_date": trade_date,
            "sessions": [{
                "session_id": f"{trade_date}:{SESSION_SUFFIX}",
                "start": start.isoformat(),
                "end": (start + timedelta(minutes=5)).isoformat(),
            }],
        })
    split_document = {
        "schema_version": "split_manifest_v1",
        "split_id": "regime_fixture_split",
        "role": "train",
        "fitting_allowed": fitting_allowed,
        "schedule_anchor_trade_date": inference_date,
        "inference_start": inference_date,
        "trading_days": split_days,
    }
    split_path.write_text(
        json.dumps(split_document, sort_keys=True, separators=(",", ":")) + "\n",
        encoding="utf-8",
    )
    split_ref = {
        "uri": split_path.resolve().as_uri(),
        "content_hash": _hash(split_path),
        "split_id": "regime_fixture_split",
    }
    input_run_id = "run_regime_input"
    registry.create_run(
        run_id=input_run_id,
        config={"fixture": True},
        config_hash="sha256:" + "2" * 64,
        data_snapshot_id="snapshot_regime_fixture",
        split_id="regime_fixture_split",
        as_of_cutoff="2030-01-01T00:00:00+00:00",
        code_revision="fixture",
        graph={"fixture": True},
    )
    resolved = {item["item_id"]: item for item in frozen["resolved_items"]}
    day_rows: dict[str, list[dict[str, Any]]] = {}
    for day_index, trade_date in enumerate(trading_days):
        session_id = f"{trade_date}:{SESSION_SUFFIX}"
        rows = _day_rows(
            trade_date, feature_index=0, constant=constant_values
        )
        day_rows[trade_date] = rows
        session_start = rows[0]["event_time"]
        session_end = session_start + timedelta(minutes=5)
        for feature_index, item_id in enumerate(feature_items):
            output = resolved[item_id]["outputs"][0]
            stage_run_id = f"stage_regime_input_{day_index}_{feature_index}"
            stage_root = (
                workspace / "artifacts" / "runs" / input_run_id / "stages"
                / stage_run_id / "artifacts"
            )
            value_path = stage_root / "result" / "payload"
            audit_path = stage_root / "audit" / "payload"
            value_path.parent.mkdir(parents=True, exist_ok=True)
            audit_path.parent.mkdir(parents=True, exist_ok=True)
            feature_rows = _day_rows(
                trade_date,
                feature_index=feature_index,
                constant=constant_values,
            )
            audit_rows = []
            for second, row in enumerate(feature_rows):
                gap = audit_gap == (day_index, second)
                audit_rows.append({
                    "event_time": row["event_time"],
                    "available_time": row["available_time"],
                    "is_valid": not gap,
                    "invalid_reason": "KNOWN_SOURCE_GAP" if gap else None,
                    "source_gap_event_ids": [f"gap-{day_index}-{second}"] if gap else [],
                    "source_gap_evidence_record_ids": (
                        [f"evidence-{day_index}-{second}"] if gap else []
                    ),
                })
            value_table = _value_table([
                {
                    **row,
                    "instrument_id": INSTRUMENT,
                    "trade_date": trade_date,
                    "session_id": session_id,
                }
                for row in feature_rows
            ])
            audit_table = _audit_table(
                audit_rows, with_availability=audit_with_availability
            )
            pq.write_table(value_table, value_path, compression="zstd")
            pq.write_table(audit_table, audit_path, compression="zstd")
            value_ref = _artifact_ref(
                value_path,
                artifact_type="feature_values",
                schema_version=FEATURE_VALUES_SCHEMA_VERSION,
                run_id=input_run_id,
                stage_run_id=stage_run_id,
                row_count=value_table.num_rows,
                time_min=session_start.isoformat(),
                time_max=feature_rows[-1]["event_time"].isoformat(),
            )
            audit_ref = _artifact_ref(
                audit_path,
                artifact_type="synthetic_window_audit",
                schema_version="synthetic_window_audit_v1",
                run_id=input_run_id,
                stage_run_id=stage_run_id,
                row_count=audit_table.num_rows,
                time_min=session_start.isoformat(),
                time_max=feature_rows[-1]["event_time"].isoformat(),
            )
            result_id = f"result_regime_{day_index:03d}_{feature_index:02d}"
            scope = {
                "exchange": "CFFEX",
                "instrument_id": INSTRUMENT,
                "trade_date": trade_date,
                "session_id": session_id,
                "start": session_start.isoformat(),
                "end": session_end.isoformat(),
            }
            result = {
                "schema_version": "feature_result_v1",
                "result_id": result_id,
                "feature_ref": output["feature_ref"],
                "definition_hash": output["definition_hash"],
                "source_ref": "regime_fixture_source@1",
                "source_refs": ["regime_fixture_source@1"],
                "split_ref": split_ref,
                "scope": scope,
                "processed_scope": scope,
                "required_history": {
                    "start": scope["start"],
                    "end": scope["end"],
                    "session_id": session_id,
                },
                "input_result_refs": [],
                "producer_run_id": input_run_id,
                "producer_work_id": f"work_regime_{day_index}_{feature_index}",
                "producer_work_key": f"work_regime_{day_index}_{feature_index}",
                "producer_stage_run_id": stage_run_id,
                "producer_stage_name": "regime_fixture_upstream",
                "producer_stage_version": "fixture_v1",
                "producer_attempt": 1,
                "computation_fingerprint": value_ref["content_hash"],
                "artifacts": [
                    {
                        "artifact_role": "feature_values",
                        "artifact_ref": value_ref,
                        "hash": value_ref["content_hash"],
                        "schema": FEATURE_VALUES_SCHEMA_VERSION,
                        "columns": list(value_table.schema.names),
                        "row_count": value_table.num_rows,
                    },
                    {
                        "artifact_role": "window_audit",
                        "artifact_ref": audit_ref,
                        "hash": audit_ref["content_hash"],
                        "schema": "synthetic_window_audit_v1",
                        "columns": list(audit_table.schema.names),
                        "row_count": audit_table.num_rows,
                    },
                ],
                "quality": {
                    "n_total": value_table.num_rows,
                    "n_valid": value_table.num_rows,
                    "invalid_reason_counts": {},
                    "flags": [],
                },
                "time_metadata": {
                    "availability_mode": "research_only",
                    "event_time_column": "event_time",
                    "available_time_column": None,
                    "available_time_observed_count": value_table.num_rows,
                    "timezone": "UTC",
                    "session_id": session_id,
                },
                "created_at": "2026-01-01T00:00:00+00:00",
            }
            result_json = json.dumps(result, sort_keys=True, separators=(",", ":"))
            registry._call(
                lambda connection, result=result, result_json=result_json: (
                    connection.execute(
                        "INSERT INTO feature_results(result_id,feature_ref,definition_hash,source_ref,"
                        "split_id,scope_json,required_history_json,computation_fingerprint,"
                        "producer_run_id,producer_work_key,result_json,created_at) "
                        "VALUES(?,?,?,?,?,?,?,?,?,?,?,?)",
                        (
                            result["result_id"],
                            result["feature_ref"],
                            result["definition_hash"],
                            result["source_ref"],
                            "regime_fixture_split",
                            json.dumps(result["scope"], sort_keys=True, separators=(",", ":")),
                            json.dumps(
                                result["required_history"],
                                sort_keys=True,
                                separators=(",", ":"),
                            ),
                            result["computation_fingerprint"],
                            input_run_id,
                            result["producer_work_key"],
                            result_json,
                            result["created_at"],
                        ),
                    )
                    and connection.execute(
                        "INSERT INTO run_result_links(run_id,work_key,result_id,relation,created_at) "
                        "VALUES(?,?,?,?,?)",
                        (
                            input_run_id,
                            result["producer_work_key"],
                            result["result_id"],
                            "PRODUCED",
                            result["created_at"],
                        ),
                    )
                )
            )
    inference_start = datetime.fromisoformat(inference_date).replace(
        hour=1, minute=30, tzinfo=UTC
    )
    return RegimeSourceFixture(
        registry=registry,
        service=service,
        catalog=FeatureCatalog(registry),
        feature_set_ref="regime_fixture@1",
        input_run_id=input_run_id,
        split_ref=split_ref,
        feature_items=feature_items,
        trading_days=trading_days,
        scope={
            "instruments": [INSTRUMENT],
            "start": inference_start.isoformat(),
            "end": (inference_start + timedelta(minutes=1)).isoformat(),
        },
        day_rows=day_rows,
    )


def regime_config(
    fixture: RegimeSourceFixture,
    *,
    min_history: int = 2,
    preferred_history: int = 3,
    refit_every: int = 1,
    inference_days: int = 1,
    on_unavailable: str = "skip_day",
    feature_count: int | None = None,
) -> dict[str, Any]:
    features = [
        {"item_id": item_id}
        for item_id in fixture.feature_items[:feature_count]
    ] if feature_count is not None else [
        {"item_id": item_id} for item_id in fixture.feature_items
    ]
    return {
        "regime_engine": {
            "schema_version": "regime_engine_v1",
            "enabled": True,
            "algorithm": "gaussian_hmm",
            "feature_set_ref": fixture.feature_set_ref,
            "step05_run_refs": [fixture.input_run_id],
            "split_ref": fixture.split_ref,
            "scope": fixture.scope,
            "missing_dependencies": "error",
            "availability_mode": "research_only",
            "unknown_availability_policy": "event_time_replay",
            "features": features,
            "sampling": {
                "interval": "3s",
                "grid_origin": "session_start",
                "alignment": "backward_asof",
                "max_feature_age": "5s",
                "on_gap": "reset",
                "on_session_boundary": "reset",
            },
            "normalization": {
                "method": "robust_z",
                "baseline_window": "30s",
                "min_obs": 6,
                "scale_multiplier": 1.4826,
                "mad_zero_policy": "invalidate_changed_dimension",
                "clip": {"lower": -6, "upper": 6},
            },
            "pca": {
                "enabled_if_features_gt": 2,
                "explained_variance_target": 0.85,
                "max_components": 2,
            },
            "hmm": {
                "n_states": 3,
                "covariance_type": "diag",
                "n_init": 3,
                "max_iter": 50,
                "tol": 1e-4,
                "random_seed": 42,
                "min_covar": 0.001,
            },
            "transition_initialization": {
                "self_transition": 0.95,
                "start_probability": "uniform",
            },
            "transition_confirmation": {
                "probability_threshold": 0.70,
                "consecutive_points": 2,
            },
            "regime_confidence": {
                "uncertain_below": 0.60,
                "confident_above": 0.75,
                "strong_above": 0.90,
            },
            "minimum_regime_duration": "9s",
            "training": {
                "minimum_history_trading_days": min_history,
                "preferred_history_trading_days": preferred_history,
                "refit_every_trading_days": refit_every,
                "inference_trading_days": inference_days,
                "walk_forward": True,
                "model_scope": "instrument",
            },
            "on_model_unavailable": on_unavailable,
            "quality": {
                "minimum_occupancy": 0.05,
                "median_duration_target": "15s",
            },
        }
    }
