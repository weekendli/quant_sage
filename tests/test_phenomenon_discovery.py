"""Step 08 acceptance tests over serialized causal observable artifacts."""

from __future__ import annotations

import hashlib
import json
from collections.abc import Mapping
from datetime import UTC, datetime, timedelta
from pathlib import Path

import pyarrow as pa
import pyarrow.parquet as pq
import pytest

from quantsage_discovery.core.artifacts import artifact_path
from quantsage_discovery.research.detectors.common import time_text
from quantsage_discovery.research.phenomena import (
    PhenomenonConfigError,
    PhenomenonDependencyError,
    discover_phenomena,
    load_observable_facts,
    resolve_phenomenon_config,
    write_phenomenon_bundle,
)
from quantsage_discovery.research.phenomenon_schemas import (
    PHENOMENON_EVIDENCE_SCHEMA,
    empty_phenomenon_evidence,
)
from quantsage_discovery.research.providers import FEATURE_VALUES_SCHEMA

INSTRUMENT = "T2503"
SESSION = "CN_STOCK:2026-01-05:continuous_morning"
START = datetime(2026, 1, 5, 1, 30, tzinfo=UTC)


def _hash(path: Path) -> str:
    return "sha256:" + hashlib.sha256(path.read_bytes()).hexdigest()


def _feature_ref(
    workspace: Path,
    *,
    observable_id: str,
    rows: list[dict],
    extra_columns: Mapping[str, pa.DataType] | None = None,
    extra_values: Mapping[str, list] | None = None,
) -> dict:
    workspace.mkdir(parents=True, exist_ok=True)
    payload = workspace / f"{observable_id}.parquet"
    fields = list(FEATURE_VALUES_SCHEMA)
    for name, data_type in (extra_columns or {}).items():
        fields.append(pa.field(name, data_type))
    schema = pa.schema(fields)
    materialized = []
    for index, row in enumerate(rows):
        output = dict(row)
        for name in (extra_values or {}):
            output[name] = extra_values[name][index]
        materialized.append(output)
    table = pa.Table.from_pylist(materialized, schema=schema)
    pq.write_table(table, payload, compression="zstd")
    content_hash = _hash(payload)
    manifest_path = payload.with_name(f"{observable_id}.manifest.json")
    time_min = min(row["event_time"] for row in rows)
    time_max = max(row["event_time"] for row in rows)
    artifact_id = "art_" + content_hash.removeprefix("sha256:")
    manifest = {
        "artifact_id": artifact_id,
        "artifact_type": "feature_values",
        "schema_version": "feature_values_v1",
        "uri": payload.resolve().as_uri(),
        "content_hash": content_hash,
        "manifest_uri": manifest_path.resolve().as_uri(),
        "run_id": "run_fixture_features",
        "stage_run_id": f"stage_fixture_{observable_id}",
        "stage_name": "fixture_features",
        "stage_version": "fixture_v1",
        "cache_key": content_hash,
        "config_hash": content_hash,
        "code_revision": "fixture",
        "input_artifact_ids": [],
        "data_snapshot_id": "snapshot_fixture",
        "split_id": "phenomenon_fixture_split",
        "partition_keys": {
            "instrument_id": INSTRUMENT,
            "trade_date": rows[0]["trade_date"],
            "session_id": rows[0]["session_id"],
        },
        "time_min": time_min.isoformat(),
        "time_max": time_max.isoformat(),
        "row_count": len(rows),
        "quality_flags": [],
        "created_at": "2026-01-05T00:00:00+00:00",
    }
    manifest_path.write_text(
        json.dumps(manifest, sort_keys=True, separators=(",", ":")) + "\n",
        encoding="utf-8",
    )
    return {
        "artifact_id": artifact_id,
        "artifact_type": "feature_values",
        "schema_version": "feature_values_v1",
        "uri": payload.resolve().as_uri(),
        "content_hash": content_hash,
        "manifest_uri": manifest_path.resolve().as_uri(),
        "partition_keys": manifest["partition_keys"],
        "row_count": len(rows),
        "time_min": time_min.isoformat(),
        "time_max": time_max.isoformat(),
        "run_id": manifest["run_id"],
        "stage_run_id": manifest["stage_run_id"],
        "stage_name": manifest["stage_name"],
        "stage_version": manifest["stage_version"],
        "cache_key": content_hash,
    }


def _write_table_ref(
    workspace: Path,
    *,
    name: str,
    table: pa.Table,
    artifact_type: str,
    schema_version: str,
) -> dict:
    workspace.mkdir(parents=True, exist_ok=True)
    payload = workspace / f"{name}.parquet"
    pq.write_table(table, payload, compression="zstd")
    content_hash = _hash(payload)
    manifest_path = workspace / f"{name}.manifest.json"
    artifact_id = "art_" + content_hash.removeprefix("sha256:")
    rows = table.to_pylist()
    time_min = min(row["event_time"] for row in rows)
    time_max = max(row["event_time"] for row in rows)
    manifest = {
        "artifact_id": artifact_id,
        "artifact_type": artifact_type,
        "schema_version": schema_version,
        "uri": payload.resolve().as_uri(),
        "content_hash": content_hash,
        "manifest_uri": manifest_path.resolve().as_uri(),
        "run_id": "run_fixture_context",
        "stage_run_id": f"stage_fixture_{name}",
        "stage_name": "fixture_context",
        "stage_version": "fixture_v1",
        "cache_key": content_hash,
        "config_hash": content_hash,
        "code_revision": "fixture",
        "input_artifact_ids": [],
        "data_snapshot_id": "snapshot_fixture",
        "split_id": "phenomenon_fixture_split",
        "partition_keys": {
            "instrument_id": INSTRUMENT,
            "trade_date": rows[0]["trade_date"],
            "session_id": rows[0]["session_id"],
        },
        "time_min": time_min.isoformat(),
        "time_max": time_max.isoformat(),
        "row_count": len(rows),
        "quality_flags": [],
        "created_at": "2026-01-05T00:00:00+00:00",
    }
    manifest_path.write_text(
        json.dumps(manifest, sort_keys=True, separators=(",", ":")) + "\n",
        encoding="utf-8",
    )
    return {
        "artifact_id": artifact_id,
        "artifact_type": artifact_type,
        "schema_version": schema_version,
        "uri": payload.resolve().as_uri(),
        "content_hash": content_hash,
        "manifest_uri": manifest_path.resolve().as_uri(),
        "partition_keys": manifest["partition_keys"],
        "row_count": len(rows),
        "time_min": time_min.isoformat(),
        "time_max": time_max.isoformat(),
        "run_id": manifest["run_id"],
        "stage_run_id": manifest["stage_run_id"],
        "stage_name": manifest["stage_name"],
        "stage_version": manifest["stage_version"],
        "cache_key": content_hash,
    }


def _rows(
    values: list[float],
    *,
    start: datetime = START,
    trade_date: str = "2026-01-05",
    session_id: str = SESSION,
) -> list[dict]:
    return [
        {
            "event_time": start + timedelta(seconds=index),
            "available_time": start + timedelta(seconds=index),
            "instrument_id": INSTRUMENT,
            "trade_date": trade_date,
            "session_id": session_id,
            "value": value,
        }
        for index, value in enumerate(values)
    ]


def _input(
    observable_id: str,
    ref: dict,
) -> dict:
    return {
        "observable_id": observable_id,
        "role": "feature",
        "item_id": observable_id,
        "artifact_ref": ref,
    }


def _split_ref(workspace: Path) -> dict:
    workspace.mkdir(parents=True, exist_ok=True)
    path = workspace / "split.json"
    document = {
        "schema_version": "split_manifest_v1",
        "split_id": "phenomenon_fixture_split",
        "read_ranges": [{
            "instruments": [INSTRUMENT],
            "start": START.isoformat(),
            "end": (START + timedelta(days=10)).isoformat(),
        }],
    }
    path.write_text(
        json.dumps(document, sort_keys=True, separators=(",", ":")) + "\n",
        encoding="utf-8",
    )
    return {
        "uri": path.resolve().as_uri(),
        "content_hash": _hash(path),
        "split_id": "phenomenon_fixture_split",
    }


def _config(
    workspace: Path,
    *,
    inputs: list[dict],
    detectors: list[dict],
    minimum_days: int = 1,
) -> dict:
    return {
        "phenomenon_discovery": {
            "schema_version": "phenomenon_discovery_v1",
            "enabled": True,
            "split_ref": _split_ref(workspace),
            "scope": {
                "instruments": [INSTRUMENT],
                "start": START.isoformat(),
                "end": (START + timedelta(days=10)).isoformat(),
            },
            "inputs": inputs,
            "detectors": detectors,
            "deduplication": {
                "overlap_fraction": 0.5,
                "merge_gap": "2s",
            },
            "minimum_independent_days": minimum_days,
            "availability_mode": "research_only",
            "unknown_availability_policy": "event_time_replay",
            "missing_dependencies": "error",
            "resource_budget": {
                "max_rows": 10000,
                "max_candidates": 100,
                "max_evidence_members": 1000,
            },
        }
    }


def _divergence_fixture(workspace: Path):
    depth_values = [100.0] * 10 + [20.0] * 5 + [100.0] * 15
    price_values = [0.0] * 30
    depth_ref = _feature_ref(
        workspace / "depth",
        observable_id="depth_level_now",
        rows=_rows(depth_values),
    )
    price_ref = _feature_ref(
        workspace / "price",
        observable_id="price_move_fast",
        rows=_rows(price_values),
    )
    config = _config(
        workspace,
        inputs=[
            _input("depth_level_now", depth_ref),
            _input("price_move_fast", price_ref),
        ],
        detectors=[
            {
                "detector_id": "depth-down-price-flat",
                "kind": "divergence",
                "left_observable": "depth_level_now",
                "right_observable": "price_move_fast",
                "left_operator": "le",
                "left_threshold": 50.0,
                "right_abs_max": 0.0,
                "min_consecutive_grids": 4,
                "max_alignment_gap": "1s",
                "max_gap": "2s",
            }
        ],
    )
    return config


def test_injected_depth_depletion_and_flat_price_yields_card(tmp_path) -> None:
    config = _divergence_fixture(tmp_path / "fixture")
    resolved = resolve_phenomenon_config(config)
    facts = load_observable_facts(resolved)
    cards, quality, evidence = discover_phenomena(resolved, facts)
    assert len(cards) == 1
    card = cards[0]
    assert card["kind"] == "divergence"
    assert card["observables"] == ["depth_level_now", "price_move_fast"]
    assert card["what"]
    assert card["where"]["instrument_id"] == INSTRUMENT
    assert card["when"]["start"] == time_text(START + timedelta(seconds=10))
    assert card["when"]["end"] == time_text(START + timedelta(seconds=14))
    assert card["evidence"]["n_controls"] >= 2
    assert card["status"] == "observed_unverified"
    assert card["provenance"]["feature_refs"]
    assert any(row["evidence_role"] == "trigger" for row in evidence)
    assert any(row["evidence_role"] == "control" for row in evidence)
    assert quality["reason"] is None
    assert quality["search_policy"]["label_free"] is True


def test_duplicate_overlapping_detectors_are_merged(tmp_path) -> None:
    workspace = tmp_path / "duplicate"
    config = _divergence_fixture(workspace)
    detector = config["phenomenon_discovery"]["detectors"][0]
    second = {**detector, "detector_id": "duplicate-description"}
    config["phenomenon_discovery"]["detectors"].append(second)
    resolved = resolve_phenomenon_config(config)
    cards, _, _ = discover_phenomena(resolved, load_observable_facts(resolved))
    assert len(cards) == 1
    assert cards[0]["evidence"]["n_episodes"] == 1
    assert cards[0]["evidence"]["detector_ids"] == [
        "depth-down-price-flat", "duplicate-description",
    ]


def test_repeated_clock_pattern_is_one_seasonal_background_candidate(tmp_path) -> None:
    rows = []
    for day_index in range(3):
        day = START + timedelta(days=day_index)
        day_rows = _rows(
            [100.0] * 10 + [20.0] * 5 + [100.0] * 15,
            start=day,
            trade_date=day.date().isoformat(),
            session_id=f"{day.date().isoformat()}:continuous_morning",
        )
        rows.extend(day_rows)
    depth_ref = _feature_ref(
        tmp_path / "seasonal-depth",
        observable_id="depth_level_now",
        rows=rows,
    )
    price_rows = []
    for day_index in range(3):
        day = START + timedelta(days=day_index)
        price_rows.extend(_rows(
            [0.0] * 30,
            start=day,
            trade_date=day.date().isoformat(),
            session_id=f"{day.date().isoformat()}:continuous_morning",
        ))
    price_ref = _feature_ref(
        tmp_path / "seasonal-price",
        observable_id="price_move_fast",
        rows=price_rows,
    )
    config = _config(
        tmp_path,
        inputs=[
            _input("depth_level_now", depth_ref),
            _input("price_move_fast", price_ref),
        ],
        detectors=[{
            "detector_id": "seasonal-divergence",
            "kind": "divergence",
            "left_observable": "depth_level_now",
            "right_observable": "price_move_fast",
            "left_operator": "le",
            "left_threshold": 50.0,
            "right_abs_max": 0.0,
            "min_consecutive_grids": 4,
            "max_alignment_gap": "1s",
            "max_gap": "2s",
        }],
    )
    resolved = resolve_phenomenon_config(config)
    cards, _, _ = discover_phenomena(resolved, load_observable_facts(resolved))
    assert len(cards) == 1
    assert cards[0]["context"]["seasonal_recurrence"] is True
    assert "SEASONAL_BACKGROUND_SUSPECTED" in cards[0]["quality_flags"]
    assert cards[0]["status"] == "observed_unverified"


def test_tail_residual_and_conditional_detectors_are_real(tmp_path) -> None:
    signal_values = [0.0, 0.0, 20.0, 20.0, 0.0, 8.0, 0.0, 0.0]
    condition_values = [0.0, 0.0, 1.0, 1.0, 1.0, 1.0, 0.0, 0.0]
    outcome_values = [0.0, 0.0, 10.0, 10.0, 10.0, 10.0, 0.0, 0.0]
    signal_ref = _feature_ref(
        tmp_path / "signals",
        observable_id="signal",
        rows=_rows(signal_values),
    )
    condition_ref = _feature_ref(
        tmp_path / "condition",
        observable_id="condition",
        rows=_rows(condition_values),
    )
    outcome_ref = _feature_ref(
        tmp_path / "outcome",
        observable_id="outcome",
        rows=_rows(outcome_values),
    )
    config = _config(
        tmp_path,
        inputs=[
            _input("signal", signal_ref),
            _input("condition", condition_ref),
            _input("outcome", outcome_ref),
        ],
        detectors=[
            {
                "detector_id": "tail-lower",
                "kind": "tail_anomaly",
                "observable": "signal",
                "direction": "upper",
                "threshold": 10.0,
                "min_consecutive_grids": 2,
                "max_gap": "2s",
            },
            {
                "detector_id": "residual",
                "kind": "residual_structure",
                "observable": "signal",
                "abs_threshold": 5.0,
                "min_consecutive_grids": 1,
                "max_gap": "2s",
            },
            {
                "detector_id": "conditional",
                "kind": "conditional_contrast",
                "condition_observable": "condition",
                "condition_operator": "ge",
                "condition_threshold": 1.0,
                "outcome_observable": "outcome",
                "direction": "higher",
                "minimum_group_size": 3,
                "minimum_effect": 5.0,
            },
        ],
    )
    resolved = resolve_phenomenon_config(config)
    cards, _, _ = discover_phenomena(resolved, load_observable_facts(resolved))
    assert {card["kind"] for card in cards} == {
        "tail_anomaly", "residual_structure", "conditional_contrast",
    }


def test_event_and_regime_artifacts_are_loaded_as_causal_context(tmp_path) -> None:
    signal_ref = _feature_ref(
        tmp_path / "signal",
        observable_id="signal",
        rows=_rows([0.0, 10.0, 10.0, 0.0]),
    )
    event_table = pa.Table.from_pylist([{
        "start_time": START + timedelta(seconds=1),
        "detected_time": START + timedelta(seconds=1),
        "instrument_id": INSTRUMENT,
        "trade_date": "2026-01-05",
        "session_id": SESSION,
        "event_type": "PRICE_IMPACT",
        "direction": "buy",
        "item_id": "price_move_fast",
        "quality_flags": [],
    }])
    event_table = event_table.set_column(
        event_table.schema.get_field_index("start_time"),
        "event_time",
        event_table["start_time"],
    )
    event_ref = _write_table_ref(
        tmp_path / "events",
        name="events",
        table=event_table,
        artifact_type="event_episode_table",
        schema_version="event_episode_table_v1",
    )
    regime_table = pa.Table.from_pylist([{
        "event_time": START + timedelta(seconds=1),
        "available_time": START + timedelta(seconds=1),
        "detected_time": START + timedelta(seconds=1),
        "instrument_id": INSTRUMENT,
        "trade_date": "2026-01-05",
        "session_id": SESSION,
        "confirmed_state": "1",
        "quality_flags": [],
    }])
    regime_ref = _write_table_ref(
        tmp_path / "regimes",
        name="regimes",
        table=regime_table,
        artifact_type="regime_state_table",
        schema_version="regime_state_table_v1",
    )
    config = _config(
        tmp_path,
        inputs=[
            _input("signal", signal_ref),
            {
                "observable_id": "event_context",
                "role": "event",
                "artifact_ref": event_ref,
            },
            {
                "observable_id": "regime_context",
                "role": "regime",
                "artifact_ref": regime_ref,
            },
        ],
        detectors=[{
            "detector_id": "signal-tail",
            "kind": "tail_anomaly",
            "observable": "signal",
            "direction": "upper",
            "threshold": 5.0,
            "min_consecutive_grids": 2,
            "max_gap": "2s",
        }],
    )
    resolved = resolve_phenomenon_config(config)
    facts = load_observable_facts(resolved)
    by_observable = {fact.observable_id: fact for fact in facts}
    assert by_observable["event_context"].observable_role == "event"
    assert by_observable["event_context"].state == "PRICE_IMPACT"
    assert by_observable["regime_context"].observable_role == "regime"
    assert by_observable["regime_context"].state == "1"


def test_future_label_columns_do_not_change_card_semantics(tmp_path) -> None:
    depth_values = [100.0] * 10 + [20.0] * 5 + [100.0] * 15
    price_values = [0.0] * 30
    cards = []
    manifests = []
    for index, future_values in enumerate((
        [0.1] * 30,
        [-0.1] * 30,
    )):
        workspace = tmp_path / f"labels-{index}"
        depth_ref = _feature_ref(
            workspace / "depth",
            observable_id="depth_level_now",
            rows=_rows(depth_values),
            extra_columns={"future_return": pa.float64()},
            extra_values={"future_return": future_values},
        )
        price_ref = _feature_ref(
            workspace / "price",
            observable_id="price_move_fast",
            rows=_rows(price_values),
            extra_columns={"future_return": pa.float64()},
            extra_values={"future_return": future_values},
        )
        config = _config(
            workspace,
            inputs=[
                _input("depth_level_now", depth_ref),
                _input("price_move_fast", price_ref),
            ],
            detectors=[{
                "detector_id": "label-free",
                "kind": "divergence",
                "left_observable": "depth_level_now",
                "right_observable": "price_move_fast",
                "left_operator": "le",
                "left_threshold": 50.0,
                "right_abs_max": 0.0,
                "min_consecutive_grids": 4,
                "max_alignment_gap": "1s",
                "max_gap": "2s",
            }],
        )
        resolved = resolve_phenomenon_config(config)
        discovered, _, _ = discover_phenomena(
            resolved, load_observable_facts(resolved)
        )
        cards.append(discovered[0])
        manifests.append(discovered[0]["provenance"]["source_artifact_ids"])
    semantic_left = {
        key: value for key, value in cards[0].items()
        if key != "provenance"
    }
    semantic_right = {
        key: value for key, value in cards[1].items()
        if key != "provenance"
    }
    assert semantic_left == semantic_right
    assert cards[0]["phenomenon_id"] == cards[1]["phenomenon_id"]
    assert manifests[0] != manifests[1]


def test_white_noise_yields_empty_registry_with_reason(tmp_path) -> None:
    depth_ref = _feature_ref(
        tmp_path,
        observable_id="depth_level_now",
        rows=_rows([100.0] * 30),
    )
    price_ref = _feature_ref(
        tmp_path,
        observable_id="price_move_fast",
        rows=_rows([0.0] * 30),
    )
    config = _config(
        tmp_path,
        inputs=[
            _input("depth_level_now", depth_ref),
            _input("price_move_fast", price_ref),
        ],
        detectors=[{
            "detector_id": "no-signal",
            "kind": "divergence",
            "left_observable": "depth_level_now",
            "right_observable": "price_move_fast",
            "left_operator": "le",
            "left_threshold": 50.0,
            "right_abs_max": 0.0,
            "min_consecutive_grids": 4,
            "max_alignment_gap": "1s",
            "max_gap": "2s",
        }],
    )
    resolved = resolve_phenomenon_config(config)
    cards, quality, evidence = discover_phenomena(
        resolved, load_observable_facts(resolved)
    )
    assert cards == []
    assert evidence == []
    assert quality["reason"] == "NO_QUALIFYING_PHENOMENON"
    assert empty_phenomenon_evidence().schema.equals(
        PHENOMENON_EVIDENCE_SCHEMA, check_metadata=False
    )


def test_strict_config_and_tampered_input_are_rejected(tmp_path) -> None:
    config = _divergence_fixture(tmp_path)
    invalid = json.loads(json.dumps(config))
    invalid["phenomenon_discovery"]["unexpected"] = True
    with pytest.raises(PhenomenonConfigError, match="unknown fields"):
        resolve_phenomenon_config(invalid)
    resolved = resolve_phenomenon_config(config)
    first = next(iter(resolved.inputs.values())).artifact
    path = artifact_path(first.uri)
    path.write_bytes(path.read_bytes() + b"tamper")
    with pytest.raises(PhenomenonDependencyError, match="hash changed"):
        load_observable_facts(resolved)


def test_bundle_is_schema_valid_idempotent_and_cached(tmp_path) -> None:
    config = _divergence_fixture(tmp_path / "fixture")
    resolved = resolve_phenomenon_config(config)
    facts = load_observable_facts(resolved)
    root = tmp_path / "artifacts"
    first = write_phenomenon_bundle(config, facts, root=root)
    assert first["status"] == "COMPLETE"
    assert first["registry"]["schema_version"] == "phenomenon_registry_v1"
    assert len(first["registry"]["cards"]) == 1
    evidence = pq.read_table(
        artifact_path(first["artifacts"]["evidence"]["uri"])
    )
    assert evidence.schema.equals(PHENOMENON_EVIDENCE_SCHEMA, check_metadata=False)
    assert evidence.num_rows > 0
    second = write_phenomenon_bundle(config, facts, root=root)
    assert second["cached"] is True
    assert second["run_id"] == first["run_id"]


def test_bundle_fault_before_manifest_leaves_no_complete_bundle(tmp_path) -> None:
    config = _divergence_fixture(tmp_path / "fixture")
    resolved = resolve_phenomenon_config(config)
    facts = load_observable_facts(resolved)

    def fail(label, _details):
        if label == "after_core_outputs":
            raise RuntimeError("simulated phenomenon crash")

    with pytest.raises(RuntimeError, match="phenomenon crash"):
        write_phenomenon_bundle(
            config, facts, root=tmp_path / "artifacts", fault_hook=fail,
        )
    assert not (tmp_path / "artifacts" / "runs").exists()
