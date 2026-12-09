"""Serialized runtime tests for confirmed composite events."""

from __future__ import annotations

import hashlib
import json
from datetime import timedelta
from pathlib import Path

import pyarrow as pa
import pyarrow.parquet as pq
import pytest

from quantsage_discovery.core.artifacts import artifact_path
from quantsage_discovery.core.types import ArtifactRef
from quantsage_discovery.research.detectors.composite_runtime import (
    CompositeDependencyError,
    CompositeResourceError,
    FrozenStep7,
    _PartitionGroup,
    _Step7Feed,
    composite_run_identity,
    preflight_composite_inputs,
    run_composite_detector,
)
from quantsage_discovery.research.detectors.composite_schemas import (
    COMPOSITE_DECISION_SCHEMA,
    COMPOSITE_EPISODE_SCHEMA,
    COMPOSITE_EVIDENCE_SCHEMA,
    COMPOSITE_TRIGGER_SCHEMA,
)
from quantsage_discovery.research.detectors.regimes import REGIME_STATE_SCHEMA
from quantsage_discovery.research.detectors.runtime import run_event_detector
from tests.detector_fixtures import (
    INSTRUMENT,
    SESSION,
    SESSION_START,
    event_config,
    make_detector_source,
)

ROOT = Path(__file__).resolve().parents[1]
RULES = ROOT / "configs/research/treasury_2025_q1/events/composite_rules.v2.uncalibrated.json"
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


def _rows(*, signal: bool = True) -> list[dict]:
    rows = []
    for second in range(10):
        at = SESSION_START + timedelta(seconds=second)
        rows.append({
            "event_time": at,
            "available_time": at,
            "value": (
                0.6
                if signal and second >= 0
                else 0.0
            ),
        })
    return rows


def _fixture(tmp_path, *, signal: bool = True):
    rows = _rows(signal=signal)
    fixture = make_detector_source(
        tmp_path / "source",
        rows=rows,
        item_ids=ITEMS,
        scope_end=rows[-1]["event_time"] + timedelta(seconds=1),
    )
    base = run_event_detector(
        fixture.registry,
        event_config(fixture, min_obs=2),
        score_batch_rows=2,
    )
    return fixture, base


def _config(
    fixture,
    base_run_id: str,
    *,
    rules: tuple[str, ...] = ("directional_pressure",),
    batch_rows: int = 2,
) -> dict:
    end = SESSION_START + timedelta(seconds=10)
    return {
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
            "base_detector_run_refs": [base_run_id],
            "item_outputs": {},
            "split_ref": fixture.split_ref,
            "scope": {
                "instruments": [INSTRUMENT],
                "start": SESSION_START.isoformat(),
                "end": end.isoformat(),
                "session_filter": [SESSION],
            },
            "enabled_rule_types": list(rules),
            "availability_mode": "research_only",
            "unknown_availability_policy": "event_time_replay",
            "missing_dependencies": "error",
            "resource_budget": {
                "max_batch_rows": batch_rows,
                "max_grids_per_partition": 100,
            },
            "step7_annotation": {
                "enabled": False,
                "regime_run_refs": [],
                "max_state_age": None,
                "state_mapping": None,
            },
        }
    }


def _table(result: dict, alias: str):
    return pq.read_table(artifact_path(result["artifacts"][alias]["uri"]))


def test_runtime_reads_serialized_feature_and_base_event_artifacts(tmp_path) -> None:
    fixture, base = _fixture(tmp_path)
    config = _config(fixture, base["run_id"])
    prepared = preflight_composite_inputs(fixture.registry, config)
    assert prepared.base_detectors[0].run_id == base["run_id"]
    assert prepared.base_identity_hash.startswith("sha256:")
    identity = composite_run_identity(prepared)
    assert identity["run_id"].startswith("run_composite_")
    assert identity["task_kind"] == "composite"
    result = run_composite_detector(fixture.registry, config)
    assert result["run_id"] == identity["run_id"]

    assert result["status"] == "COMPLETE"
    assert _table(result, "decisions").schema.equals(
        COMPOSITE_DECISION_SCHEMA, check_metadata=False,
    )
    assert _table(result, "triggers").schema.equals(
        COMPOSITE_TRIGGER_SCHEMA, check_metadata=False,
    )
    assert _table(result, "episodes").schema.equals(
        COMPOSITE_EPISODE_SCHEMA, check_metadata=False,
    )
    assert _table(result, "evidence").schema.equals(
        COMPOSITE_EVIDENCE_SCHEMA, check_metadata=False,
    )
    triggers = _table(result, "triggers").to_pylist()
    assert len(triggers) == 1
    assert triggers[0]["rule_type"] == "directional_pressure"
    assert triggers[0]["direction"] == "buy"
    assert triggers[0]["confirmed_time"] == SESSION_START + timedelta(seconds=3)
    assert triggers[0]["available_time"] is None
    assert "availability_unverified" in triggers[0]["quality_flags"]
    episodes = _table(result, "episodes").to_pylist()
    assert len(episodes) == 1
    assert episodes[0]["event_id"] == triggers[0]["event_id"]
    assert episodes[0]["end_reason"] == "scope_end"
    assert episodes[0]["right_censored"] is True

    cached = run_composite_detector(fixture.registry, config)
    assert cached["cached"] is True
    assert cached["run_id"] == result["run_id"]
    manifest = json.loads(
        artifact_path(result["artifacts"]["manifest"]["uri"]).read_text(encoding="utf-8")
    )
    assert manifest["rules_hash"] == config["composite_engine"]["rules_ref"]["content_hash"]
    assert manifest["base_detectors"][0]["run_id"] == base["run_id"]
    assert manifest["quality_flags"]


def test_no_signal_emits_schema_valid_empty_event_tables(tmp_path) -> None:
    fixture, base = _fixture(tmp_path, signal=False)
    result = run_composite_detector(
        fixture.registry,
        _config(fixture, base["run_id"]),
    )
    assert _table(result, "decisions").num_rows > 0
    assert _table(result, "triggers").num_rows == 0
    assert _table(result, "episodes").num_rows == 0
    assert _table(result, "evidence").num_rows == 0
    assert _table(result, "episodes").schema.equals(
        COMPOSITE_EPISODE_SCHEMA, check_metadata=False,
    )


def test_all_invalid_raw_values_emit_unavailable_decisions_and_empty_events(
    tmp_path,
) -> None:
    rows = _rows()
    for row in rows:
        row["value"] = None
    fixture = make_detector_source(
        tmp_path / "all-invalid",
        rows=rows,
        item_ids=ITEMS,
        scope_end=rows[-1]["event_time"] + timedelta(seconds=1),
    )
    base = run_event_detector(
        fixture.registry,
        event_config(fixture, min_obs=2),
        score_batch_rows=2,
    )
    result = run_composite_detector(
        fixture.registry,
        _config(fixture, base["run_id"]),
    )
    decisions = _table(result, "decisions").to_pylist()
    assert decisions
    assert {row["predicate"] for row in decisions} == {"UNAVAILABLE"}
    assert _table(result, "triggers").num_rows == 0
    assert _table(result, "episodes").num_rows == 0
    assert _table(result, "evidence").num_rows == 0
    assert _table(result, "decisions").schema.equals(
        COMPOSITE_DECISION_SCHEMA, check_metadata=False,
    )


def test_grid_budget_exhaustion_fails_explicitly_without_partial_complete(
    tmp_path,
) -> None:
    fixture, base = _fixture(tmp_path)
    config = _config(fixture, base["run_id"])
    config["composite_engine"]["resource_budget"][
        "max_grids_per_partition"
    ] = 1
    with pytest.raises(
        CompositeResourceError,
        match="partition grids exceed max_grids_per_partition",
    ):
        run_composite_detector(fixture.registry, config)
    run = fixture.registry.get_run(
        composite_run_identity(
            preflight_composite_inputs(fixture.registry, config)
        )["run_id"]
    )
    assert run is None or run["status"] != "COMPLETE"


def test_missing_required_base_detector_item_fails_preflight(tmp_path) -> None:
    rows = _rows()
    fixture = make_detector_source(
        tmp_path / "missing",
        rows=rows,
        item_ids=ITEMS,
        scope_end=rows[-1]["event_time"] + timedelta(seconds=1),
    )
    base = run_event_detector(
        fixture.registry,
        event_config(
            fixture,
            min_obs=2,
            items=[{
                "item_id": "price_move_fast",
                "direction": "two_sided",
                "detectors": ["robust_z", "cusum"],
            }],
        ),
    )
    with pytest.raises(CompositeDependencyError, match="missing required items"):
        preflight_composite_inputs(
            fixture.registry,
            _config(
                fixture,
                base["run_id"],
                rules=("liquidity_contraction",),
            ),
        )


def test_missing_optional_background_context_does_not_block_preflight(tmp_path) -> None:
    fixture, base = _fixture(tmp_path)
    config = _config(
        fixture,
        base["run_id"],
        rules=(
            "directional_pressure",
            "liquidity_contraction",
            "price_impact",
            "pressure_price_divergence_proxy",
            "visible_liquidity_recovery_proxy",
            "activity_change",
            "cross_scale_divergence",
        ),
    )
    prepared = preflight_composite_inputs(fixture.registry, config)
    assert "price_dispersion" not in prepared.raw_inputs.selected_items
    assert "activity_structure" not in prepared.raw_inputs.selected_items


def test_split_without_read_ranges_is_rejected(tmp_path) -> None:
    fixture, base = _fixture(tmp_path)
    split_path = tmp_path / "split-no-ranges.json"
    split_document = {
        "schema_version": "split_manifest_v1",
        "split_id": fixture.split_ref["split_id"],
        "read_ranges": [],
    }
    split_data = (
        json.dumps(split_document, sort_keys=True, separators=(",", ":")) + "\n"
    ).encode()
    split_path.write_bytes(split_data)
    config = _config(fixture, base["run_id"])
    config["composite_engine"]["split_ref"] = {
        "uri": split_path.resolve().as_uri(),
        "content_hash": "sha256:" + hashlib.sha256(split_data).hexdigest(),
        "split_id": fixture.split_ref["split_id"],
    }
    with pytest.raises(CompositeDependencyError, match="read_ranges"):
        preflight_composite_inputs(fixture.registry, config)


def test_base_detector_feeds_advance_between_composite_grids(tmp_path) -> None:
    rows = []
    for second, value in enumerate([0.0, 0.0, 0.0, 0.0, 10.0, 10.0, 0.0, 0.0, 0.0, 0.0]):
        at = SESSION_START + timedelta(seconds=second)
        rows.append({
            "event_time": at,
            "available_time": at,
            "value": value,
        })
    fixture = make_detector_source(
        tmp_path / "base-feed",
        rows=rows,
        item_ids=ITEMS,
        scope_end=rows[-1]["event_time"] + timedelta(seconds=1),
    )
    base = run_event_detector(
        fixture.registry,
        event_config(fixture, min_obs=2, baseline_window="5s"),
    )
    result = run_composite_detector(
        fixture.registry,
        _config(fixture, base["run_id"], rules=("price_impact",)),
    )
    triggers = _table(result, "triggers").to_pylist()
    assert any(
        row["rule_type"] == "price_impact"
        and row["subtype"] == "discrete_change"
        and row["direction"] == "buy"
        for row in triggers
    )


def test_fragment_checkpoint_resumes_without_duplicate_rows(tmp_path) -> None:
    fixture, base = _fixture(tmp_path)
    config = _config(fixture, base["run_id"], batch_rows=1)

    def stop_after_checkpoint(label, _details):
        if label == "after_fragment_checkpoint":
            raise RuntimeError("simulated composite crash")

    with pytest.raises(RuntimeError, match="simulated composite crash"):
        run_composite_detector(
            fixture.registry,
            config,
            fault_hook=stop_after_checkpoint,
        )
    recovered = run_composite_detector(fixture.registry, config)
    assert recovered["status"] == "COMPLETE"
    triggers = _table(recovered, "triggers").to_pylist()
    assert len(triggers) == 1
    decisions = _table(recovered, "decisions").to_pylist()
    assert len(decisions) == len({row["decision_id"] for row in decisions})
    episodes = _table(recovered, "episodes").to_pylist()
    assert len(episodes) == len({row["event_id"] for row in episodes})


def test_batch_size_does_not_change_logical_tables_or_ids(tmp_path) -> None:
    first_fixture, first_base = _fixture(tmp_path / "first")
    second_fixture, second_base = _fixture(tmp_path / "second")
    first = run_composite_detector(
        first_fixture.registry,
        _config(first_fixture, first_base["run_id"], batch_rows=1),
    )
    second = run_composite_detector(
        second_fixture.registry,
        _config(second_fixture, second_base["run_id"], batch_rows=4),
    )
    for alias in ("decisions", "triggers", "episodes", "evidence"):
        assert _table(first, alias).equals(
            _table(second, alias), check_metadata=False,
        )
    assert first["manifest"]["base_identity_hash"] == second["manifest"]["base_identity_hash"]
    assert first["run_id"] != second["run_id"]


def test_published_bundle_recovers_after_database_commit_fault(tmp_path) -> None:
    fixture, base = _fixture(tmp_path)
    config = _config(fixture, base["run_id"])

    def stop_after_publish(label, _details):
        if label == "after_publish_before_db_commit":
            raise RuntimeError("simulated post-publish crash")

    with pytest.raises(RuntimeError, match="post-publish crash"):
        run_composite_detector(
            fixture.registry,
            config,
            fault_hook=stop_after_publish,
        )
    recovered = run_composite_detector(fixture.registry, config)
    assert recovered["status"] == "COMPLETE"
    assert recovered["recovered"] is True
    assert _table(recovered, "triggers").num_rows == 1


def test_step7_asof_does_not_use_late_or_future_state(tmp_path) -> None:
    state_path = tmp_path / "states.parquet"
    rows = [
        {
            "event_time": SESSION_START,
            "available_time": SESSION_START,
            "instrument_id": INSTRUMENT,
            "trade_date": "2026-01-05",
            "session_id": SESSION,
            "detected_time": SESSION_START,
            "model_ref": "model-a",
            "raw_state": "1",
            "confirmed_state": "1",
            "filtered_probabilities": [0.8, 0.2],
            "observed_duration_seconds": 3.0,
            "status": "VALID",
            "quality_flags": [],
            "input_result_ids": [],
            "degraded": False,
        },
        {
            "event_time": SESSION_START + timedelta(seconds=2),
            "available_time": SESSION_START + timedelta(seconds=8),
            "instrument_id": INSTRUMENT,
            "trade_date": "2026-01-05",
            "session_id": SESSION,
            "detected_time": SESSION_START + timedelta(seconds=8),
            "model_ref": "model-b",
            "raw_state": "2",
            "confirmed_state": "2",
            "filtered_probabilities": [0.1, 0.9],
            "observed_duration_seconds": 1.0,
            "status": "VALID",
            "quality_flags": [],
            "input_result_ids": [],
            "degraded": False,
        },
        {
            "event_time": SESSION_START + timedelta(seconds=20),
            "available_time": SESSION_START + timedelta(seconds=20),
            "instrument_id": INSTRUMENT,
            "trade_date": "2026-01-05",
            "session_id": SESSION,
            "detected_time": SESSION_START + timedelta(seconds=20),
            "model_ref": "model-c",
            "raw_state": "3",
            "confirmed_state": "3",
            "filtered_probabilities": [0.2, 0.8],
            "observed_duration_seconds": 1.0,
            "status": "VALID",
            "quality_flags": [],
            "input_result_ids": [],
            "degraded": False,
        },
    ]
    table = pa.Table.from_pylist(rows, schema=REGIME_STATE_SCHEMA)
    pq.write_table(table, state_path)
    ref = ArtifactRef(
        artifact_id="art_" + "a" * 64,
        artifact_type="regime_state_table",
        schema_version="regime_state_table_v1",
        uri=state_path.resolve().as_uri(),
        content_hash="sha256:" + "a" * 64,
        manifest_uri=None,
        row_count=3,
    )
    bundle = FrozenStep7(
        run_id="run_regime_fixture",
        stage_run_id="stage_regime_fixture",
        manifest_ref=ref,
        state_ref=ref,
        identity_hash="sha256:" + "b" * 64,
    )
    group = _PartitionGroup(
        instrument_id=INSTRUMENT,
        trade_date="2026-01-05",
        session_id=SESSION,
        authorized_start=SESSION_START,
        authorized_end=SESSION_START + timedelta(minutes=1),
        replay_start=SESSION_START,
        scope_start=SESSION_START,
        scope_end=SESSION_START + timedelta(minutes=1),
        results={},
    )
    feed = _Step7Feed(
        group,
        (bundle,),
        max_age=timedelta(seconds=10),
        state_mapping={"1": "up", "2": "down"},
    )
    at_three = feed.at(SESSION_START + timedelta(seconds=3))
    assert at_three is not None
    assert at_three.confirmed_state_id == 1
    assert at_three.state_name == "up"
    at_nine = feed.at(SESSION_START + timedelta(seconds=9))
    assert at_nine is not None
    assert at_nine.confirmed_state_id == 2
    assert at_nine.state_name == "down"
    assert feed.at(SESSION_START + timedelta(seconds=19)) is None
