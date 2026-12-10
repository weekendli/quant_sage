"""Step 06 acceptance tests over serialized FeatureResult/audit fixtures."""

from __future__ import annotations

import hashlib
import json
from datetime import timedelta

import pyarrow.parquet as pq
import pytest

from quantsage_discovery.core.artifacts import artifact_path
from quantsage_discovery.research.detectors.common import (
    iter_audit_quality_events,
    load_registry_inputs,
    normalize_duration,
)
from quantsage_discovery.research.detectors.events import (
    DETECTOR_SCORE_SCHEMA,
    EVENT_EPISODE_SCHEMA,
    EVENT_TRIGGER_SCHEMA,
    EventRunContext,
    EventSeriesProcessor,
    canonical_hash,
    event_identity,
    resolve_event_config,
)
from quantsage_discovery.research.detectors.runtime import run_event_detector
from tests.detector_fixtures import (
    INSTRUMENT,
    SESSION,
    SESSION_START,
    TRADE_DATE,
    event_config,
    make_detector_source,
)


def _rows(values: list[float | None], *, delayed: dict[int, int] | None = None):
    delayed = delayed or {}
    rows = []
    for second, value in enumerate(values):
        event_time = SESSION_START + timedelta(seconds=second)
        rows.append({
            "event_time": event_time,
            "available_time": event_time + timedelta(seconds=delayed.get(second, 0)),
            "value": value,
        })
    return rows


def _audit(rows, gaps: dict[int, dict] | None = None, *, with_availability=False):
    gaps = gaps or {}
    output = []
    for second, row in enumerate(rows):
        gap = gaps.get(second, {})
        output.append({
            "event_time": row["event_time"],
            "available_time": (
                gap.get("available_time", row["event_time"])
                if with_availability
                else row.get("available_time")
            ),
            "is_valid": gap.get("is_valid", True),
            "invalid_reason": gap.get("invalid_reason"),
            "source_gap_event_ids": gap.get("source_gap_event_ids", []),
            "source_gap_evidence_record_ids": gap.get(
                "source_gap_evidence_record_ids", []
            ),
            "warning_flags": gap.get("warning_flags", []),
        })
    return output


def _processor(
    tmp_path,
    values,
    *,
    delayed=None,
    gaps=None,
    with_availability=False,
    min_obs=3,
    window="5s",
    max_age="2s",
    direction="two_sided",
    detectors=("robust_z", "cusum"),
    tail_seconds=0,
):
    rows = _rows(values, delayed=delayed)
    audit_rows = _audit(rows, gaps, with_availability=with_availability)
    fixture = make_detector_source(
        tmp_path / "source",
        rows=rows,
        audit_rows=audit_rows,
        audit_with_availability=with_availability,
        scope_end=rows[-1]["event_time"] + timedelta(seconds=1 + tail_seconds),
    )
    raw = event_config(
        fixture,
        min_obs=min_obs,
        baseline_window=window,
        max_age=max_age,
        items=[{
            "item_id": "signal",
            "direction": direction,
            "detectors": list(detectors),
        }],
    )
    config = resolve_event_config(raw)
    inputs = load_registry_inputs(
        fixture.registry,
        feature_set_ref=config["feature_set_ref"],
        input_run_refs=config["input_run_refs"],
        items=config["items"],
        split_ref=config["split_ref"],
    )
    selected = inputs.results[0]
    context = EventRunContext(
        instrument_id=INSTRUMENT,
        trade_date=TRADE_DATE,
        session_id=SESSION,
        session_start=SESSION_START,
        authorized_start=SESSION_START,
        scope_start=rows[0]["event_time"],
        scope_end=rows[-1]["event_time"] + timedelta(seconds=1 + tail_seconds),
        unknown_availability=not inputs.audit_availability_known,
        base_quality_flags=inputs.quality_flags,
    )
    processor = EventSeriesProcessor(
        config=config,
        selection=selected,
        direction=direction,
        enabled_detectors=list(detectors),
        context=context,
        run_identity_hash=canonical_hash(event_identity(config, inputs)),
    )
    return fixture, config, selected, processor, rows, audit_rows


def test_defaults_and_strict_config_hash(tmp_path) -> None:
    rows = _rows([1.0, 1.0, 1.0, 1.0])
    fixture = make_detector_source(
        tmp_path,
        rows=rows,
        audit_rows=_audit(rows),
    )
    raw = event_config(fixture)
    config = resolve_event_config(raw)
    assert config["sampling"]["interval"] == "1000000000ns"
    assert config["robust_z"]["baseline_window"] == "5000000000ns"
    assert config["robust_z"]["min_obs"] == 3
    assert config["robust_z"]["event_threshold"] == 3.0
    assert config["robust_z"]["strong_event_threshold"] == 4.0
    assert config["cusum"]["k"] == 0.5
    assert config["cusum"]["h"] == 5.0
    assert normalize_duration(config["cusum"]["reset_duration"], "reset").total_seconds() == 3
    default_raw = event_config(fixture)
    default_raw["event_engine"].pop("robust_z")
    default_raw["event_engine"].pop("cusum")
    defaults = resolve_event_config(default_raw)
    assert defaults["robust_z"]["baseline_window"] == "300000000000ns"
    assert defaults["robust_z"]["min_obs"] == 100
    assert defaults["cusum"]["k"] == 0.5
    assert defaults["cusum"]["h"] == 5.0
    first = canonical_hash(config)
    raw["event_engine"]["items"][0]["direction"] = "upper"
    assert canonical_hash(resolve_event_config(raw)) != first
    invalid = event_config(fixture)
    invalid["event_engine"]["sampling"]["interval"] = "0s"
    with pytest.raises(Exception, match="positive duration|positive"):
        resolve_event_config(invalid)
    unknown = event_config(fixture)
    unknown["event_engine"]["extra"] = True
    with pytest.raises(Exception, match="unknown fields"):
        resolve_event_config(unknown)


def test_robust_z_uses_prior_even_median_and_threshold_equality(tmp_path) -> None:
    # Prior MAD=1.0 and median=2.0 give Z=(5-2)/1.4826; this crosses neither
    # threshold. The next point equals exactly Z=3 by construction.
    _, _, selected, processor, rows, _ = _processor(
        tmp_path,
        [1.0, 2.0, 1.0, 2.0, 1.0, 2.0, 6.446556],
        min_obs=6,
        window="6s",
        detectors=("robust_z",),
    )
    scores = list(processor.process(rows, iter_audit_quality_events(selected.audit_ref)))
    target = scores[-1]
    assert target["baseline_median"] == pytest.approx(1.5)
    assert target["baseline_mad"] == pytest.approx(0.5)
    expected_z = (6.446556 - 1.5) / (1.4826 * 0.5)
    assert target["robust_z"] == pytest.approx(expected_z)
    assert (target["point_flag"] is True) == (expected_z >= 3)


def test_cusum_moderate_shift_recovery_and_no_repeated_episode(tmp_path) -> None:
    values = [0.0, 1.0, -1.0] * 4 + [4.0] * 4 + [0.2] * 20
    _, _, selected, processor, rows, _ = _processor(
        tmp_path,
        values,
        min_obs=4,
        window="8s",
        detectors=("cusum",),
    )
    scores = list(processor.process(rows, iter_audit_quality_events(selected.audit_ref)))
    triggers, episodes = processor.finalize()
    assert len([row for row in triggers if row["event_type"] == "PERSISTENT_SHIFT"]) == 1
    changed = [row for row in scores if row["event_state"] == "PERSISTENT_SHIFT"]
    assert changed
    assert all(row["point_flag"] is None for row in scores)
    expected_positive = 0.0
    for row in scores[12:15]:
        expected_positive = max(0.0, expected_positive + row["robust_z"] - 0.5)
        assert row["cusum_positive"] == pytest.approx(expected_positive)
    completed = [row for row in episodes if row["end_reason"] == "recovered"]
    assert len(completed) == 1
    assert completed[0]["duration_ms"] == 10_000


def test_mad_zero_discrete_direction_and_cusum_suspension(tmp_path) -> None:
    _, _, selected, processor, rows, _ = _processor(
        tmp_path,
        [1.0, 1.0, 1.0, 1.0, 2.0, 1.0],
        min_obs=3,
        detectors=("robust_z", "cusum"),
        direction="upper",
    )
    scores = list(processor.process(rows, iter_audit_quality_events(selected.audit_ref)))
    discrete = next(row for row in scores if row["status"] == "DISCRETE_CHANGE")
    assert discrete["robust_z"] is None
    assert discrete["point_flag"] is None
    assert discrete["strong_event_flag"] is None
    assert discrete["discrete_change_flag"] is True
    assert discrete["event_state"] is None
    assert discrete["trigger_direction"] == "upper"
    triggers, episodes = processor.finalize()
    assert {row["event_type"] for row in triggers} == {"DISCRETE_CHANGE"}
    assert {row["event_type"] for row in episodes} == {"DISCRETE_CHANGE"}


def test_known_audit_availability_blocks_same_time_and_bridge_gap_only_when_known(tmp_path) -> None:
    values = [1.0, 1.1, 1.2, 1.3, 1.4, 1.5, 1.6]
    delayed = {3: 5}
    gaps = {
        2: {
            "is_valid": False,
            "invalid_reason": "KNOWN_SOURCE_GAP",
            "available_time": SESSION_START + timedelta(seconds=5),
            "source_gap_event_ids": ["gap-2"],
            "source_gap_evidence_record_ids": ["record-gap-2"],
        },
        3: {
            "is_valid": False,
            "invalid_reason": "KNOWN_SOURCE_GAP",
            "available_time": SESSION_START + timedelta(seconds=2),
            "source_gap_event_ids": ["gap-3"],
            "source_gap_evidence_record_ids": ["record-gap-3"],
        },
    }
    _, _, selected, processor, rows, _ = _processor(
        tmp_path,
        values,
        delayed=delayed,
        gaps=gaps,
        with_availability=True,
        min_obs=2,
        detectors=("robust_z",),
    )
    scores = list(processor.process(rows, iter_audit_quality_events(selected.audit_ref)))
    # Gap at t=2 becomes known only at t=5 and therefore cannot invalidate t=2.
    assert scores[2]["status"] != "KNOWN_SOURCE_GAP"
    # Gap at t=3 is known at t=2. The delayed t=3 value is unavailable, so the
    # bridge from matched t=2 to grid t=3 is blocked.
    assert scores[3]["status"] == "KNOWN_SOURCE_GAP"


def test_unknown_audit_marks_null_detected_and_research_flags(tmp_path) -> None:
    _, _, selected, processor, rows, _ = _processor(
        tmp_path,
        [1.0, 2.0, 3.0, 4.0, 8.0],
        min_obs=3,
        detectors=("robust_z",),
    )
    scores = list(processor.process(rows, iter_audit_quality_events(selected.audit_ref)))
    assert all(row["detected_time"] is None for row in scores)
    assert all(
        {"research_only", "availability_unverified", "event_time_replayed"}
        <= set(row["quality_flags"])
        for row in scores
    )


def test_missing_selected_result_fails_without_computing_upstream(tmp_path) -> None:
    rows = _rows([1.0, 1.1, 1.2])
    fixture = make_detector_source(
        tmp_path,
        rows=rows,
        audit_rows=_audit(rows),
        scope_end=rows[-1]["event_time"] + timedelta(seconds=1),
    )
    raw = event_config(
        fixture,
        items=[{
            "item_id": "unselected",
            "direction": "two_sided",
            "detectors": ["robust_z"],
        }],
    )
    with pytest.raises(Exception, match="selected FeatureResult is missing"):
        run_event_detector(fixture.registry, raw)
    assert [
        result["result_id"] for result in fixture.registry.list_feature_results()
    ] == ["result_input_0"]


def test_scope_prefix_is_fully_replayed_and_episode_is_left_truncated(tmp_path) -> None:
    values = [1.0, 1.0, 1.0, 1.0, 10.0, 10.0, 1.0, 1.0]
    _, config, selected, long_processor, rows, _ = _processor(
        tmp_path,
        values,
        min_obs=3,
        detectors=("robust_z",),
    )
    long_scores = list(
        long_processor.process(rows, iter_audit_quality_events(selected.audit_ref))
    )
    _, long_episodes = long_processor.finalize()
    overlap_start = rows[5]["event_time"]
    short_context = EventRunContext(
        instrument_id=INSTRUMENT,
        trade_date=TRADE_DATE,
        session_id=SESSION,
        session_start=SESSION_START,
        authorized_start=SESSION_START,
        scope_start=overlap_start,
        scope_end=long_processor.context.scope_end,
        unknown_availability=long_processor.context.unknown_availability,
        base_quality_flags=long_processor.context.base_quality_flags,
    )
    short_processor = EventSeriesProcessor(
        config=config,
        selection=selected,
        direction="two_sided",
        enabled_detectors=["robust_z"],
        context=short_context,
        run_identity_hash=long_processor.identity_hash,
    )
    short_scores = list(
        short_processor.process(rows, iter_audit_quality_events(selected.audit_ref))
    )
    short_trigger, short_episodes = short_processor.finalize()
    by_time = {row["event_time"]: row for row in long_scores}
    for row in short_scores:
        assert row["event_state"] == by_time[row["event_time"]]["event_state"]
        assert row["robust_z"] == by_time[row["event_time"]]["robust_z"]
    assert all(row["trigger_time"] >= overlap_start for row in short_trigger)
    assert len(short_episodes) == 1
    assert short_episodes[0]["episode_id"] == long_episodes[0]["episode_id"]
    assert short_episodes[0]["left_truncated"] is True
    assert short_episodes[0]["new_start_in_scope"] is False
    evidence = json.loads(short_episodes[0]["boundary_evidence_json"])
    assert evidence["input_result_id"] == selected.result["result_id"]


def test_chunk_boundaries_do_not_reset_and_runtime_is_idempotent(tmp_path) -> None:
    rows = _rows([1.0, 1.1, 1.2, 1.3, 1.4, 1.5, 2.0, 1.5, 1.4])
    fixture = make_detector_source(
        tmp_path / "source",
        rows=rows,
        audit_rows=_audit(rows),
        scope_end=rows[-1]["event_time"] + timedelta(seconds=1),
    )
    raw = event_config(fixture, min_obs=2)
    first = run_event_detector(fixture.registry, raw, score_batch_rows=2)
    second = run_event_detector(fixture.registry, raw, score_batch_rows=2)
    assert first["run_id"] == second["run_id"]
    assert second["cached"] is True
    scores = pq.read_table(artifact_path(first["artifacts"]["scores"]["uri"]))
    assert scores.schema.equals(DETECTOR_SCORE_SCHEMA, check_metadata=False)
    assert scores.num_rows == len(rows)
    assert scores["detected_time"].null_count == scores.num_rows
    trigger_path = artifact_path(first["artifacts"]["triggers"]["uri"])
    episode_path = artifact_path(first["artifacts"]["episodes"]["uri"])
    assert pq.read_schema(trigger_path).equals(EVENT_TRIGGER_SCHEMA, check_metadata=False)
    assert pq.read_schema(episode_path).equals(EVENT_EPISODE_SCHEMA, check_metadata=False)
    manifest = json.loads(
        artifact_path(first["artifacts"]["manifest"]["uri"]).read_text(encoding="utf-8")
    )
    assert manifest["selected_items"] == ["signal"]
    assert manifest["unselected_items"] == ["unselected"]
    assert manifest["input_results"][0]["value_hash"].startswith("sha256:")
    assert manifest["input_results"][0]["audit_hash"].startswith("sha256:")


def test_future_value_change_does_not_change_frozen_prefix(tmp_path) -> None:
    prefix = [1.0, 1.1, 1.2, 1.3, 1.4, 1.5, 2.0]
    rows_a = _rows(prefix + [0.1, 0.2])
    rows_b = _rows(prefix + [100.0, -100.0])
    fixture_a = make_detector_source(
        tmp_path / "a",
        rows=rows_a,
        audit_rows=_audit(rows_a),
        scope_end=rows_a[-1]["event_time"] + timedelta(seconds=1),
    )
    fixture_b = make_detector_source(
        tmp_path / "b",
        rows=rows_b,
        audit_rows=_audit(rows_b),
        scope_end=rows_b[-1]["event_time"] + timedelta(seconds=1),
    )
    config_a = event_config(fixture_a, min_obs=2)
    config_b = event_config(fixture_b, min_obs=2)
    inputs_a = fixture_a.resolve()
    inputs_b = fixture_b.resolve()
    proc_a = EventSeriesProcessor(
        config=resolve_event_config(config_a),
        selection=inputs_a.results[0],
        direction="two_sided",
        enabled_detectors=["robust_z", "cusum"],
        context=EventRunContext(
            INSTRUMENT, TRADE_DATE, SESSION, SESSION_START, SESSION_START,
            rows_a[0]["event_time"], rows_a[-1]["event_time"] + timedelta(seconds=1),
            not inputs_a.audit_availability_known, inputs_a.quality_flags,
        ),
        run_identity_hash="sha256:" + "a" * 64,
    )
    proc_b = EventSeriesProcessor(
        config=resolve_event_config(config_b),
        selection=inputs_b.results[0],
        direction="two_sided",
        enabled_detectors=["robust_z", "cusum"],
        context=EventRunContext(
            INSTRUMENT, TRADE_DATE, SESSION, SESSION_START, SESSION_START,
            rows_b[0]["event_time"], rows_b[-1]["event_time"] + timedelta(seconds=1),
            not inputs_b.audit_availability_known, inputs_b.quality_flags,
        ),
        run_identity_hash="sha256:" + "a" * 64,
    )
    scores_a = list(
        proc_a.process(
            rows_a, iter_audit_quality_events(inputs_a.results[0].audit_ref)
        )
    )
    scores_b = list(
        proc_b.process(
            rows_b, iter_audit_quality_events(inputs_b.results[0].audit_ref)
        )
    )
    for left, right in zip(scores_a[:7], scores_b[:7], strict=True):
        assert left["event_time"] == right["event_time"]
        assert left["robust_z"] == right["robust_z"]
        assert left["event_state"] == right["event_state"]


def test_strong_structural_event_and_direction_filters(tmp_path) -> None:
    values = [0.0, 1.0, -1.0] * 4 + [10.0, 10.0, 10.0]
    _, _, selected, processor, rows, _ = _processor(
        tmp_path,
        values,
        min_obs=4,
        detectors=("robust_z", "cusum"),
        direction="upper",
    )
    scores = list(processor.process(rows, iter_audit_quality_events(selected.audit_ref)))
    first_shift = next(
        row for row in scores if row["event_time"] == rows[12]["event_time"]
    )
    assert first_shift["point_flag"] is True
    assert first_shift["strong_event_flag"] is True
    assert first_shift["event_state"] == "STRONG_STRUCTURAL_EVENT"

    _, _, selected, processor, rows, _ = _processor(
        tmp_path / "lower",
        [-value for value in values],
        min_obs=4,
        detectors=("robust_z",),
        direction="upper",
    )
    scores = list(processor.process(rows, iter_audit_quality_events(selected.audit_ref)))
    assert all(row["point_flag"] is not True for row in scores)


def test_stale_and_invalid_points_do_not_fake_normal(tmp_path) -> None:
    values = [1.0, 1.1, 1.2, None, 1.4, 1.5, 1.6]
    _, _, selected, processor, rows, _ = _processor(
        tmp_path,
        values,
        min_obs=2,
        max_age="1s",
        detectors=("robust_z",),
        tail_seconds=2,
    )
    scores = list(processor.process(rows, iter_audit_quality_events(selected.audit_ref)))
    assert scores[3]["status"] == "INVALID_INPUT"
    assert scores[3]["event_state"] is None
    assert scores[-1]["status"] == "INVALID_STALE"
    assert scores[-1]["event_state"] is None


def test_no_signal_has_schema_valid_empty_event_tables(tmp_path) -> None:
    rows = _rows([1.0] * 12)
    fixture = make_detector_source(
        tmp_path,
        rows=rows,
        audit_rows=_audit(rows),
        scope_end=rows[-1]["event_time"] + timedelta(seconds=1),
    )
    result = run_event_detector(
        fixture.registry,
        event_config(fixture, min_obs=3),
    )
    triggers = pq.read_table(artifact_path(result["artifacts"]["triggers"]["uri"]))
    episodes = pq.read_table(artifact_path(result["artifacts"]["episodes"]["uri"]))
    scores = pq.read_table(artifact_path(result["artifacts"]["scores"]["uri"]))
    assert triggers.num_rows == 0
    assert episodes.num_rows == 0
    assert scores["event_state"].to_pylist().count("NORMAL") > 0
    assert scores["status"].to_pylist().count("WARMUP") == 3


def test_changed_audit_snapshot_creates_new_version_and_preserves_old(tmp_path) -> None:
    rows = _rows([1.0, 1.1, 1.2, 1.3, 1.4, 1.5])
    first_fixture = make_detector_source(
        tmp_path / "first",
        rows=rows,
        audit_rows=_audit(rows),
        scope_end=rows[-1]["event_time"] + timedelta(seconds=1),
    )
    first = run_event_detector(first_fixture.registry, event_config(first_fixture, min_obs=2))
    first_score_path = artifact_path(first["artifacts"]["scores"]["uri"])
    first_hash = hashlib.sha256(first_score_path.read_bytes()).hexdigest()

    changed_audit = _audit(
        rows,
        {4: {
            "is_valid": False,
            "invalid_reason": "KNOWN_SOURCE_GAP",
            "source_gap_event_ids": ["new-gap"],
            "source_gap_evidence_record_ids": ["new-evidence"],
        }},
    )
    second_fixture = make_detector_source(
        tmp_path / "second",
        rows=rows,
        audit_rows=changed_audit,
        scope_end=rows[-1]["event_time"] + timedelta(seconds=1),
    )
    second = run_event_detector(second_fixture.registry, event_config(second_fixture, min_obs=2))
    assert first["run_id"] != second["run_id"]
    assert hashlib.sha256(first_score_path.read_bytes()).hexdigest() == first_hash
    second_scores = pq.read_table(artifact_path(second["artifacts"]["scores"]["uri"]))
    assert "KNOWN_SOURCE_GAP" in second_scores["status"].to_pylist()


def test_published_bundle_recovers_without_duplicate_publication(tmp_path) -> None:
    rows = _rows([1.0, 1.1, 1.2, 1.3, 4.0, 4.0])
    fixture = make_detector_source(
        tmp_path,
        rows=rows,
        audit_rows=_audit(rows),
        scope_end=rows[-1]["event_time"] + timedelta(seconds=1),
    )
    raw = event_config(fixture, min_obs=2)
    first = run_event_detector(fixture.registry, raw)
    stage_id = first["stage_run_id"]
    fixture.registry._call(
        lambda connection: connection.execute(
            "UPDATE stage_runs SET status='RUNNING',artifacts_json='{}' "
            "WHERE stage_run_id=?",
            (stage_id,),
        )
    )
    recovered = run_event_detector(fixture.registry, raw)
    assert recovered["recovered"] is True
    assert recovered["run_id"] == first["run_id"]
    assert recovered["artifacts"]["scores"]["content_hash"] == first["artifacts"]["scores"]["content_hash"]


def test_group_checkpoint_resume_matches_uninterrupted_run(tmp_path) -> None:
    rows = _rows([1.0, 1.1, 1.2, 1.3, 4.0, 4.0, 1.0])
    clean_fixture = make_detector_source(
        tmp_path / "clean",
        rows=rows,
        item_ids=("signal", "other"),
        audit_rows=_audit(rows),
        scope_end=rows[-1]["event_time"] + timedelta(seconds=1),
    )
    interrupted_fixture = make_detector_source(
        tmp_path / "interrupted",
        rows=rows,
        item_ids=("signal", "other"),
        audit_rows=_audit(rows),
        scope_end=rows[-1]["event_time"] + timedelta(seconds=1),
    )
    config = event_config(clean_fixture, min_obs=2)
    clean = run_event_detector(clean_fixture.registry, config)

    def stop_after_first_batch(phase, _context):
        if phase == "after_score_checkpoint":
            raise RuntimeError("simulated detector crash")

    with pytest.raises(RuntimeError, match="simulated"):
        run_event_detector(
            interrupted_fixture.registry,
            event_config(interrupted_fixture, min_obs=2),
            score_batch_rows=2,
            fault_hook=stop_after_first_batch,
        )
    recovered = run_event_detector(
        interrupted_fixture.registry,
        event_config(interrupted_fixture, min_obs=2),
        score_batch_rows=2,
    )
    assert recovered["run_id"] == clean["run_id"]
    for alias in ("scores", "triggers", "episodes"):
        clean_table = pq.read_table(artifact_path(clean["artifacts"][alias]["uri"]))
        recovered_table = pq.read_table(
            artifact_path(recovered["artifacts"][alias]["uri"])
        )
        assert recovered_table.equals(clean_table)
