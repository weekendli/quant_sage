"""Step 07 acceptance tests over serialized multi-day FeatureResults."""

from __future__ import annotations

import json
from bisect import bisect_right
from datetime import UTC, datetime, timedelta

import numpy as np
import pyarrow.parquet as pq
import pytest

from quantsage_discovery.core.artifacts import artifact_path
from quantsage_discovery.research.detectors.regime_runtime import run_regime_detector
from quantsage_discovery.research.detectors.regimes import (
    REGIME_EPISODE_SCHEMA,
    REGIME_STATE_SCHEMA,
    REGIME_TRANSITION_SCHEMA,
    HMMModel,
    PCAModel,
    RegimePoint,
    RegimeProcessor,
    TradingDay,
    fit_gaussian_hmm,
    fit_pca,
    forward_filter,
    model_schedule_targets,
    resolve_regime_config,
    select_day_model,
)
from tests.regime_fixtures import INSTRUMENT, make_regime_source, regime_config


def _trading_days(count: int = 30) -> list[TradingDay]:
    start = datetime(2026, 1, 1, tzinfo=UTC)
    return [
        TradingDay((start + timedelta(days=index)).date().isoformat(), ())
        for index in range(count)
    ]


def _config_document(tmp_path):
    days = tuple(
        (datetime(2026, 1, 1, tzinfo=UTC) + timedelta(days=index)).date().isoformat()
        for index in range(5)
    )
    fixture = make_regime_source(
        tmp_path,
        trading_days=days,
        inference_date=days[-1],
    )
    return fixture, regime_config(fixture)


def test_versioned_defaults_and_strict_positive_period_fields(tmp_path) -> None:
    _, document = _config_document(tmp_path)
    for field in (
        "sampling",
        "normalization",
        "pca",
        "hmm",
        "transition_initialization",
        "transition_confirmation",
        "regime_confidence",
        "minimum_regime_duration",
        "quality",
    ):
        document["regime_engine"].pop(field)
    document["regime_engine"].pop("on_model_unavailable")
    document["regime_engine"]["training"] = {
        "minimum_history_trading_days": 20,
        "preferred_history_trading_days": 40,
        "walk_forward": True,
        "model_scope": "instrument",
    }
    config = resolve_regime_config(document)
    assert config["sampling"]["interval"] == "3000000000ns"
    assert config["normalization"]["baseline_window"] == "1800000000000ns"
    assert config["normalization"]["min_obs"] == 300
    assert config["hmm"]["n_states"] == 3
    assert config["hmm"]["n_init"] == 10
    assert config["training"]["refit_every_trading_days"] == 1
    assert config["training"]["inference_trading_days"] == 1
    assert config["on_model_unavailable"] == "skip_day"
    for field in ("refit_every_trading_days", "inference_trading_days"):
        for invalid in (0, -1, True, "2", 2.0):
            changed = json.loads(json.dumps(document))
            changed["regime_engine"]["training"][field] = invalid
            with pytest.raises(
                Exception,
                match="must be an integer|positive integer|integer|>= 1",
            ):
                resolve_regime_config(changed)
    for accepted in (2, 5):
        changed = json.loads(json.dumps(document))
        changed["regime_engine"]["training"]["refit_every_trading_days"] = accepted
        changed["regime_engine"]["training"]["inference_trading_days"] = accepted
        config = resolve_regime_config(changed)
        assert config["training"]["refit_every_trading_days"] == accepted
        assert config["training"]["inference_trading_days"] == accepted


def test_forward_filter_matches_hand_calculation_and_sums_to_one() -> None:
    model = HMMModel(
        start_probability=(0.5, 0.5),
        transition_matrix=((0.9, 0.1), (0.2, 0.8)),
        means=((0.0,), (2.0,)),
        variances=((1.0,), (1.0,)),
        log_likelihood=0.0,
        iterations=1,
        converged=True,
        init_index=0,
    )
    probabilities, _ = forward_filter(model, (0.2,), None)
    first = np.exp(-0.5 * 0.2**2)
    second = np.exp(-0.5 * (0.2 - 2.0) ** 2)
    expected = np.asarray([0.5 * first, 0.5 * second])
    expected /= expected.sum()
    assert probabilities == pytest.approx(tuple(expected))
    assert sum(probabilities) == pytest.approx(1.0)
    second_probability, _ = forward_filter(model, (2.2,), probabilities)
    prior = np.asarray(probabilities) @ np.asarray(model.transition_matrix)
    emission = np.exp(-0.5 * np.asarray([2.2**2, 0.2**2]))
    manual = prior * emission
    manual /= manual.sum()
    assert second_probability == pytest.approx(tuple(manual))


def test_hmm_multi_sequence_training_records_attempts_and_is_deterministic() -> None:
    sequences = [
        [(-2.0,), (-2.1,), (-1.9,), (-2.0,), (2.0,), (2.1,), (1.9,)],
        [(2.0,), (1.9,), (2.1,), (-2.0,), (-2.1,), (-1.9,)],
    ]
    first, attempts_first = fit_gaussian_hmm(
        sequences,
        n_states=2,
        n_init=3,
        max_iter=40,
        tolerance=1e-4,
        random_seed=42,
        min_covar=0.001,
        self_transition=0.95,
    )
    second, attempts_second = fit_gaussian_hmm(
        sequences,
        n_states=2,
        n_init=3,
        max_iter=40,
        tolerance=1e-4,
        random_seed=42,
        min_covar=0.001,
        self_transition=0.95,
    )
    assert first is not None
    assert attempts_first == attempts_second
    assert first.to_dict() == second.to_dict()
    assert len(attempts_first) == 3
    assert all(row["status"] in {"CONVERGED", "MAX_ITER", "FAILED"} for row in attempts_first)
    assert np.allclose(np.sum(first.transition_matrix, axis=1), 1.0)
    assert np.allclose(np.sum(first.start_probability), 1.0)


def test_pca_is_fit_on_training_vectors_and_reports_variance() -> None:
    rng = np.random.default_rng(42)
    latent = rng.normal(size=(200, 1))
    vectors = np.hstack([
        latent,
        latent * 0.5 + rng.normal(scale=0.01, size=(200, 1)),
        rng.normal(scale=0.1, size=(200, 1)),
    ])
    pca = fit_pca(
        vectors,
        feature_count=3,
        enabled_if_features_gt=2,
        variance_target=0.80,
        max_components=2,
    )
    assert pca.enabled
    assert len(pca.loadings or ()) <= 2
    assert pca.explained_variance_total >= 0.80
    assert pca.target_met
    unchanged = fit_pca(
        vectors[:, :2],
        feature_count=2,
        enabled_if_features_gt=2,
        variance_target=0.85,
        max_components=2,
    )
    assert not unchanged.enabled


def _all_models(targets):
    return {
        target["target_trade_date"]: {
            "status": "AVAILABLE",
            "reason": None,
        }
        for target in targets
    }


def test_scope_independent_rh_schedule_and_overlap_gap_rules() -> None:
    days = _trading_days()
    anchor = days[20].trade_date
    one = model_schedule_targets(
        days, anchor_trade_date=anchor, refit_every=1, inference_days=1
    )
    assert one[0]["target_trade_date"] == anchor
    selection = select_day_model(
        trade_date=days[20].trade_date,
        trading_days=days,
        targets=one,
        models=_all_models(one),
        on_model_unavailable="skip_day",
    )
    assert selection["selection"] == "scheduled"

    five = model_schedule_targets(
        days, anchor_trade_date=anchor, refit_every=5, inference_days=5
    )
    assert [target["target_trade_date"] for target in five] == [
        days[20].trade_date, days[25].trade_date,
    ]
    overlap = model_schedule_targets(
        days, anchor_trade_date=anchor, refit_every=2, inference_days=5
    )
    reused = select_day_model(
        trade_date=days[23].trade_date,
        trading_days=days,
        targets=overlap,
        models=_all_models(overlap),
        on_model_unavailable="skip_day",
    )
    assert reused["selection"] == "planned_reuse"
    assert reused["target"]["target_trade_date"] == days[22].trade_date

    gap = model_schedule_targets(
        days, anchor_trade_date=anchor, refit_every=5, inference_days=2
    )
    skipped = select_day_model(
        trade_date=days[22].trade_date,
        trading_days=days,
        targets=gap,
        models=_all_models(gap),
        on_model_unavailable="skip_day",
    )
    assert skipped["selection"] == "unavailable"
    fallback = select_day_model(
        trade_date=days[22].trade_date,
        trading_days=days,
        targets=gap,
        models=_all_models(gap),
        on_model_unavailable="use_previous",
    )
    assert fallback["selection"] == "fallback"
    assert fallback["degraded"] is True
    assert fallback["model_age_trading_days"] == 2
    assert fallback["model_overdue_trading_days"] == 1


@pytest.mark.parametrize("identity", [False, True])
def test_runtime_fits_synthetic_model_and_outputs_filtered_states(
    tmp_path, monkeypatch, identity,
) -> None:
    days = tuple(
        (datetime(2026, 2, 1, tzinfo=UTC) + timedelta(days=index)).date().isoformat()
        for index in range(6)
    )
    fixture = make_regime_source(
        tmp_path,
        trading_days=days,
        inference_date=days[-1],
    )
    document = regime_config(
        fixture, min_history=2, preferred_history=3, refit_every=1, inference_days=1,
    )
    sampled = []
    if identity:
        from quantsage_discovery.research.detectors import regime_runtime

        document["regime_engine"]["features"][0]["normalization"] = "identity"
        original = regime_runtime.sample_session_vectors

        def capture(*args, **kwargs):
            session = original(*args, **kwargs)
            sampled.append(session)
            return session

        monkeypatch.setattr(regime_runtime, "sample_session_vectors", capture)
    result = run_regime_detector(fixture.registry, document, state_batch_rows=3)
    assert result["status"] == "COMPLETE"
    states = pq.read_table(artifact_path(result["artifacts"]["states"]["uri"]))
    transitions = pq.read_table(
        artifact_path(result["artifacts"]["transitions"]["uri"])
    )
    episodes = pq.read_table(artifact_path(result["artifacts"]["episodes"]["uri"]))
    assert states.schema.equals(REGIME_STATE_SCHEMA, check_metadata=False)
    assert transitions.schema.equals(REGIME_TRANSITION_SCHEMA, check_metadata=False)
    assert episodes.schema.equals(REGIME_EPISODE_SCHEMA, check_metadata=False)
    assert states.num_rows == 20
    assert set(states["status"].to_pylist()) <= {
        "WARMUP", "UNKNOWN", "ACTIVE", "INVALID_MAD_ZERO", "STALE_DATA",
        "INVALID_INPUT", "NO_INPUT", "KNOWN_SOURCE_GAP", "MODEL_UNAVAILABLE",
    }
    assert states["filtered_probabilities"].to_pylist()
    assert all(
        value is None or not value or abs(sum(value) - 1.0) < 1e-9
        for value in states["filtered_probabilities"].to_pylist()
    )
    manifest = json.loads(
        artifact_path(result["artifacts"]["manifest"]["uri"]).read_text(encoding="utf-8")
    )
    assert manifest["model_status"] == "AVAILABLE"
    assert manifest["counts"]["models_available"] >= 1
    assert manifest["schedule_anchor_trade_date"] == days[-1]
    assert all(model["pca"]["loadings"] is None for model in manifest["models"].values())
    if identity:
        checked = 0
        for session in sampled:
            raw = fixture.day_rows[session.trade_date]
            timestamps = [row["event_time"] for row in raw]
            for point in session.points:
                if point.vector is not None:
                    index = bisect_right(timestamps, point.event_time) - 1
                    assert index >= 0
                    assert point.vector[0] == raw[index]["value"]
                    checked += 1
        assert checked > 0


def test_nineteen_valid_training_days_returns_insufficient_history(tmp_path) -> None:
    days = tuple(
        (datetime(2026, 3, 1, tzinfo=UTC) + timedelta(days=index)).date().isoformat()
        for index in range(20)
    )
    fixture = make_regime_source(
        tmp_path,
        trading_days=days,
        inference_date=days[-1],
    )
    result = run_regime_detector(
        fixture.registry,
        regime_config(
            fixture,
            min_history=20,
            preferred_history=20,
            refit_every=1,
            inference_days=1,
        ),
    )
    manifest = result["manifest"]
    assert manifest["model_status"] == "MODEL_UNAVAILABLE"
    assert manifest["model_unavailable_reason"] == "INSUFFICIENT_HISTORY"
    states = pq.read_table(artifact_path(result["artifacts"]["states"]["uri"]))
    assert set(states["status"].to_pylist()) == {"MODEL_UNAVAILABLE"}
    assert states["raw_state"].null_count == states.num_rows
    assert states["confirmed_state"].null_count == states.num_rows
    assert pq.read_table(
        artifact_path(result["artifacts"]["transitions"]["uri"])
    ).num_rows == 0
    assert pq.read_table(
        artifact_path(result["artifacts"]["episodes"]["uri"])
    ).num_rows == 0


def test_twenty_valid_training_days_crosses_fit_gate(tmp_path) -> None:
    days = tuple(
        (datetime(2026, 4, 1, tzinfo=UTC) + timedelta(days=index)).date().isoformat()
        for index in range(21)
    )
    fixture = make_regime_source(
        tmp_path,
        trading_days=days,
        inference_date=days[-1],
    )
    result = run_regime_detector(
        fixture.registry,
        regime_config(
            fixture,
            min_history=20,
            preferred_history=20,
            refit_every=1,
            inference_days=1,
        ),
    )
    assert result["manifest"]["counts"]["models_available"] == 1
    model = next(iter(result["manifest"]["models"].values()))
    assert model["valid_training_trading_days"] == 20
    assert len(model["attempts"]) == 3


def test_checkpoint_recovery_and_idempotence_preserve_states(tmp_path) -> None:
    days = tuple(
        (datetime(2026, 5, 1, tzinfo=UTC) + timedelta(days=index)).date().isoformat()
        for index in range(6)
    )
    clean_fixture = make_regime_source(
        tmp_path / "clean",
        trading_days=days,
        inference_date=days[-1],
    )
    crash_fixture = make_regime_source(
        tmp_path / "crash",
        trading_days=days,
        inference_date=days[-1],
    )
    document = regime_config(clean_fixture, min_history=2, preferred_history=3)
    clean = run_regime_detector(clean_fixture.registry, document, state_batch_rows=3)

    def fail_after_first_checkpoint(phase, _context):
        if phase == "after_state_checkpoint":
            raise RuntimeError("simulated regime crash")

    with pytest.raises(RuntimeError, match="simulated"):
        run_regime_detector(
            crash_fixture.registry,
            regime_config(crash_fixture, min_history=2, preferred_history=3),
            state_batch_rows=3,
            fault_hook=fail_after_first_checkpoint,
        )
    recovered = run_regime_detector(
        crash_fixture.registry,
        regime_config(crash_fixture, min_history=2, preferred_history=3),
        state_batch_rows=3,
    )
    assert recovered["run_id"] == clean["run_id"]
    clean_states = pq.read_table(artifact_path(clean["artifacts"]["states"]["uri"]))
    recovered_states = pq.read_table(
        artifact_path(recovered["artifacts"]["states"]["uri"])
    )
    assert recovered_states.equals(clean_states)
    cached = run_regime_detector(
        crash_fixture.registry,
        regime_config(crash_fixture, min_history=2, preferred_history=3),
        state_batch_rows=3,
    )
    assert cached["cached"] is True


def _fallback_fixture(tmp_path):
    days = tuple(
        (datetime(2026, 6, 1, tzinfo=UTC) + timedelta(days=index)).date().isoformat()
        for index in range(6)
    )
    fixture = make_regime_source(
        tmp_path,
        trading_days=days,
        inference_date=days[3],
    )
    inference_start = datetime.fromisoformat(days[5]).replace(
        hour=1, minute=30, tzinfo=UTC
    )
    fixture.scope = {
        "instruments": [INSTRUMENT],
        "start": inference_start.isoformat(),
        "end": (inference_start + timedelta(minutes=1)).isoformat(),
    }
    return fixture, days


def test_use_previous_and_skip_day_runtime_paths(tmp_path) -> None:
    use_fixture, days = _fallback_fixture(tmp_path / "use")
    captured = {}

    def capture_models(phase, context):
        if phase == "after_models":
            captured.update(context)
            raise RuntimeError("stop after training")

    with pytest.raises(RuntimeError, match="stop after training"):
        run_regime_detector(
            use_fixture.registry,
            regime_config(
                use_fixture,
                min_history=2,
                preferred_history=3,
                refit_every=2,
                inference_days=1,
                on_unavailable="use_previous",
            ),
            fault_hook=capture_models,
        )
    checkpoint_path = captured["checkpoint_path"]
    checkpoint = json.loads(checkpoint_path.read_text(encoding="utf-8"))
    assert checkpoint["models"][days[3]]["status"] == "AVAILABLE"
    assert checkpoint["models"][days[5]]["status"] == "AVAILABLE"
    checkpoint["models"][days[5]]["status"] = "UNAVAILABLE"
    checkpoint["models"][days[5]]["reason"] = "TRAINING_FAILED"
    checkpoint_path.write_text(
        json.dumps(checkpoint, sort_keys=True, separators=(",", ":")) + "\n",
        encoding="utf-8",
    )
    fallback = run_regime_detector(
        use_fixture.registry,
        regime_config(
            use_fixture,
            min_history=2,
            preferred_history=3,
            refit_every=2,
            inference_days=1,
            on_unavailable="use_previous",
        ),
    )
    state_rows = pq.read_table(
        artifact_path(fallback["artifacts"]["states"]["uri"])
    ).to_pylist()
    assert state_rows
    assert {row["model_selection"] for row in state_rows} == {"fallback"}
    assert all(row["degraded"] for row in state_rows)
    assert {row["model_scheduled_start"] for row in state_rows} == {days[3]}
    assert {row["model_age_trading_days"] for row in state_rows} == {2}
    assert {row["model_overdue_trading_days"] for row in state_rows} == {2}

    skip_fixture, skip_days = _fallback_fixture(tmp_path / "skip")
    skip_captured = {}

    def capture_skip(phase, context):
        if phase == "after_models":
            skip_captured.update(context)
            raise RuntimeError("stop after training")

    with pytest.raises(RuntimeError, match="stop after training"):
        run_regime_detector(
            skip_fixture.registry,
            regime_config(
                skip_fixture,
                min_history=2,
                preferred_history=3,
                refit_every=2,
                inference_days=1,
                on_unavailable="skip_day",
            ),
            fault_hook=capture_skip,
        )
    skip_path = skip_captured["checkpoint_path"]
    skip_checkpoint = json.loads(skip_path.read_text(encoding="utf-8"))
    skip_checkpoint["models"][skip_days[5]]["status"] = "UNAVAILABLE"
    skip_checkpoint["models"][skip_days[5]]["reason"] = "TRAINING_FAILED"
    skip_path.write_text(
        json.dumps(skip_checkpoint, sort_keys=True, separators=(",", ":")) + "\n",
        encoding="utf-8",
    )
    skipped = run_regime_detector(
        skip_fixture.registry,
        regime_config(
            skip_fixture,
            min_history=2,
            preferred_history=3,
            refit_every=2,
            inference_days=1,
            on_unavailable="skip_day",
        ),
    )
    skipped_states = pq.read_table(
        artifact_path(skipped["artifacts"]["states"]["uri"])
    )
    assert set(skipped_states["status"].to_pylist()) == {"MODEL_UNAVAILABLE"}
    assert skipped_states["raw_state"].null_count == skipped_states.num_rows
    assert pq.read_table(
        artifact_path(skipped["artifacts"]["transitions"]["uri"])
    ).num_rows == 0


def test_pca_activation_and_label_lineage_across_models(tmp_path) -> None:
    days = tuple(
        (datetime(2026, 7, 1, tzinfo=UTC) + timedelta(days=index)).date().isoformat()
        for index in range(7)
    )
    fixture = make_regime_source(
        tmp_path,
        trading_days=days,
        inference_date=days[4],
        feature_count=3,
    )
    inference_start = datetime.fromisoformat(days[6]).replace(
        hour=1, minute=30, tzinfo=UTC
    )
    fixture.scope = {
        "instruments": [INSTRUMENT],
        "start": inference_start.isoformat(),
        "end": (inference_start + timedelta(minutes=1)).isoformat(),
    }
    captured = {}

    def stop(phase, context):
        if phase == "after_models":
            captured.update(context)
            raise RuntimeError("stop")

    with pytest.raises(RuntimeError, match="stop"):
        run_regime_detector(
            fixture.registry,
            regime_config(
                fixture,
                min_history=2,
                preferred_history=3,
                refit_every=2,
                inference_days=1,
            ),
            fault_hook=stop,
        )
    checkpoint = json.loads(captured["checkpoint_path"].read_text(encoding="utf-8"))
    models = [checkpoint["models"][days[index]] for index in (4, 6)]
    assert all(model["status"] == "AVAILABLE" for model in models)
    assert all(model["pca"]["loadings"] is not None for model in models)
    assert all(model["pca"]["target_met"] is not None for model in models)
    assert models[0]["label_lineage_id"] == models[1]["label_lineage_id"]
    assert models[1]["mapping"]["mode"] == "hungarian"
    assert len(models[1]["mapping"]["old_to_new"]) == 3


def _processor_config():
    document = {
        "regime_engine": {
            "schema_version": "regime_engine_v1",
            "algorithm": "gaussian_hmm",
            "feature_set_ref": "fixture@1",
            "step05_run_refs": ["run"],
            "split_ref": {
                "uri": "file:///tmp/split.json",
                "content_hash": "sha256:" + "a" * 64,
                "split_id": "split",
            },
            "scope": {
                "instruments": ["T"],
                "start": "2026-01-01T00:00:00+00:00",
                "end": "2026-01-01T01:00:00+00:00",
            },
            "features": [{"item_id": "x"}],
            "sampling": {
                "interval": "3s", "grid_origin": "session_start",
                "alignment": "backward_asof", "max_feature_age": "5s",
                "on_gap": "reset", "on_session_boundary": "reset",
            },
            "normalization": {
                "method": "robust_z", "baseline_window": "30m", "min_obs": 300,
                "scale_multiplier": 1.4826,
                "mad_zero_policy": "invalidate_changed_dimension",
                "clip": {"lower": -6, "upper": 6},
            },
            "pca": {
                "enabled_if_features_gt": 12,
                "explained_variance_target": 0.85,
                "max_components": 6,
            },
            "hmm": {
                "n_states": 3, "covariance_type": "diag", "n_init": 1,
                "max_iter": 10, "tol": 1e-4, "random_seed": 42, "min_covar": 0.001,
            },
            "transition_initialization": {
                "self_transition": 0.95, "start_probability": "uniform",
            },
            "transition_confirmation": {
                "probability_threshold": 0.70, "consecutive_points": 2,
            },
            "regime_confidence": {
                "uncertain_below": 0.60,
                "confident_above": 0.75,
                "strong_above": 0.90,
            },
            "minimum_regime_duration": "9s",
            "training": {
                "minimum_history_trading_days": 2,
                "preferred_history_trading_days": 3,
                "refit_every_trading_days": 1,
                "inference_trading_days": 1,
                "walk_forward": True,
                "model_scope": "instrument",
            },
            "on_model_unavailable": "skip_day",
            "quality": {
                "minimum_occupancy": 0.05, "median_duration_target": "15s",
            },
        }
    }
    return resolve_regime_config(document)


def _hand_selection():
    model = HMMModel(
        start_probability=(1 / 3, 1 / 3, 1 / 3),
        transition_matrix=(
            (0.90, 0.05, 0.05),
            (0.05, 0.90, 0.05),
            (0.05, 0.05, 0.90),
        ),
        means=((0.0,), (10.0,), (20.0,)),
        variances=((0.01,), (0.01,), (0.01,)),
        log_likelihood=0.0,
        iterations=1,
        converged=True,
        init_index=0,
    )
    pca = PCAModel(None, None, (), 1.0, True)
    return {
        "selection": "scheduled",
        "model": {
            "model_ref": "model_hand",
            "target_trade_date": "2026-01-01",
            "hmm": model.to_dict(),
            "pca": pca.to_dict(),
            "label_map": {"0": "state_0", "1": "state_1", "2": "state_2"},
            "label_inverse": {"state_0": 0, "state_1": 1, "state_2": 2},
            "label_lineage_id": "lineage_hand",
        },
        "model_age_trading_days": 0,
        "model_overdue_trading_days": 0,
        "degraded": False,
    }


def _hand_points(values, start):
    return [
        RegimePoint(
            event_time=start + timedelta(seconds=3 * index),
            available_time=start + timedelta(seconds=3 * index),
            detected_time=start + timedelta(seconds=3 * index),
            valid=True,
            status="VALID",
            vector=(value,),
            raw_z=(value,),
            quality_flags=(),
            input_result_ids=("r",),
        )
        for index, value in enumerate(values)
    ]


def _hand_processor(config, start, identity):
    return RegimeProcessor(
        config=config,
        identity_hash="sha256:" + identity * 64,
        instrument_id="T",
        trade_date="2026-01-01",
        session_id="s",
        session_start=start,
        session_end=start + timedelta(minutes=1),
        scope_start=start,
        scope_end=start + timedelta(minutes=1),
        model_selection=_hand_selection(),
        base_quality_flags=(),
    )


def test_confirmation_is_not_backdated_and_minimum_duration_is_strict() -> None:
    config = _processor_config()
    start = datetime(2026, 1, 1, tzinfo=UTC)
    points = _hand_points([0.1, 0.2, 10.1, 10.2, 10.1, 10.2, 10.1, 10.2], start)
    processor = _hand_processor(config, start, "b")
    rows = list(processor.process(points))
    assert rows[0]["confirmed_state"] is None
    assert rows[1]["confirmed_state"] == "state_0"
    assert rows[1]["regime_start_time"] == start + timedelta(seconds=3)
    assert rows[2]["raw_state"] == "state_1"
    assert rows[2]["confirmed_state"] == "state_0"
    transitions, episodes = processor.finalize()
    assert len(transitions) == 1
    transition = transitions[0]
    assert transition["candidate_start_time"] == start + timedelta(seconds=6)
    assert transition["confirmed_time"] == start + timedelta(seconds=12)
    assert transition["previous_state"] == "state_0"
    assert transition["new_state"] == "state_1"
    assert episodes[0]["end_time"] == start + timedelta(seconds=12)
    assert episodes[0]["duration_seconds"] == pytest.approx(9.0)
    assert processor._confidence_band(0.5999) == "uncertain"
    assert processor._confidence_band(0.60) == "weak"
    assert processor._confidence_band(0.75) == "confident"
    assert processor._confidence_band(0.90) == "strong"


def test_invalid_point_resets_confirmed_state_and_censors_episode() -> None:
    config = _processor_config()
    start = datetime(2026, 1, 1, tzinfo=UTC)
    points = _hand_points([0.1, 0.2, 0.1], start)
    points.append(RegimePoint(
        event_time=start + timedelta(seconds=9),
        available_time=None,
        detected_time=None,
        valid=False,
        status="INVALID_INPUT",
        vector=None,
        raw_z=None,
        quality_flags=("INVALID_INPUT",),
        input_result_ids=("r",),
    ))
    processor = _hand_processor(config, start, "c")
    rows = list(processor.process(points))
    assert rows[-1]["confirmed_state"] is None
    assert rows[-1]["raw_state"] is None
    _, episodes = processor.finalize()
    assert episodes[0]["right_censored"] is True
    assert episodes[0]["end_time"] is None
    assert episodes[0]["censor_time"] == start + timedelta(seconds=9)


def test_future_append_does_not_change_filtered_prefix() -> None:
    config = _processor_config()
    start = datetime(2026, 1, 1, tzinfo=UTC)
    prefix = _hand_points([0.1, 0.2, 0.1, 0.2, 0.1], start)
    future = _hand_points(
        [20.0, 20.1, 0.1], start + timedelta(seconds=15)
    )
    short_rows = list(_hand_processor(config, start, "d").process(prefix))
    long_rows = list(_hand_processor(config, start, "d").process([*prefix, *future]))
    for short_row, long_row in zip(
        short_rows, long_rows[:len(short_rows)], strict=True
    ):
        assert short_row["filtered_probabilities"] == long_row["filtered_probabilities"]
        assert short_row["raw_state"] == long_row["raw_state"]
        assert short_row["confirmed_state"] == long_row["confirmed_state"]


def test_unknown_audit_availability_propagates_to_every_regime_row(tmp_path) -> None:
    days = tuple(
        (datetime(2026, 8, 1, tzinfo=UTC) + timedelta(days=index)).date().isoformat()
        for index in range(6)
    )
    fixture = make_regime_source(
        tmp_path,
        trading_days=days,
        inference_date=days[-1],
        audit_with_availability=False,
    )
    result = run_regime_detector(
        fixture.registry,
        regime_config(fixture, min_history=2, preferred_history=3),
    )
    states = pq.read_table(
        artifact_path(result["artifacts"]["states"]["uri"])
    )
    assert states["available_time"].null_count == states.num_rows
    assert states["detected_time"].null_count == states.num_rows
    for flags in states["quality_flags"].to_pylist():
        assert {"availability_unverified", "event_time_assumed_replay"} <= set(flags)


def test_constant_training_data_returns_degenerate_model_unavailable(tmp_path) -> None:
    days = tuple(
        (datetime(2026, 9, 1, tzinfo=UTC) + timedelta(days=index)).date().isoformat()
        for index in range(5)
    )
    fixture = make_regime_source(
        tmp_path,
        trading_days=days,
        inference_date=days[-1],
        constant_values=True,
    )
    result = run_regime_detector(
        fixture.registry,
        regime_config(fixture, min_history=2, preferred_history=3),
    )
    target_model = next(iter(result["manifest"]["models"].values()))
    assert target_model["status"] == "UNAVAILABLE"
    assert target_model["reason"] == "DEGENERATE_TRAINING_DATA"
    states = pq.read_table(
        artifact_path(result["artifacts"]["states"]["uri"])
    )
    assert set(states["status"].to_pylist()) == {"MODEL_UNAVAILABLE"}


def test_hungarian_tie_break_is_lexicographic_in_new_local_indices() -> None:
    from quantsage_discovery.research.detectors.regimes import _permutation_matching

    centroids = np.asarray([[0.0], [1.0], [2.0]])
    mapping, cost = _permutation_matching(centroids, centroids[::-1])
    assert mapping == (2, 1, 0)
    assert cost == pytest.approx(0.0)
    tied, tied_cost = _permutation_matching(
        np.asarray([[0.0], [0.0]]),
        np.asarray([[0.0], [0.0]]),
    )
    assert tied == (0, 1)
    assert tied_cost == 0.0


def test_audit_snapshot_update_creates_new_version_without_overwrite(tmp_path) -> None:
    import hashlib

    days = tuple(
        (datetime(2026, 10, 1, tzinfo=UTC) + timedelta(days=index)).date().isoformat()
        for index in range(5)
    )
    first_fixture = make_regime_source(
        tmp_path / "first",
        trading_days=days,
        inference_date=days[-1],
    )
    first = run_regime_detector(
        first_fixture.registry,
        regime_config(first_fixture, min_history=2, preferred_history=3),
    )
    first_path = artifact_path(first["artifacts"]["states"]["uri"])
    first_hash = hashlib.sha256(first_path.read_bytes()).hexdigest()
    second_fixture = make_regime_source(
        tmp_path / "second",
        trading_days=days,
        inference_date=days[-1],
        audit_gap=(4, 12),
    )
    second = run_regime_detector(
        second_fixture.registry,
        regime_config(second_fixture, min_history=2, preferred_history=3),
    )
    assert first["run_id"] != second["run_id"]
    assert hashlib.sha256(first_path.read_bytes()).hexdigest() == first_hash
    second_states = pq.read_table(
        artifact_path(second["artifacts"]["states"]["uri"])
    )
    assert "KNOWN_SOURCE_GAP" in second_states["status"].to_pylist()
