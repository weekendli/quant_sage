"""Pure contract and state-machine tests for confirmed composite events."""

from __future__ import annotations

import json
from datetime import UTC, datetime, timedelta
from pathlib import Path

import pytest

from quantsage_discovery.research.detectors.composite_schemas import (
    COMPOSITE_DECISION_SCHEMA,
    COMPOSITE_TABLE_SCHEMAS,
    empty_composite_table,
)
from quantsage_discovery.research.detectors.composites import (
    BaseEventEvidence,
    BaseEvidenceSnapshot,
    CompositeConfigError,
    CompositeObservation,
    CompositeProcessor,
    InputSignal,
    Step7Asof,
    canonical_hash,
    resolve_composite_config_and_rules,
)

ROOT = Path(__file__).resolve().parents[1]
RULES_PATH = (
    ROOT
    / "configs/research/treasury_2025_q1/events/"
    "composite_rules.v2.uncalibrated.json"
)
CONFIRMATION_PATH = (
    ROOT
    / "configs/research/treasury_2025_q1/events/"
    "composite_rules.v2.confirmation.json"
)
SPLIT_PATH = ROOT / "configs/research/treasury_2025_q1/split_all.json"
START = datetime(2025, 1, 2, 1, 30, tzinfo=UTC)
SESSION = "CN_STOCK:2025-01-02:continuous_morning"
IDENTITY_HASH = canonical_hash({"fixture": "composite-pure"})


def _config(
    profile: str,
    rules: tuple[str, ...],
    *,
    step7_enabled: bool = False,
) -> dict:
    return {
        "composite_engine": {
            "schema_version": "composite_engine_v1",
            "enabled": True,
            "rules_ref": {
                "uri": RULES_PATH.resolve().as_uri(),
                "content_hash": (
                    "sha256:c0839d8a151274a17d28c23ffbacb314"
                    "613ccbf481aa700d74d1cd0f67812db5"
                ),
            },
            "confirmation_ref": {
                "uri": CONFIRMATION_PATH.resolve().as_uri(),
                "content_hash": (
                    "sha256:19905ea938cafa61ed3bb2a1496c1a470"
                    "c570374fa434b9112d72809e29927ec"
                ),
            },
            "profile": profile,
            "feature_set_ref": "treasury_low_redundancy_v1@2",
            "feature_run_refs": ["run_bfdc7761e66c46c7aeed22b68c5a5fc0"],
            "base_detector_run_refs": ["run_event_fixture"],
            "item_outputs": {},
            "split_ref": {
                "uri": SPLIT_PATH.resolve().as_uri(),
                "content_hash": (
                    "sha256:18e899dcb2d986a73c8ad2217ebec22a"
                    "231759403bdd60dd4a0af73064aba2b3"
                ),
                "split_id": "treasury_2025_q1_research_v1",
            },
            "scope": {
                "instruments": ["T2503"],
                "start": START.isoformat(),
                "end": (START + timedelta(hours=2)).isoformat(),
                "session_filter": [SESSION],
            },
            "enabled_rule_types": list(rules),
            "availability_mode": "research_only",
            "unknown_availability_policy": "event_time_replay",
            "missing_dependencies": "error",
            "resource_budget": {},
            "step7_annotation": {
                "enabled": step7_enabled,
                "regime_run_refs": (
                    ["run_regime_fixture"] if step7_enabled else []
                ),
                "max_state_age": "30s" if step7_enabled else None,
                "state_mapping": None,
            },
        }
    }


def _processor(profile: str, rules: tuple[str, ...], **kwargs):
    resolved, compiled = resolve_composite_config_and_rules(
        _config(profile, rules, **kwargs)
    )
    processor = CompositeProcessor(
        resolved=resolved,
        compiled=compiled,
        run_identity_hash=IDENTITY_HASH,
        instrument_id="T2503",
        trade_date="2025-01-02",
        session_id=SESSION,
        split_id="treasury_2025_q1_research_v1",
        scope_start=START,
        scope_end=START + timedelta(hours=2),
    )
    return resolved, compiled, processor


def _signal(
    value: float | None,
    at: datetime | None = None,
    *,
    median: float | None = None,
    mad: float | None = None,
    available: bool = True,
) -> InputSignal:
    return InputSignal(
        value,
        observed_time=at,
        available_time=at if available and at is not None else None,
        baseline_median=median,
        baseline_mad=mad,
        feature_ref=f"feature_fixture_{value}",
        value_hash="sha256:" + "a" * 64,
        audit_hash="sha256:" + "b" * 64,
    )


def _base(
    *,
    direction: str | None = None,
    point: bool = False,
    discrete: bool = False,
    cusum: bool = False,
    median: float | None = None,
    mad: float | None = None,
    new_events: tuple[BaseEventEvidence, ...] = (),
    active_ids: tuple[str, ...] = (),
    at: datetime | None = None,
) -> BaseEvidenceSnapshot:
    return BaseEvidenceSnapshot(
        status="VALID",
        direction=direction,
        point_active=point,
        discrete_active=discrete,
        cusum_active=cusum,
        active_episode_ids=active_ids,
        new_events=new_events,
        score_time=at,
        available_time=at,
        baseline_median=median,
        baseline_mad=mad,
        detector_id=f"detector_{direction}_{point}_{cusum}",
        row_ref=f"score_ref_{direction}_{point}_{cusum}",
    )


def _obs(
    processor: CompositeProcessor,
    second: int,
    *,
    raw: dict[str, InputSignal],
    base: dict[str, BaseEvidenceSnapshot] | None = None,
    audit_valid: bool = True,
    boundary_reason: str | None = None,
    step7: Step7Asof | None = None,
) -> CompositeObservation:
    at = processor.scope_start + timedelta(seconds=second)
    return CompositeObservation(
        instrument_id=processor.instrument_id,
        trade_date=processor.trade_date,
        session_id=processor.session_id,
        split_id=processor.split_id,
        grid_time=at,
        raw=raw,
        base=base or {},
        audit_valid=audit_valid,
        boundary_reason=boundary_reason,
        step7=step7,
    )


def test_config_is_strict_and_preserves_frozen_rule_hashes() -> None:
    resolved, compiled = resolve_composite_config_and_rules(
        _config("holding_1h", ("directional_pressure",))
    )
    assert resolved.rules_hash.startswith("sha256:c0839d8a")
    assert resolved.config["profile"] == "holding_1h"
    assert compiled.rules["directional_pressure"].confirmation == timedelta(minutes=3)
    invalid = _config("holding_1h", ("directional_pressure",))
    invalid["composite_engine"]["unexpected"] = True
    with pytest.raises(CompositeConfigError, match="unknown fields"):
        resolve_composite_config_and_rules(invalid)
    missing_rule = _config("holding_1h", ("directional_pressure",))
    missing_rule["composite_engine"]["enabled_rule_types"].append("not_a_rule")
    with pytest.raises(CompositeConfigError, match="unsupported rules"):
        resolve_composite_config_and_rules(missing_rule)


@pytest.mark.parametrize("profile", ["fast", "holding_1h"])
def test_all_seven_confirmed_rules_compile_for_both_profiles(profile: str) -> None:
    _, compiled = resolve_composite_config_and_rules(_config(profile, (
        "directional_pressure",
        "liquidity_contraction",
        "price_impact",
        "pressure_price_divergence_proxy",
        "visible_liquidity_recovery_proxy",
        "activity_change",
        "cross_scale_divergence",
    )))
    assert set(compiled.rules) == {
        "directional_pressure",
        "liquidity_contraction",
        "price_impact",
        "pressure_price_divergence_proxy",
        "visible_liquidity_recovery_proxy",
        "activity_change",
        "cross_scale_divergence",
    }
    assert compiled.minimum_valid_grids == 2


def test_profile_rules_and_step7_defaults_are_versioned() -> None:
    document = _config("fast", ("directional_pressure",))
    engine = document["composite_engine"]
    engine.pop("profile")
    engine.pop("enabled_rule_types")
    engine.pop("step7_annotation")
    resolved, compiled = resolve_composite_config_and_rules(document)
    assert resolved.config["profile"] == "holding_1h"
    assert resolved.config["enabled_rule_types"] == sorted(set(
        resolved.config["enabled_rule_types"]
    ))
    assert len(resolved.config["enabled_rule_types"]) == 7
    assert resolved.config["step7_annotation"]["enabled"] is False
    assert len(compiled.rules) == 7


def test_rule_hash_mismatch_is_rejected_before_state_machine(tmp_path) -> None:
    document = json.loads(RULES_PATH.read_text(encoding="utf-8"))
    altered = tmp_path / "rules.json"
    altered.write_text(json.dumps(document), encoding="utf-8")
    config = _config("fast", ("directional_pressure",))
    config["composite_engine"]["rules_ref"] = {
        "uri": altered.resolve().as_uri(),
        "content_hash": "sha256:" + "0" * 64,
    }
    with pytest.raises(CompositeConfigError, match="content hash changed"):
        resolve_composite_config_and_rules(config)


def test_fast_three_second_confirmation_requires_four_valid_points() -> None:
    _, _, processor = _processor("fast", ("directional_pressure",))
    triggers = []
    statuses = []
    for second in range(4):
        delta = processor.update(_obs(
            processor,
            second,
            raw={
                "obi_touch_now": _signal(
                    0.6, processor.scope_start + timedelta(seconds=second)
                ),
                "obi_broad": _signal(
                    0.0, processor.scope_start + timedelta(seconds=second)
                ),
            },
        ))
        statuses.append(delta.decisions[0]["status"])
        triggers.extend(delta.triggers)
    assert statuses[:3] == ["CANDIDATE", "CANDIDATE", "CANDIDATE"]
    assert statuses[3] == "CONFIRMED"
    assert len(triggers) == 1
    assert triggers[0]["confirmed_time"] == START + timedelta(seconds=3)
    assert triggers[0]["candidate_start"] == START


def test_holding_three_minute_confirmation_requires_nineteen_grids() -> None:
    _, _, processor = _processor("holding_1h", ("directional_pressure",))
    triggers = []
    for index in range(19):
        at = processor.scope_start + timedelta(seconds=index * 10)
        delta = processor.update(_obs(
            processor,
            index * 10,
            raw={
                "obi_broad": _signal(0.4, at),
                "obi_touch_now": _signal(0.0, at),
            },
        ))
        triggers.extend(delta.triggers)
        if index == 17:
            assert not triggers
    assert len(triggers) == 1
    assert triggers[0]["confirmed_time"] == START + timedelta(seconds=180)


def test_false_interrupts_candidate_and_natural_end_has_no_cooldown() -> None:
    _, _, processor = _processor("fast", ("directional_pressure",))
    triggers = []
    for second, touch in enumerate((0.6, 0.6, 0.0, 0.6, 0.6, 0.6, 0.6)):
        delta = processor.update(_obs(
            processor,
            second,
            raw={
                "obi_touch_now": _signal(
                    touch, processor.scope_start + timedelta(seconds=second)
                ),
                "obi_broad": _signal(
                    0.0, processor.scope_start + timedelta(seconds=second)
                ),
            },
        ))
        triggers.extend(delta.triggers)
    assert [row["confirmed_time"] for row in triggers] == [START + timedelta(seconds=6)]
    closed = []
    for second, touch in ((7, 0.0), (8, 0.0), (9, 0.6), (10, 0.6), (11, 0.6), (12, 0.6)):
        delta = processor.update(_obs(
            processor,
            second,
            raw={
                "obi_touch_now": _signal(
                    touch, processor.scope_start + timedelta(seconds=second)
                ),
                "obi_broad": _signal(
                    0.0, processor.scope_start + timedelta(seconds=second)
                ),
            },
        ))
        closed.extend(delta.closed_episodes)
        triggers.extend(delta.triggers)
    assert closed[0]["end_reason"] == "natural_end"
    assert closed[0]["first_false_time"] == START + timedelta(seconds=7)
    assert len(triggers) == 2
    assert triggers[-1]["confirmed_time"] == START + timedelta(seconds=12)


def test_unavailable_interrupts_candidate_without_counting_false() -> None:
    _, _, processor = _processor("fast", ("directional_pressure",))
    patterns = [
        (0, 0.6), (1, 0.6), (2, None), (3, 0.6),
        (4, 0.6), (5, 0.6), (6, 0.6),
    ]
    triggers = []
    for second, touch in patterns:
        at = START + timedelta(seconds=second)
        delta = processor.update(_obs(
            processor,
            second,
            raw={
                "obi_touch_now": _signal(touch, at),
                "obi_broad": _signal(0.0, at),
            },
        ))
        triggers.extend(delta.triggers)
        if second == 2:
            assert delta.decisions[0]["predicate"] == "UNAVAILABLE"
    assert len(triggers) == 1
    assert triggers[0]["candidate_start"] == START + timedelta(seconds=3)
    assert triggers[0]["confirmed_time"] == START + timedelta(seconds=6)


def test_opposite_direction_ends_immediately_and_restarts_confirmation() -> None:
    _, _, processor = _processor("fast", ("directional_pressure",))
    args = [
        (0, 0.6), (1, 0.6), (2, 0.6), (3, 0.6),
        (4, -0.6), (5, -0.6), (6, -0.6), (7, -0.6),
    ]
    closed = []
    triggers = []
    for second, touch in args:
        at = processor.scope_start + timedelta(seconds=second)
        delta = processor.update(_obs(
            processor,
            second,
            raw={"obi_touch_now": _signal(touch, at), "obi_broad": _signal(0.0, at)},
        ))
        closed.extend(delta.closed_episodes)
        triggers.extend(delta.triggers)
    assert closed[0]["end_reason"] == "direction_changed"
    assert closed[0]["end_time"] == START + timedelta(seconds=4)
    assert [row["direction"] for row in triggers] == ["buy", "sell"]
    assert triggers[1]["confirmed_time"] == START + timedelta(seconds=7)


def test_veto_boundary_is_inclusive() -> None:
    _, _, processor = _processor("fast", ("directional_pressure",))
    at = START
    delta = processor.update(_obs(
        processor,
        0,
        raw={"obi_touch_now": _signal(0.5, at), "obi_broad": _signal(-0.2, at)},
    ))
    assert delta.decisions[0]["predicate"] == "FALSE"
    delta = processor.update(_obs(
        processor,
        1,
        raw={
            "obi_touch_now": _signal(0.5, at + timedelta(seconds=1)),
            "obi_broad": _signal(-0.199, at + timedelta(seconds=1)),
        },
    ))
    assert delta.decisions[0]["predicate"] == "TRUE"


def _liquidity_observation(
    processor: CompositeProcessor,
    second: int,
    *,
    capacity_support: bool,
    cost_support: bool,
    raw_overrides: dict[str, float] | None = None,
) -> CompositeObservation:
    at = processor.scope_start + timedelta(seconds=second)
    overrides = raw_overrides or {}
    raw = {
        "depth_level_now": _signal(overrides.get("depth_level_now", 80.0), at, median=100.0, mad=10.0),
        "coverage_stress": _signal(overrides.get("coverage_stress", 2.0), at, median=1.0, mad=0.5),
        "size_cost": _signal(overrides.get("size_cost", 9.0), at, median=5.0, mad=1.0),
        "spread_now": _signal(overrides.get("spread_now", 3.0), at, median=2.0, mad=0.5),
    }
    base = {
        "depth_level_now": _base(
            direction="lower" if capacity_support else None,
            point=capacity_support,
            median=100.0,
            mad=10.0,
            at=at,
        ),
        "coverage_stress": _base(
            direction=None,
            median=1.0,
            mad=0.5,
            at=at,
        ),
        "size_cost": _base(
            direction="upper" if cost_support else None,
            point=cost_support,
            median=5.0,
            mad=1.0,
            at=at,
        ),
        "spread_now": _base(
            direction=None,
            median=2.0,
            mad=0.5,
            at=at,
        ),
    }
    return _obs(processor, second, raw=raw, base=base)


def test_liquidity_requires_capacity_and_cost_groups() -> None:
    _, _, processor = _processor("fast", ("liquidity_contraction",))
    triggers = []
    for second in range(4):
        delta = processor.update(_liquidity_observation(
            processor, second, capacity_support=True, cost_support=False,
        ))
        triggers.extend(delta.triggers)
    assert not triggers
    for second in range(4, 8):
        delta = processor.update(_liquidity_observation(
            processor, second, capacity_support=True, cost_support=True,
        ))
        triggers.extend(delta.triggers)
    assert len(triggers) == 1
    assert triggers[0]["supporting_items"] == ["depth_level_now", "size_cost"]
    evidence_ids = {row["evidence_id"] for row in delta.evidence}
    assert set(delta.opened_episodes[0]["frozen_baseline_refs"]) <= evidence_ids


def test_recovery_uses_original_contributors_and_frozen_candidate_baseline() -> None:
    _, _, processor = _processor(
        "fast", ("liquidity_contraction", "visible_liquidity_recovery_proxy")
    )
    triggers = []
    for second in range(4):
        delta = processor.update(_liquidity_observation(
            processor, second, capacity_support=True, cost_support=True,
        ))
        triggers.extend(delta.triggers)
    assert len(triggers) == 1
    # The non-contributing coverage/spread items become healthy first. They do
    # not replace the original depth/size_cost contributors.
    for second in range(4, 8):
        at = processor.scope_start + timedelta(seconds=second)
        raw = {
            "depth_level_now": _signal(80.0, at, median=200.0, mad=5.0),
            "coverage_stress": _signal(0.0, at, median=1.0, mad=0.5),
            "size_cost": _signal(9.0, at, median=50.0, mad=5.0),
            "spread_now": _signal(0.0, at, median=2.0, mad=0.5),
        }
        base = {
            "depth_level_now": _base(direction="lower", point=True, median=200.0, mad=5.0, at=at),
            "coverage_stress": _base(median=1.0, mad=0.5, at=at),
            "size_cost": _base(direction="upper", point=True, median=50.0, mad=5.0, at=at),
            "spread_now": _base(median=2.0, mad=0.5, at=at),
        }
        delta = processor.update(_obs(processor, second, raw=raw, base=base))
        triggers.extend(delta.triggers)
    assert not [row for row in triggers if row["rule_type"] == "visible_liquidity_recovery_proxy"]


def test_recovery_confirms_once_and_uses_frozen_parent_baseline() -> None:
    _, _, processor = _processor(
        "fast", ("liquidity_contraction", "visible_liquidity_recovery_proxy")
    )
    triggers = []
    for second in range(4):
        delta = processor.update(_liquidity_observation(
            processor, second, capacity_support=True, cost_support=True,
        ))
        triggers.extend(delta.triggers)
    parent_id = next(
        row["event_id"] for row in triggers
        if row["rule_type"] == "liquidity_contraction"
    )
    for second in range(4, 8):
        at = processor.scope_start + timedelta(seconds=second)
        # Deliberately move the rolling baselines. Recovery must use the
        # candidate-start snapshot, not these later values.
        raw = {
            "depth_level_now": _signal(100.0, at, median=300.0, mad=1.0),
            "coverage_stress": _signal(0.0, at, median=100.0, mad=1.0),
            "size_cost": _signal(5.0, at, median=100.0, mad=1.0),
            "spread_now": _signal(0.0, at, median=100.0, mad=1.0),
        }
        base = {
            "depth_level_now": _base(median=300.0, mad=1.0, at=at),
            "coverage_stress": _base(median=100.0, mad=1.0, at=at),
            "size_cost": _base(median=100.0, mad=1.0, at=at),
            "spread_now": _base(median=100.0, mad=1.0, at=at),
        }
        delta = processor.update(_obs(processor, second, raw=raw, base=base))
        triggers.extend(delta.triggers)
    recovery = [
        row for row in triggers
        if row["rule_type"] == "visible_liquidity_recovery_proxy"
    ]
    assert len(recovery) == 1
    assert recovery[0]["parent_event_id"] == parent_id
    assert recovery[0]["confirmed_time"] == START + timedelta(seconds=7)


def test_zero_mad_recovery_has_no_epsilon() -> None:
    from quantsage_discovery.research.detectors.composites import _recovered_value

    assert _recovered_value("depth", "lower", 100.0, 100.0, 0.0, 1.4826) is True
    assert _recovered_value("depth", "lower", 99.999, 100.0, 0.0, 1.4826) is False
    assert _recovered_value("cost", "upper", 100.0, 100.0, 0.0, 1.4826) is True
    assert _recovered_value("cost", "upper", 100.001, 100.0, 0.0, 1.4826) is False


def test_original_contributor_stress_blocks_recovery_even_when_other_items_healthy() -> None:
    _, _, processor = _processor(
        "fast", ("liquidity_contraction", "visible_liquidity_recovery_proxy")
    )
    for second in range(4):
        processor.update(_liquidity_observation(
            processor, second, capacity_support=True, cost_support=True,
        ))
    for second in range(4, 8):
        at = processor.scope_start + timedelta(seconds=second)
        raw = {
            "depth_level_now": _signal(100.0, at, median=100.0, mad=10.0),
            "coverage_stress": _signal(0.0, at, median=1.0, mad=0.5),
            "size_cost": _signal(5.0, at, median=5.0, mad=1.0),
            "spread_now": _signal(0.0, at, median=2.0, mad=0.5),
        }
        base = {
            # The non-contributing coverage item is a valid support; the
            # original depth contributor is still stressed.
            "depth_level_now": _base(
                direction="lower", point=True, median=100.0, mad=10.0, at=at,
            ),
            "coverage_stress": _base(
                direction="lower", point=True, median=1.0, mad=0.5, at=at,
            ),
            "size_cost": _base(median=5.0, mad=1.0, at=at),
            "spread_now": _base(median=2.0, mad=0.5, at=at),
        }
        delta = processor.update(_obs(processor, second, raw=raw, base=base))
    assert not [
        row for row in delta.triggers
        if row["rule_type"] == "visible_liquidity_recovery_proxy"
    ]


def test_expired_parent_is_reported_without_successful_recovery() -> None:
    _, _, processor = _processor(
        "holding_1h", ("liquidity_contraction", "visible_liquidity_recovery_proxy")
    )
    for index in range(7):
        delta = processor.update(_liquidity_observation(
            processor, index * 10, capacity_support=True, cost_support=True,
        ))
    parent_id = next(
        row["event_id"] for row in delta.triggers
        if row["rule_type"] == "liquidity_contraction"
    )
    at = processor.scope_start + timedelta(seconds=1900)
    raw = {
        "depth_level_now": _signal(100.0, at, median=100.0, mad=10.0),
        "coverage_stress": _signal(0.0, at, median=1.0, mad=0.5),
        "size_cost": _signal(5.0, at, median=5.0, mad=1.0),
        "spread_now": _signal(0.0, at, median=2.0, mad=0.5),
    }
    base = {
        "depth_level_now": _base(median=100.0, mad=10.0, at=at),
        "coverage_stress": _base(median=1.0, mad=0.5, at=at),
        "size_cost": _base(median=5.0, mad=1.0, at=at),
        "spread_now": _base(median=2.0, mad=0.5, at=at),
    }
    expired = processor.update(_obs(
        processor, 1900, raw=raw, base=base,
    ))
    assert expired.expired_parent_refs == (parent_id,)
    assert not [
        row for row in expired.triggers
        if row["rule_type"] == "visible_liquidity_recovery_proxy"
    ]


def test_price_impact_is_grid_confirmed_without_backfill_and_keeps_base_time() -> None:
    _, _, processor = _processor("holding_1h", ("price_impact",))
    at = processor.scope_start + timedelta(seconds=10)
    base_time = processor.scope_start + timedelta(seconds=7)
    event = BaseEventEvidence(
        event_id="base_event_1",
        event_type="POINT_SHOCK",
        direction="upper",
        trigger_time=base_time,
        available_time=base_time,
        trigger_id="base_trigger_1",
        episode_id="base_episode_1",
        score_time=base_time,
        robust_z=3.5,
    )
    delta = processor.update(_obs(
        processor,
        10,
        raw={"price_move_fast": _signal(1.0, at)},
        base={"price_move_fast": _base(
            direction="upper",
            point=True,
            new_events=(event,),
            active_ids=("base_episode_1",),
            at=at,
        )},
    ))
    assert len(delta.triggers) == 1
    assert delta.triggers[0]["confirmed_time"] == at
    assert delta.triggers[0]["subtype"] == "point_shock"
    assert delta.evidence[0]["evidence_time"] == base_time
    assert delta.opened_episodes[0]["base_episode_id"] == "base_episode_1"


def test_cusum_only_price_impact_is_distinct_subtype() -> None:
    _, _, processor = _processor("holding_1h", ("price_impact",))
    at = processor.scope_start + timedelta(seconds=10)
    base_time = processor.scope_start + timedelta(seconds=8)
    event = BaseEventEvidence(
        event_id="base_shift",
        event_type="PERSISTENT_SHIFT",
        direction="lower",
        trigger_time=base_time,
        available_time=base_time,
        trigger_id="base_trigger_shift",
        episode_id="base_episode_shift",
        score_time=base_time,
        cusum_negative=-5.0,
    )
    delta = processor.update(_obs(
        processor,
        10,
        raw={"price_move_fast": _signal(-1.0, at)},
        base={"price_move_fast": _base(
            direction="lower",
            cusum=True,
            new_events=(event,),
            active_ids=("base_episode_shift",),
            at=at,
        )},
    ))
    assert delta.triggers[0]["subtype"] == "persistent_shift"
    assert delta.triggers[0]["direction"] == "sell"


def test_price_impact_persistence_confirmation_is_a_separate_later_event() -> None:
    _, _, processor = _processor("holding_1h", ("price_impact",))
    base_time = START + timedelta(seconds=8)
    event = BaseEventEvidence(
        event_id="base_impact",
        event_type="POINT_SHOCK",
        direction="upper",
        trigger_time=base_time,
        available_time=base_time,
        trigger_id="base_impact_trigger",
        episode_id="base_impact_episode",
        score_time=base_time,
        robust_z=3.5,
    )
    impact_trigger = None
    persistence_trigger = None
    for second in range(10, 81, 10):
        at = START + timedelta(seconds=second)
        delta = processor.update(_obs(
            processor,
            second,
            raw={
                "price_move_fast": _signal(2.0, at),
                "price_move_slow": _signal(3.0, at),
            },
            base={"price_move_fast": _base(
                direction="upper",
                point=True,
                new_events=(event,) if second == 10 else (),
                active_ids=("base_impact_episode",) if second == 10 else (),
                at=at,
            )},
        ))
        for row in delta.triggers:
            if row["trigger_kind"] == "confirmed":
                impact_trigger = row
            elif row["trigger_kind"] == "persistence_confirmed":
                persistence_trigger = row
    assert impact_trigger is not None
    assert impact_trigger["confirmed_time"] == START + timedelta(seconds=10)
    assert persistence_trigger is not None
    assert persistence_trigger["parent_event_id"] == impact_trigger["event_id"]
    assert persistence_trigger["confirmed_time"] == START + timedelta(seconds=70)
    assert persistence_trigger["subtype"] == "persistence_confirmation"


def test_price_impact_episode_closes_when_base_episode_is_no_longer_active() -> None:
    _, _, processor = _processor("holding_1h", ("price_impact",))
    base_time = START + timedelta(seconds=8)
    event = BaseEventEvidence(
        event_id="base_short",
        event_type="POINT_SHOCK",
        direction="upper",
        trigger_time=base_time,
        available_time=base_time,
        trigger_id="base_short_trigger",
        episode_id="base_short_episode",
        score_time=base_time,
        robust_z=3.2,
    )
    processor.update(_obs(
        processor,
        10,
        raw={"price_move_fast": _signal(1.0, START + timedelta(seconds=10))},
        base={"price_move_fast": _base(
            direction="upper",
            point=True,
            new_events=(event,),
            active_ids=("base_short_episode",),
            at=START + timedelta(seconds=10),
        )},
    ))
    at = START + timedelta(seconds=20)
    delta = processor.update(_obs(
        processor,
        20,
        raw={"price_move_fast": _signal(0.0, at)},
        base={"price_move_fast": _base(
            new_events=(),
            active_ids=(),
            at=at,
        )},
    ))
    assert delta.closed_episodes[0]["end_reason"] == "base_episode_ended"
    assert delta.closed_episodes[0]["duration_ms"] == 10_000


def test_activity_symmetry_and_optional_context_absence() -> None:
    _, _, processor = _processor("fast", ("activity_change",))
    for second in range(4):
        at = processor.scope_start + timedelta(seconds=second)
        delta = processor.update(_obs(
            processor,
            second,
            raw={"quote_interval_now": _signal(1.0, at)},
            base={"quote_interval_now": _base(
                direction="faster", point=True, at=at,
            )},
        ))
    assert len(delta.triggers) == 1
    assert delta.triggers[0]["direction"] == "faster"
    assert "activity_structure" not in delta.decisions[0]["supporting_items"]


def test_activity_slower_is_symmetric() -> None:
    _, _, processor = _processor("fast", ("activity_change",))
    for second in range(4):
        at = processor.scope_start + timedelta(seconds=second)
        delta = processor.update(_obs(
            processor,
            second,
            raw={"quote_interval_now": _signal(10.0, at)},
            base={"quote_interval_now": _base(
                direction="slower", discrete=True, at=at,
            )},
        ))
    assert delta.triggers[0]["direction"] == "slower"


def test_divergence_uses_raw_price_including_zero_without_base_warmup() -> None:
    _, _, processor = _processor(
        "fast", ("pressure_price_divergence_proxy",)
    )
    for second in range(4):
        at = START + timedelta(seconds=second)
        delta = processor.update(_obs(
            processor,
            second,
            raw={
                "obi_touch_now": _signal(0.6, at),
                "price_move_fast": _signal(0.0, at),
            },
            base={},
        ))
    assert delta.triggers[0]["rule_type"] == "pressure_price_divergence_proxy"
    assert delta.decisions[0]["raw_values_json"] == '{"obi_touch_now":0.6,"price_move_fast":0.0}'


def test_cross_scale_subtypes_have_independent_ids() -> None:
    _, _, processor = _processor("fast", ("cross_scale_divergence",))
    for second in range(4):
        at = processor.scope_start + timedelta(seconds=second)
        delta = processor.update(_obs(
            processor,
            second,
            raw={
                "obi_touch_now": _signal(0.3, at),
                "obi_broad": _signal(-0.3, at),
                "price_move_fast": _signal(1.0, at),
                "price_move_slow": _signal(-1.0, at),
            },
        ))
    confirmed = [row for row in delta.triggers if row["trigger_kind"] == "confirmed"]
    assert {row["subtype"] for row in confirmed} == {
        "book_space_and_time_divergence",
        "price_horizon_divergence",
    }
    assert len({row["event_id"] for row in confirmed}) == 2


def test_cross_scale_book_subtype_does_not_require_price_rows() -> None:
    _, _, processor = _processor("fast", ("cross_scale_divergence",))
    for second in range(4):
        at = START + timedelta(seconds=second)
        delta = processor.update(_obs(
            processor,
            second,
            raw={
                "obi_touch_now": _signal(0.3, at),
                "obi_broad": _signal(-0.3, at),
                # Price rows are intentionally absent. The book subtype must
                # still be decidable, while the price subtype is unavailable.
            },
        ))
    assert {
        row["subtype"] for row in delta.triggers
        if row["trigger_kind"] == "confirmed"
    } == {"book_space_and_time_divergence"}


def test_holding_cross_scale_price_requires_one_and_two_ticks() -> None:
    _, _, processor = _processor("holding_1h", ("cross_scale_divergence",))
    triggers = []
    for index in range(20):
        at = START + timedelta(seconds=index * 10)
        delta = processor.update(_obs(
            processor,
            index * 10,
            raw={
                "price_move_fast": _signal(1.0, at),
                "price_move_slow": _signal(-1.0 if index == 0 else -2.0, at),
            },
        ))
        triggers.extend(delta.triggers)
        if index == 17:
            assert not [
                row for row in triggers
                if row["subtype"] == "price_horizon_divergence"
            ]
    assert any(
        row["subtype"] == "price_horizon_divergence"
        for row in triggers
    )


def test_step7_annotation_does_not_change_base_identity() -> None:
    _, _, first = _processor(
        "fast", ("directional_pressure",), step7_enabled=True
    )
    _, _, other_processor = _processor(
        "fast", ("directional_pressure",), step7_enabled=True
    )
    step7_a = Step7Asof(
        regime_run_id="run_regime_fixture",
        model_version="model_a",
        state_id=1,
        confirmed_state_id=1,
        state_name=None,
        filtered_probabilities=(0.8, 0.2),
        event_time=START,
        available_time=START,
        asof_ref="state_ref_a",
    )
    step7_b = Step7Asof(
        regime_run_id="run_regime_fixture",
        model_version="model_b",
        state_id=0,
        confirmed_state_id=0,
        state_name=None,
        filtered_probabilities=(0.2, 0.8),
        event_time=START,
        available_time=START,
        asof_ref="state_ref_b",
    )
    first_trigger = None
    second_trigger = None
    for second in range(4):
        at = START + timedelta(seconds=second)
        raw = {"obi_touch_now": _signal(0.6, at), "obi_broad": _signal(0.0, at)}
        delta_a = first.update(_obs(first, second, raw=raw, step7=step7_a))
        delta_b = other_processor.update(_obs(
            other_processor, second, raw=raw, step7=step7_b,
        ))
        if delta_a.triggers:
            first_trigger = delta_a.triggers[0]
        if delta_b.triggers:
            second_trigger = delta_b.triggers[0]
    assert first_trigger["event_id"] == second_trigger["event_id"]
    assert first_trigger["step7_asof_ref"] == "state_ref_a"
    assert second_trigger["step7_asof_ref"] == "state_ref_b"


def test_unknown_availability_keeps_derived_times_null() -> None:
    _, _, processor = _processor("fast", ("directional_pressure",))
    triggers = []
    for second in range(4):
        at = START + timedelta(seconds=second)
        raw = {
            "obi_touch_now": _signal(0.6, at, available=False),
            "obi_broad": _signal(0.0, at, available=False),
        }
        triggers.extend(processor.update(_obs(processor, second, raw=raw)).triggers)
    assert triggers[0]["available_time"] is None
    assert triggers[0]["detected_time"] is None
    assert "availability_unverified" in triggers[0]["quality_flags"]
    assert "event_time_assumed_replay" in triggers[0]["quality_flags"]


def test_gap_censors_open_episode_and_is_not_false() -> None:
    _, _, processor = _processor("fast", ("directional_pressure",))
    for second in range(4):
        at = START + timedelta(seconds=second)
        processor.update(_obs(
            processor,
            second,
            raw={"obi_touch_now": _signal(0.6, at), "obi_broad": _signal(0.0, at)},
        ))
    delta = processor.update(_obs(
        processor,
        4,
        raw={},
        boundary_reason="gap",
    ))
    assert len(delta.closed_episodes) == 1
    assert delta.closed_episodes[0]["end_reason"] == "gap"
    assert delta.closed_episodes[0]["end_time"] is None
    assert delta.closed_episodes[0]["right_censored"] is True


def test_audit_unavailable_censors_active_episode_and_does_not_count_false() -> None:
    _, _, processor = _processor("fast", ("directional_pressure",))
    for second in range(4):
        at = START + timedelta(seconds=second)
        processor.update(_obs(
            processor,
            second,
            raw={"obi_touch_now": _signal(0.6, at), "obi_broad": _signal(0.0, at)},
        ))
    at = START + timedelta(seconds=4)
    delta = processor.update(_obs(
        processor,
        4,
        raw={"obi_touch_now": _signal(0.6, at), "obi_broad": _signal(0.0, at)},
        audit_valid=False,
    ))
    assert delta.decisions[0]["predicate"] == "UNAVAILABLE"
    assert delta.closed_episodes[0]["end_reason"] == "invalid_input"
    assert delta.closed_episodes[0]["first_false_time"] is None


def test_constant_no_signal_yields_no_events_and_empty_schema_is_valid() -> None:
    _, _, processor = _processor("fast", ("directional_pressure",))
    triggers = []
    for second in range(8):
        at = START + timedelta(seconds=second)
        delta = processor.update(_obs(
            processor,
            second,
            raw={"obi_touch_now": _signal(0.0, at), "obi_broad": _signal(0.0, at)},
        ))
        triggers.extend(delta.triggers)
    assert not triggers
    assert deltas_have_schema(empty_composite_table("decisions"))


def deltas_have_schema(table) -> bool:
    return table.schema.equals(COMPOSITE_DECISION_SCHEMA) and table.num_rows == 0


def test_scope_carry_in_preserves_event_id_and_does_not_reemit_trigger() -> None:
    resolved, compiled = resolve_composite_config_and_rules(
        _config("fast", ("directional_pressure",))
    )
    processor = CompositeProcessor(
        resolved=resolved,
        compiled=compiled,
        run_identity_hash=IDENTITY_HASH,
        instrument_id="T2503",
        trade_date="2025-01-02",
        session_id=SESSION,
        split_id="treasury_2025_q1_research_v1",
        scope_start=START,
        scope_end=START + timedelta(hours=2),
        pre_scope_replay_start=START - timedelta(seconds=10),
    )
    trigger = None
    for second in (-10, -9, -8, -7):
        at = START + timedelta(seconds=second)
        delta = processor.update(_obs(
            processor,
            second,
            raw={"obi_touch_now": _signal(0.6, at), "obi_broad": _signal(0.0, at)},
        ))
        if delta.triggers:
            trigger = delta.triggers[0]
    at = START
    carry = processor.update(_obs(
        processor,
        0,
        raw={"obi_touch_now": _signal(0.6, at), "obi_broad": _signal(0.0, at)},
    ))
    assert trigger is not None
    assert not carry.triggers
    assert len(carry.opened_episodes) == 1
    assert carry.opened_episodes[0]["event_id"] == trigger["event_id"]
    assert carry.opened_episodes[0]["left_truncated"] is True
    assert carry.opened_episodes[0]["new_start_in_scope"] is False


def test_short_scope_replays_complete_history_and_matches_long_scope_decisions() -> None:
    resolved, compiled = resolve_composite_config_and_rules(
        _config("fast", ("directional_pressure",))
    )
    long_processor = CompositeProcessor(
        resolved=resolved,
        compiled=compiled,
        run_identity_hash=IDENTITY_HASH,
        instrument_id="T2503",
        trade_date="2025-01-02",
        session_id=SESSION,
        split_id="treasury_2025_q1_research_v1",
        scope_start=START,
        scope_end=START + timedelta(hours=2),
        pre_scope_replay_start=START,
    )
    short_start = START + timedelta(seconds=3)
    short_processor = CompositeProcessor(
        resolved=resolved,
        compiled=compiled,
        run_identity_hash=IDENTITY_HASH,
        instrument_id="T2503",
        trade_date="2025-01-02",
        session_id=SESSION,
        split_id="treasury_2025_q1_research_v1",
        scope_start=short_start,
        scope_end=START + timedelta(hours=2),
        pre_scope_replay_start=START,
    )
    long_trigger = None
    short_trigger = None
    short_decisions = None
    for second in range(4):
        at = START + timedelta(seconds=second)
        raw = {
            "obi_touch_now": _signal(0.6, at),
            "obi_broad": _signal(0.0, at),
        }
        observation = CompositeObservation(
            instrument_id=long_processor.instrument_id,
            trade_date=long_processor.trade_date,
            session_id=long_processor.session_id,
            split_id=long_processor.split_id,
            grid_time=at,
            raw=raw,
            base={},
            audit_valid=True,
            quality_flags=(),
        )
        long_delta = long_processor.update(observation)
        short_delta = short_processor.update(observation)
        if long_delta.triggers:
            long_trigger = long_delta.triggers[0]
        if short_delta.triggers:
            short_trigger = short_delta.triggers[0]
        if second == 3:
            short_decisions = short_delta.decisions
    assert long_trigger is not None
    assert short_trigger is not None
    assert short_trigger["event_id"] == long_trigger["event_id"]
    assert short_trigger["confirmed_time"] == long_trigger["confirmed_time"]
    assert short_decisions
    assert any(
        row["predicate"] == "TRUE" and row["direction"] == "buy"
        for row in short_decisions
    )


def test_scope_end_boundary_censors_open_episode_at_exclusive_end() -> None:
    _, _, processor = _processor("fast", ("directional_pressure",))
    for second in range(4):
        at = START + timedelta(seconds=second)
        processor.update(_obs(
            processor,
            second,
            raw={"obi_touch_now": _signal(0.6, at), "obi_broad": _signal(0.0, at)},
        ))
    boundary = processor.update(_obs(
        processor,
        7200,
        raw={},
        boundary_reason="scope_end",
    ))
    assert boundary.closed_episodes[0]["end_reason"] == "scope_end"
    assert boundary.closed_episodes[0]["censor_time"] == START + timedelta(hours=2)


def test_checkpoint_restore_is_exact_and_rejects_identity_drift() -> None:
    resolved, compiled, original = _processor("fast", ("directional_pressure",))
    for second in range(3):
        at = START + timedelta(seconds=second)
        original.update(_obs(
            original,
            second,
            raw={"obi_touch_now": _signal(0.6, at), "obi_broad": _signal(0.0, at)},
        ))
    checkpoint = original.snapshot()
    restored = CompositeProcessor.restore(
        checkpoint, resolved=resolved, compiled=compiled,
    )
    at = START + timedelta(seconds=3)
    delta = restored.update(_obs(
        restored,
        3,
        raw={"obi_touch_now": _signal(0.6, at), "obi_broad": _signal(0.0, at)},
    ))
    assert len(delta.triggers) == 1
    assert delta.triggers[0]["confirmed_time"] == at
    broken = dict(checkpoint)
    broken["config_hash"] = "sha256:" + "f" * 64
    with pytest.raises(Exception, match="config hash changed"):
        CompositeProcessor.restore(broken, resolved=resolved, compiled=compiled)


def test_checkpoint_restore_preserves_active_episode_and_end_timer() -> None:
    resolved, compiled, original = _processor("fast", ("directional_pressure",))
    for second in range(4):
        at = START + timedelta(seconds=second)
        original.update(_obs(
            original,
            second,
            raw={"obi_touch_now": _signal(0.6, at), "obi_broad": _signal(0.0, at)},
        ))
    at = START + timedelta(seconds=4)
    original.update(_obs(
        original,
        4,
        raw={"obi_touch_now": _signal(0.0, at), "obi_broad": _signal(0.0, at)},
    ))
    restored = CompositeProcessor.restore(
        original.snapshot(), resolved=resolved, compiled=compiled,
    )
    at = START + timedelta(seconds=5)
    delta = restored.update(_obs(
        restored,
        5,
        raw={"obi_touch_now": _signal(0.0, at), "obi_broad": _signal(0.0, at)},
    ))
    assert len(delta.closed_episodes) == 1
    assert delta.closed_episodes[0]["end_reason"] == "natural_end"
    assert delta.closed_episodes[0]["first_false_time"] == START + timedelta(seconds=4)
    assert delta.closed_episodes[0]["end_time"] == START + timedelta(seconds=5)


def test_composite_tables_have_schema_complete_empty_outputs() -> None:
    for alias, schema in COMPOSITE_TABLE_SCHEMAS.items():
        table = empty_composite_table(alias)
        assert table.schema.equals(schema)
        assert table.num_rows == 0
    with pytest.raises(ValueError, match="unknown composite table"):
        empty_composite_table("missing")
