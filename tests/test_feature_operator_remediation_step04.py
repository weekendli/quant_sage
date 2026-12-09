"""Correct-behavior regressions for the Step 04 A1/A3/A4/A5 remediation."""

from __future__ import annotations

from datetime import UTC, datetime, timedelta
from typing import Any

import pyarrow.parquet as pq
import pytest

from quantsage_discovery.core import Registry
from quantsage_discovery.core.artifacts import artifact_path
from quantsage_discovery.core.errors import ArtifactValidationError
from quantsage_discovery.research.business_windows import (
    BUSINESS_AUDIT_SCHEMA_V2,
    BUSINESS_AUDIT_SCHEMA_VERSION,
    BUSINESS_AUDIT_SCHEMA_VERSION_V2,
    CATALOG_VERSION,
    FORMULA_REF,
    IMPLEMENTATION_VERSION,
    business_catalog_entries,
    business_template_documents,
    compute_business_window,
    ensure_dispatch_supported,
    register_business_catalog,
    validate_business_audit_parquet_v2,
)
from quantsage_discovery.research.errors import ResearchValidationError
from quantsage_discovery.research.feature_schemas import normalize_duration
from quantsage_discovery.research.l2_primitives import (
    CATALOG_VERSION as PRIMITIVE_VERSION,
)
from quantsage_discovery.research.l2_primitives import register_l2_primitive_catalog
from quantsage_discovery.research.providers import make_feature_values_table
from quantsage_discovery.research.service import ResearchService
from tests.research_catalog_fixtures import feature_set_document
from tests.research_execution_fixtures import make_execution_environment
from tests.research_planning_fixtures import (
    make_plan_request,
    make_planning_study_document,
    split_ref_from_fixture,
)

START = datetime(2026, 1, 5, 1, 30, tzinfo=UTC)
SESSION = "CN_STOCK:2026-01-05:continuous_morning"


def _table(rows: list[tuple[float, float | None]]) -> Any:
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
    template: str,
    *,
    lookback: str,
    max_age: str | None = None,
    parameters: dict[str, Any] | None = None,
) -> dict[str, Any]:
    policy = {"lookback": normalize_duration(lookback, "lookback")}
    if max_age is not None:
        policy["max_endpoint_age"] = normalize_duration(max_age, "max_endpoint_age")
    return {
        "template_ref": f"business_{template}@{CATALOG_VERSION}",
        "parameters": parameters or {},
        "time_policy": policy,
    }


def _partition(start: float, end: float) -> dict[str, Any]:
    return {
        "start": (START + timedelta(seconds=start)).isoformat(),
        "end": (START + timedelta(seconds=end)).isoformat(),
        "exchange": "CFFEX",
        "instrument_id": "T2603",
        "trade_date": START.date().isoformat(),
        "session_id": SESSION,
    }


def _context(
    dependency_fields: dict[str, set[str]],
    gap_events: list[dict[str, Any]] | None = None,
) -> dict[str, Any]:
    return {
        "session_start": (START - timedelta(seconds=30)).isoformat(),
        "authorized_start": (START - timedelta(seconds=30)).isoformat(),
        "dependency_fields": dependency_fields,
        "gap_events": gap_events or [],
        "gap_manifest_ref": {
            "uri": "file:///frozen/gap_manifest.json",
            "content_hash": "sha256:" + "b" * 64,
        },
        "warning_flags": {},
    }


def _gap(
    second: float,
    fields: list[str],
    *,
    event_id: str,
    boundary: str = "point",
    end_second: float | None = None,
) -> dict[str, Any]:
    at = START + timedelta(seconds=second)
    end = START + timedelta(seconds=end_second) if end_second is not None else at
    return {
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
        "affected_fields": fields,
        "evidence_record_id": f"record-{event_id}",
    }


FLOW_FIELDS = {
    "buy": {"BUYVOL"},
    "sell": {"SELLVOL"},
    "buy_reset": {"BUYVOL"},
    "sell_reset": {"SELLVOL"},
    "depth": {
        "bid_price_1", "bid_price_2", "bid_price_3", "bid_price_4", "bid_price_5",
        "ask_price_1", "ask_price_2", "ask_price_3", "ask_price_4", "ask_price_5",
        "bid_size_1", "bid_size_2", "bid_size_3", "bid_size_4", "bid_size_5",
        "ask_size_1", "ask_size_2", "ask_size_3", "ask_size_4", "ask_size_5",
    },
    "mid": {"bid_price_1", "ask_price_1"},
    "tick": {"tick_size"},
    "volume": {"TRADEVOLUME"},
}


def _flow_inputs() -> dict[str, dict[str, Any]]:
    resets = _table([(0, 0), (20, 0)])
    return {
        "buy": {"table": _table([(8, 100), (10, None), (20, 120)])},
        "sell": {"table": _table([(8, 200), (10, None), (20, 210)])},
        "buy_reset": {"table": resets},
        "sell_reset": {"table": resets},
        "depth": {"table": _table([(15, 10), (20, 30)])},
        "mid": {"table": _table([(8, 100), (10, None), (20, 102)])},
        "tick": {"table": _table([(8, 0.25), (20, 0.25)])},
    }


def test_step04_remediation_versions_are_new_and_distinct() -> None:
    assert CATALOG_VERSION == "3.0.0"
    assert IMPLEMENTATION_VERSION == "business_windows_v3"
    assert FORMULA_REF == "gov_bond_l2_business_windows@3"
    assert BUSINESS_AUDIT_SCHEMA_VERSION == "business_window_audit_v3"
    assert len(business_catalog_entries()) == 432
    assert all(
        entry["template_ref"].endswith("@3.0.0")
        for entry in business_catalog_entries()
    )


def test_f10_dimensionless_f12_ticks_epsilon_dimensionless_and_roles_exclude_volume() -> None:
    templates = {
        document["template_id"].removeprefix("business_"): document
        for document in business_template_documents()
    }
    assert templates["volume_to_depth"]["unit"] == "dimensionless"
    assert templates["flow_impact_eff"]["unit"] == "ticks"
    assert "normalized-flow" in templates["flow_impact_eff"]["description"]
    epsilon = templates["flow_impact_eff"]["parameters_schema"]["properties"]["epsilon"]
    assert epsilon["unit"] == "dimensionless"

    requirements = templates["flow_impact_eff"]["source_requirements"]
    expected_roles = {
        "buy", "sell", "buy_reset", "sell_reset", "depth", "mid", "tick",
    }
    assert set(requirements["input_roles"]) == expected_roles
    assert set(requirements["input_units"]) == expected_roles
    assert "volume" not in requirements["input_roles"]
    assert "volume" not in requirements["input_units"]
    assert templates["volume_to_depth"]["source_requirements"]["input_units"] == {
        "volume": "source_size_unit",
        "depth": "source_size_unit",
    }


def test_f11_bridges_actual_mid_match_to_nominal_start_with_field_scope() -> None:
    mid = _table([(8, 100), (20, 101)])
    tick = _table([(8, 0.005), (20, 0.005)])
    feature = _feature("mid_move_ticks", lookback="10s", max_age="5s")
    partition = _partition(20, 21)
    fields = {"mid": {"bid_price_1", "ask_price_1"}, "tick": {"tick_size"}}

    crossed = compute_business_window(
        feature,
        {"mid": {"table": mid}, "tick": {"table": tick}},
        partition,
        context=_context(
            fields,
            [_gap(9, ["bid_price_1"], event_id="mid-bridge-gap")],
        ),
    )
    assert crossed.values["value"].to_pylist() == [None]
    assert crossed.audit["invalid_reason"].to_pylist() == ["KNOWN_SOURCE_GAP"]
    assert crossed.audit["source_gap_event_ids"].to_pylist() == [["mid-bridge-gap"]]

    control = compute_business_window(
        feature,
        {"mid": {"table": mid}, "tick": {"table": tick}},
        partition,
        context=_context(fields),
    )
    assert control.values["value"].to_pylist() == [pytest.approx(200.0)]

    unrelated = compute_business_window(
        feature,
        {"mid": {"table": mid}, "tick": {"table": tick}},
        partition,
        context=_context(
            fields,
            [_gap(9, ["TRADEVOLUME"], event_id="volume-bridge-gap")],
        ),
    )
    assert unrelated.values["value"].to_pylist() == [pytest.approx(200.0)]
    assert unrelated.audit["invalid_reason"].to_pylist() == [None]

    after_current = compute_business_window(
        feature,
        {"mid": {"table": mid}, "tick": {"table": tick}},
        partition,
        context=_context(
            fields,
            [_gap(20.5, ["bid_price_1"], event_id="future-gap")],
        ),
    )
    assert after_current.values["value"].to_pylist() == [pytest.approx(200.0)]


def test_bridge_gap_boundaries_warnings_conflicts_and_identity_are_conservative() -> None:
    mid = _table([(8, 100), (20, 101)])
    tick = _table([(8, 0.005), (20, 0.005)])
    feature = _feature("mid_move_ticks", lookback="10s", max_age="5s")
    partition = _partition(20, 21)
    fields = {"mid": {"bid_price_1", "ask_price_1"}, "tick": {"tick_size"}}

    at_match = compute_business_window(
        feature,
        {"mid": {"table": mid}, "tick": {"table": tick}},
        partition,
        context=_context(
            fields,
            [_gap(8, ["bid_price_1"], event_id="same-time-conflict")],
        ),
    )
    assert at_match.values["value"].to_pylist() == [None]
    assert at_match.audit["invalid_reason"].to_pylist() == ["KNOWN_SOURCE_GAP"]

    interval = {
        **_gap(
            8.5,
            ["bid_price_1"],
            event_id="closed-open-bridge",
            boundary="closed_open",
            end_second=9.5,
        ),
        "evidence_record_id": "record-closed-open-bridge",
    }
    crossed = compute_business_window(
        feature,
        {"mid": {"table": mid}, "tick": {"table": tick}},
        partition,
        context=_context(fields, [interval]),
    )
    assert crossed.values["value"].to_pylist() == [None]
    assert crossed.audit["invalid_reason"].to_pylist() == ["KNOWN_SOURCE_GAP"]

    warning = {
        **_gap(9, ["bid_price_1"], event_id="warning-only"),
        "reason_codes": ["TRADEVOLUME_TURNOVER_MISMATCH"],
    }
    warned = compute_business_window(
        feature,
        {"mid": {"table": mid}, "tick": {"table": tick}},
        partition,
        context=_context(fields, [warning]),
    )
    assert warned.values["value"].to_pylist() == [pytest.approx(200.0)]
    assert warned.audit["invalid_reason"].to_pylist() == [None]

    isolated = []
    for second, instrument, trade_date, session in (
        (9, "T2606", "2026-01-05", SESSION),
        (9, "T2603", "2026-01-06", SESSION),
        (9, "T2603", "2026-01-05", "CN_STOCK:2026-01-05:continuous_afternoon"),
    ):
        event = _gap(second, ["bid_price_1"], event_id=f"isolated-{len(isolated)}")
        event["instrument_id"] = instrument
        event["trade_date"] = trade_date
        event["session_id"] = session
        isolated.append(event)
    unaffected = compute_business_window(
        feature,
        {"mid": {"table": mid}, "tick": {"table": tick}},
        partition,
        context=_context(fields, isolated),
    )
    assert unaffected.values["value"].to_pylist() == [pytest.approx(200.0)]
    assert unaffected.audit["invalid_reason"].to_pylist() == [None]

    no_authorized_history = compute_business_window(
        feature,
        {"mid": {"table": mid}, "tick": {"table": tick}},
        partition,
        context={
            **_context(fields),
            "authorized_start": (START + timedelta(seconds=10.5)).isoformat(),
        },
    )
    assert no_authorized_history.values["value"].to_pylist() == [None]
    assert no_authorized_history.audit["invalid_reason"].to_pylist() == [
        "HISTORY_INSUFFICIENT",
    ]


def test_f09_bridges_each_cumulative_endpoint_and_keeps_reset_baselines() -> None:
    inputs = {
        "buy": {"table": _table([(8, 100), (10, None), (20, 120)])},
        "sell": {"table": _table([(8, 200), (10, None), (20, 205)])},
        "buy_reset": {"table": _table([(4, 1), (0, 0), (20, 0)])},
        "sell_reset": {"table": _table([(0, 0), (20, 0)])},
    }
    feature = _feature("active_flow_imb", lookback="10s", max_age="5s")
    partition = _partition(20, 21)
    reset_before_match = compute_business_window(
        feature,
        inputs,
        partition,
        context=_context(FLOW_FIELDS),
    )
    assert reset_before_match.values["value"].to_pylist() == [pytest.approx(0.6)]

    inputs["buy_reset"] = {"table": _table([(0, 0), (9, 1), (20, 0)])}
    crossed = compute_business_window(
        feature,
        inputs,
        partition,
        context=_context(FLOW_FIELDS),
    )
    assert crossed.values["value"].to_pylist() == [None]
    assert crossed.audit["invalid_reason"].to_pylist() == ["WINDOW_RESET"]

    inputs["buy_reset"] = {"table": _table([(0, 0), (20, 0)])}
    crossed = compute_business_window(
        feature,
        inputs,
        partition,
        context=_context(
            FLOW_FIELDS,
            [_gap(9, ["BUYVOL"], event_id="buy-bridge-gap")],
        ),
    )
    assert crossed.values["value"].to_pylist() == [None]
    assert crossed.audit["invalid_reason"].to_pylist() == ["KNOWN_SOURCE_GAP"]
    assert crossed.audit["source_gap_event_ids"].to_pylist() == [["buy-bridge-gap"]]

    crossed_sell = compute_business_window(
        feature,
        inputs,
        partition,
        context=_context(
            FLOW_FIELDS,
            [_gap(9, ["SELLVOL"], event_id="sell-bridge-gap")],
        ),
    )
    assert crossed_sell.values["value"].to_pylist() == [None]
    assert crossed_sell.audit["invalid_reason"].to_pylist() == ["KNOWN_SOURCE_GAP"]

    unrelated = compute_business_window(
        feature,
        inputs,
        partition,
        context=_context(
            FLOW_FIELDS,
            [_gap(9, ["TRADEVOLUME"], event_id="volume-only-gap")],
        ),
    )
    assert unrelated.values["value"].to_pylist() == [pytest.approx(0.6)]


def test_f12_bridges_buy_sell_and_mid_and_does_not_consume_volume() -> None:
    feature = _feature("flow_impact_eff", lookback="10s", max_age="5s")
    partition = _partition(20, 21)
    inputs = _flow_inputs()
    control = compute_business_window(
        feature,
        inputs,
        partition,
        context=_context(FLOW_FIELDS),
    )
    assert control.values["value"].to_pylist() == [pytest.approx(16.0)]
    assert control.audit["n_total"].to_pylist() == [2]
    assert control.audit["n_valid"].to_pylist() == [2]
    assert control.audit["valid_ratio"].to_pylist() == [pytest.approx(1.0)]

    with_irrelevant_volume = compute_business_window(
        feature,
        {**inputs, "volume": {"table": _table([(20, None)])}},
        partition,
        context=_context(
            FLOW_FIELDS,
            [_gap(9, ["TRADEVOLUME"], event_id="f12-volume-gap")],
        ),
    )
    assert with_irrelevant_volume.values["value"].to_pylist() == [pytest.approx(16.0)]
    assert with_irrelevant_volume.audit["invalid_reason"].to_pylist() == [None]
    assert with_irrelevant_volume.audit["n_total"].to_pylist() == [2]
    assert with_irrelevant_volume.audit["n_valid"].to_pylist() == [2]

    for fields, event_id in (
        (["BUYVOL"], "f12-buy-gap"),
        (["SELLVOL"], "f12-sell-gap"),
        (["bid_price_1"], "f12-mid-gap"),
    ):
        crossed = compute_business_window(
            feature,
            inputs,
            partition,
            context=_context(
                FLOW_FIELDS,
                [_gap(9, fields, event_id=event_id)],
            ),
        )
        assert crossed.values["value"].to_pylist() == [None]
        assert crossed.audit["invalid_reason"].to_pylist() == ["KNOWN_SOURCE_GAP"]
        assert crossed.audit["source_gap_event_ids"].to_pylist() == [[event_id]]


def test_f12_depth_audit_counts_real_window_observations() -> None:
    inputs = _flow_inputs()
    inputs["depth"] = {"table": _table([(15, 10), (20, None)])}
    output = compute_business_window(
        _feature("flow_impact_eff", lookback="10s", max_age="5s"),
        inputs,
        _partition(20, 21),
        context=_context(FLOW_FIELDS),
    )
    assert output.audit["n_total"].to_pylist() == [2]
    assert output.audit["n_valid"].to_pylist() == [1]
    assert output.audit["valid_ratio"].to_pylist() == [pytest.approx(0.5)]
    assert output.values["value"].to_pylist() == [pytest.approx(8.0)]


def test_f12_gap_on_formula_input_still_invalidates_and_lineage_survives() -> None:
    gap = _gap(
        15,
        ["bid_price_2"],
        event_id="depth-window-gap",
        boundary="closed_open",
        end_second=16,
    )
    output = compute_business_window(
        _feature("flow_impact_eff", lookback="10s", max_age="5s"),
        _flow_inputs(),
        _partition(20, 21),
        context=_context(FLOW_FIELDS, [gap]),
    )
    assert output.values["value"].to_pylist() == [None]
    assert output.audit["invalid_reason"].to_pylist() == ["KNOWN_SOURCE_GAP"]
    assert output.audit["source_gap_event_ids"].to_pylist() == [["depth-window-gap"]]
    assert output.audit["source_gap_evidence_record_ids"].to_pylist() == [
        ["record-depth-window-gap"],
    ]


def test_f10_keeps_its_own_volume_gap_dependency() -> None:
    output = compute_business_window(
        _feature("volume_to_depth", lookback="10s"),
        {
            "volume": {"table": _table([(15, 2), (20, 3)])},
            "depth": {"table": _table([(15, 10), (20, 30)])},
        },
        _partition(20, 21),
        context=_context(
            FLOW_FIELDS,
            [_gap(18, ["TRADEVOLUME"], event_id="f10-volume-gap")],
        ),
    )
    assert output.values["value"].to_pylist() == [None]
    assert output.audit["invalid_reason"].to_pylist() == ["KNOWN_SOURCE_GAP"]


def test_new_f12_recipe_freezes_without_a_volume_dependency(tmp_path) -> None:
    registry = Registry(tmp_path / "research.duckdb")
    try:
        service = ResearchService(registry)
        register_l2_primitive_catalog(service)
        register_business_catalog(service)

        def primitive(item_id: str, template_id: str) -> dict[str, Any]:
            return {
                "item_id": item_id,
                "alias": item_id,
                "recipe": {
                    "template_ref": f"{template_id}@{PRIMITIVE_VERSION}",
                    "step": 3,
                    "parameters": {},
                },
            }

        items = [
            primitive("buy", "l2_active_buy_cumulative"),
            primitive("sell", "l2_active_sell_cumulative"),
            primitive("buy_reset", "l2_buy_cumulative_reset"),
            primitive("sell_reset", "l2_sell_cumulative_reset"),
            primitive("depth", "l2_depth_ref_5"),
            primitive("mid", "l2_mid"),
            primitive("tick", "l2_tick_size"),
            {
                "item_id": "f12",
                "alias": "F12",
                "recipe": {
                    "template_ref": "business_flow_impact_eff@3.0.0",
                    "step": 4,
                    "parameters": {"epsilon": "0.000000000001"},
                    "lookback": "1m",
                    "max_endpoint_age": "5s",
                    "inputs": {
                        role: {"item_id": role}
                        for role in (
                            "buy", "sell", "buy_reset", "sell_reset",
                            "depth", "mid", "tick",
                        )
                    },
                },
            },
        ]
        document = feature_set_document(
            feature_set_id="f12_without_volume",
            items=items,
        )
        draft = service.save_feature_set(document)
        frozen = service.freeze_feature_set(
            "f12_without_volume@1",
            expected_revision=draft["draft_revision"],
        )
        output = next(
            output
            for item in frozen["resolved_items"]
            if item["item_id"] == "f12"
            for output in item["outputs"]
        )
        feature = service.get_feature(output["feature_ref"])
        assert feature["unit"] == "ticks"
        assert feature["implementation"]["implementation_version"] == "business_windows_v3"
        assert {binding["role"] for binding in feature["input_bindings"]} == {
            "buy", "sell", "buy_reset", "sell_reset", "depth", "mid", "tick",
        }
        assert len(feature["input_feature_refs"]) == 7
    finally:
        registry.close()


def test_old_business_implementation_is_rejected_without_hiding_history(tmp_path) -> None:
    with pytest.raises(
        ArtifactValidationError,
        match="Historical completed results remain queryable",
    ):
        ensure_dispatch_supported({
            "implementation": {"implementation_version": "business_windows_v2"},
        })

    path = tmp_path / "business-audit-v2.parquet"
    audit = BUSINESS_AUDIT_SCHEMA_V2.empty_table()
    pq.write_table(audit, path)
    validate_business_audit_parquet_v2(path)
    assert BUSINESS_AUDIT_SCHEMA_VERSION_V2 == "business_window_audit_v2"


def test_f12_volume_role_cannot_be_smuggled_into_new_recipe(tmp_path) -> None:
    registry = Registry(tmp_path / "research.duckdb")
    try:
        service = ResearchService(registry)
        register_l2_primitive_catalog(service)
        register_business_catalog(service)

        def primitive(item_id: str, template_id: str) -> dict[str, Any]:
            return {
                "item_id": item_id,
                "alias": item_id,
                "recipe": {
                    "template_ref": f"{template_id}@{PRIMITIVE_VERSION}",
                    "step": 3,
                    "parameters": {},
                },
            }

        document = feature_set_document(
            feature_set_id="f12_bad_volume",
            items=[
                primitive("buy", "l2_active_buy_cumulative"),
                primitive("sell", "l2_active_sell_cumulative"),
                primitive("buy_reset", "l2_buy_cumulative_reset"),
                primitive("sell_reset", "l2_sell_cumulative_reset"),
                primitive("volume", "l2_trade_volume_interval"),
                primitive("depth", "l2_depth_ref_5"),
                primitive("mid", "l2_mid"),
                primitive("tick", "l2_tick_size"),
                {
                    "item_id": "f12",
                    "alias": "F12",
                    "recipe": {
                        "template_ref": "business_flow_impact_eff@3.0.0",
                        "step": 4,
                        "parameters": {},
                        "lookback": "1m",
                        "max_endpoint_age": "5s",
                        "inputs": {
                            role: {"item_id": role}
                            for role in (
                                "buy", "sell", "buy_reset", "sell_reset",
                                "volume", "depth", "mid", "tick",
                            )
                        },
                    },
                },
            ],
        )
        draft = service.save_feature_set(document)
        with pytest.raises(ResearchValidationError, match="recipe input roles must be exactly"):
            service.freeze_feature_set(
                "f12_bad_volume@1",
                expected_revision=draft["draft_revision"],
            )
    finally:
        registry.close()


def _register_role_templates(service: ResearchService, *, include_volume: bool) -> None:
    roles = {
        "buy": ("source_size_unit", "active_buy_cumulative"),
        "sell": ("source_size_unit", "active_sell_cumulative"),
        "buy_reset": ("boolean", "buy_cumulative_reset"),
        "sell_reset": ("boolean", "sell_cumulative_reset"),
        "depth": ("source_size_unit", "depth_ref_5"),
        "mid": ("quoted_price_unit", "mid"),
        "tick": ("quoted_price_unit", "tick_size"),
    }
    if include_volume:
        roles["volume"] = ("source_size_unit", "trade_volume_interval")
    for role, (unit, primitive_id) in roles.items():
        service.register_template({
            "schema_version": "feature_template_v1",
            "template_id": f"synthetic_{role}",
            "version": 1,
            "name": f"Synthetic {role}",
            "description": f"Synthetic execution role for {role}.",
            "formula_ref": f"synthetic.role.{role}@1",
            "provider_ref": "arith@1",
            "parameters_schema": {
                "type": "object",
                "properties": {"scale": {"type": "number"}},
                "required": ["scale"],
                "additionalProperties": False,
            },
            "defaults": {},
            "output_schema": {"value": "float64"},
            "unit": unit,
            "status": "ready",
            "step": 3,
            "kind": "primitive",
            "family": "synthetic_business_input",
            "time_policy": {},
            "source_requirements": {"primitive_id": primitive_id},
            "validity": {},
        })


def _business_execution_document(
    *,
    feature_set_id: str,
    template_ref: str,
    include_volume: bool,
) -> dict[str, Any]:
    scales = {
        "buy": 100.0,
        "sell": 10.0,
        "buy_reset": 0.0,
        "sell_reset": 0.0,
        "depth": 10.0,
        "mid": 50.0,
        "tick": 0.125,
    }
    if include_volume:
        scales["volume"] = 1.0
    items = [
        {
            "item_id": role,
            "alias": role,
            "recipe": {
                "template_ref": f"synthetic_{role}@1",
                "step": 3,
                "parameters": {"scale": scale},
            },
        }
        for role, scale in scales.items()
    ]
    items.append({
        "item_id": "f12",
        "alias": "F12",
        "recipe": {
            "template_ref": template_ref,
            "step": 4,
            "parameters": {"epsilon": "0.000000000001"},
            "lookback": "10s",
            "max_endpoint_age": "5s",
            "inputs": {
                role: {"item_id": role}
                for role in scales
            },
        },
    })
    return feature_set_document(feature_set_id=feature_set_id, items=items)


def _freeze(service: ResearchService, document: dict[str, Any]) -> dict[str, Any]:
    draft = service.save_feature_set(document)
    return service.freeze_feature_set(
        f"{document['feature_set_id']}@{document['version']}",
        expected_revision=draft["draft_revision"],
    )


def _submit_and_execute(
    service: ResearchService,
    *,
    source,
    feature_set_ref: str,
    study_id: str,
    request_key: str,
) -> dict[str, Any]:
    study = service.create_study(make_planning_study_document(
        study_id=study_id,
        feature_set_ref=feature_set_ref,
    ))
    request = make_plan_request(
        split_ref_from_fixture(source),
        study_id=study["study_id"],
        feature_set_ref=feature_set_ref,
        selected_item_ids=["f12"],
        include_selection=True,
    )
    plan = service.plan_run(request)
    submitted = service.submit_run(
        request,
        request_key=request_key,
        expected_plan_hash=plan["plan_hash"],
    )
    return service.execute_run(submitted["run_id"])


def test_f12_v3_executes_caches_and_old_v2_recomputation_is_diagnostic(tmp_path) -> None:
    registry, service, source, _, _ = make_execution_environment(tmp_path)
    try:
        _register_role_templates(service, include_volume=False)
        register_business_catalog(service)
        current_set = _freeze(
            service,
            _business_execution_document(
                feature_set_id="f12_v3_execution",
                template_ref=f"business_flow_impact_eff@{CATALOG_VERSION}",
                include_volume=False,
            ),
        )
        first = _submit_and_execute(
            service,
            source=source,
            feature_set_ref=f"{current_set['feature_set_id']}@{current_set['version']}",
            study_id="f12_v3_execution_study",
            request_key="f12-v3-first",
        )
        first_work = next(
            work for work in first["item_executions"]
            if work["item_ids"] == ["f12"]
        )
        assert first_work["state"] == "SUCCEEDED"
        result = registry.get_feature_result(first_work["result_refs"][0])
        value_ref = next(
            artifact["artifact_ref"]
            for artifact in result["artifacts"]
            if artifact["artifact_ref"]["artifact_type"] == "feature_values"
        )
        values = pq.read_table(artifact_path(value_ref["uri"]))["value"].to_pylist()
        assert values[0] is None
        assert values[1] == pytest.approx(400.0 / 9.0, rel=1e-12, abs=1e-12)

        source_ref = source.document["source_id"] + "@" + str(source.document["version"])
        request = make_plan_request(
            split_ref_from_fixture(source),
            study_id="f12_v3_execution_study",
            feature_set_ref=f"{current_set['feature_set_id']}@{current_set['version']}",
            source_refs=(source_ref,),
            selected_item_ids=["f12"],
            include_selection=True,
        )
        second_plan = service.plan_run(request)
        second_submission = service.submit_run(
            request,
            request_key="f12-v3-second",
            expected_plan_hash=second_plan["plan_hash"],
        )
        second = service.execute_run(second_submission["run_id"])
        second_work = next(
            work for work in second["item_executions"]
            if work["item_ids"] == ["f12"]
        )
        assert second_work["state"] == "CACHED"
        assert second_work["result_refs"] == first_work["result_refs"]

        old_provider = {
            "schema_version": "provider_v1",
            "provider_id": "quantsage_business_windows",
            "version": "2.0.0",
            "provider_key": "builtin.business_windows",
            "implementation_version": "business_windows_v2",
            "supported_steps": [4],
        }
        service.register_provider(old_provider)
        old_template = next(
            document for document in business_template_documents()
            if document["template_id"] == "business_flow_impact_eff"
        )
        old_template = {
            **old_template,
            "version": "2.0.0",
            "provider_ref": "quantsage_business_windows@2.0.0",
            "formula_ref": "gov_bond_l2_business_windows@2",
        }
        service.register_template(old_template)
        old_set = _freeze(
            service,
            _business_execution_document(
                feature_set_id="f12_v2_recompute",
                template_ref="business_flow_impact_eff@2.0.0",
                include_volume=False,
            ),
        )
        old_run = _submit_and_execute(
            service,
            source=source,
            feature_set_ref=f"{old_set['feature_set_id']}@{old_set['version']}",
            study_id="f12_v2_recompute_study",
            request_key="f12-v2-recompute",
        )
        old_work = next(
            work for work in old_run["item_executions"]
            if work["item_ids"] == ["f12"]
        )
        assert old_work["state"] == "BLOCKED"
        old_stage = registry.get_stage_run_by_id(old_work["stage_run_id"])
        assert old_stage["error"]["code"] == "UNSUPPORTED_IMPLEMENTATION_VERSION"
        error_text = old_stage["error"]["message"]
        assert "business_windows_v2" in error_text
        assert "UNSUPPORTED_IMPLEMENTATION_VERSION" in error_text
    finally:
        registry.close()
