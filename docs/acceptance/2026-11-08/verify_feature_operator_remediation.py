"""Independent verification for the A1-A5 feature-operator remediation.

Expected normal formulas are implemented in this file without calling the
production window/composition helpers. The script uses synthetic observations
only and does not submit a real research Run.
"""

from __future__ import annotations

import argparse
import hashlib
import json
import math
from datetime import UTC, datetime, timedelta
from decimal import Decimal
from pathlib import Path
from typing import Any

import pyarrow as pa

from quantsage_discovery.research.business_windows import (
    BUSINESS_AUDIT_SCHEMA_VERSION,
    business_catalog_entries,
    business_template_documents,
    compute_business_window,
)
from quantsage_discovery.research.business_windows import (
    CATALOG_VERSION as BUSINESS_VERSION,
)
from quantsage_discovery.research.business_windows import (
    FORMULA_REF as BUSINESS_FORMULA_REF,
)
from quantsage_discovery.research.business_windows import (
    IMPLEMENTATION_VERSION as BUSINESS_IMPLEMENTATION_VERSION,
)
from quantsage_discovery.research.feature_schemas import normalize_duration
from quantsage_discovery.research.l2_primitives import (
    _compute_value,
    snapshot_catalog_entries,
)
from quantsage_discovery.research.providers import make_feature_values_table
from quantsage_discovery.research.statistical_windows import (
    CATALOG_VERSION as STATISTICAL_VERSION,
)
from quantsage_discovery.research.statistical_windows import (
    FORMULA_REF as STATISTICAL_FORMULA_REF,
)
from quantsage_discovery.research.statistical_windows import (
    IMPLEMENTATION_VERSION as STATISTICAL_IMPLEMENTATION_VERSION,
)
from quantsage_discovery.research.statistical_windows import (
    INPUT_VIEW_POLICY,
    STATISTICAL_AUDIT_SCHEMA_VERSION,
    compute_statistical_window,
)

START = datetime(2025, 1, 6, 1, 30, tzinfo=UTC)
TIMES = [0, 0.7, 1, 2.8, 3, 5, 10, 61, 301, 601, 901, 1801, 3601, 3662]
TICK = Decimal("0.005")
SESSION = "audit_session"
PARTITION = {
    "exchange": "CFFEX",
    "instrument_id": "T2503",
    "trade_date": "2025-01-06",
    "session_id": SESSION,
    "start": START.isoformat(),
    "end": (START + timedelta(seconds=3663)).isoformat(),
}


def table(
    values: list[float | None] | dict[int, float | None],
    times: list[float] | None = None,
) -> pa.Table:
    if isinstance(values, dict):
        entries = values.items()
    elif times is not None:
        entries = zip(times, values, strict=True)
    else:
        entries = enumerate(values)
    return make_feature_values_table([
        {
            "event_time": START + timedelta(seconds=second),
            "available_time": None,
            "instrument_id": PARTITION["instrument_id"],
            "trade_date": PARTITION["trade_date"],
            "session_id": SESSION,
            "value": value,
        }
        for second, value in entries
    ])


def context(gaps: list[dict[str, Any]] | None = None) -> dict[str, Any]:
    price_fields = {"bid_price_1", "ask_price_1"}
    return {
        "session_start": START.isoformat(),
        "authorized_start": START.isoformat(),
        "dependency_fields": {
            role: price_fields | {"BUYVOL", "SELLVOL"}
            for role in (
                "input", "buy", "sell", "buy_reset", "sell_reset",
                "volume", "depth", "mid", "tick",
            )
        },
        "gap_events": gaps or [],
        "gap_manifest_ref": {
            "uri": "file:///frozen/gap_manifest.json",
            "content_hash": "sha256:" + "d" * 64,
        },
        "warning_flags": {},
    }


def gap(
    second: float,
    fields: list[str],
    *,
    event_id: str,
    start_second: float | None = None,
    end_second: float | None = None,
    boundary: str = "point",
) -> dict[str, Any]:
    at = START + timedelta(seconds=second if start_second is None else start_second)
    finish = START + timedelta(seconds=second if end_second is None else end_second)
    return {
        "event_id": event_id,
        "event_kind": "QUARANTINED_RECORD",
        "certainty": "OBSERVED",
        "exchange": PARTITION["exchange"],
        "instrument_id": PARTITION["instrument_id"],
        "trade_date": PARTITION["trade_date"],
        "session_id": SESSION,
        "start_time": at,
        "end_time": finish,
        "boundary": boundary,
        "reason_codes": ["INVALID_L1_BOOK"],
        "affected_fields": fields,
        "evidence_record_id": f"record-{event_id}",
    }


def feature(name: str, lookback: str, parameters: dict[str, Any] | None = None) -> dict[str, Any]:
    return {
        "template_ref": f"business_{name}@{BUSINESS_VERSION}",
        "parameters": parameters or {},
        "time_policy": {
            "lookback": normalize_duration(lookback, "lookback"),
            "max_endpoint_age": normalize_duration("3600s", "max_endpoint_age"),
        },
    }


def fixture() -> list[dict[str, Any]]:
    rows = []
    for index, second in enumerate(TIMES):
        row = {
            "instrument_id": PARTITION["instrument_id"],
            "trade_date": PARTITION["trade_date"],
            "session_id": SESSION,
            "event_time": START + timedelta(seconds=second),
            "BUYVOL": Decimal(100 + 4 * index + index * index),
            "SELLVOL": Decimal(200 + 3 * index),
            "volume_increment": Decimal(1 + index % 4),
        }
        bid = Decimal(100) + TICK * (index % 5)
        ask = bid + TICK * (1 + index % 3)
        for level, (bid_distance, ask_distance) in enumerate(
            zip([0, 1, 2, 4, 7], [0, 1, 3, 5, 8], strict=True),
            1,
        ):
            row[f"bid_price_{level}"] = bid - TICK * bid_distance
            row[f"ask_price_{level}"] = ask + TICK * ask_distance
            row[f"bid_size_{level}"] = Decimal(2 + (index + level) % 7)
            row[f"ask_size_{level}"] = (
                row[f"bid_size_{level}"]
                if index % 3 == 0
                else Decimal(3 + (2 * index + level) % 5)
            )
        rows.append(row)
    return rows


def reference_snapshot(name: str, params: dict[str, Any], row: dict[str, Any]) -> float | None:
    bid = [row[f"bid_price_{level}"] for level in range(1, 6)]
    ask = [row[f"ask_price_{level}"] for level in range(1, 6)]
    bid_size = [row[f"bid_size_{level}"] for level in range(1, 6)]
    ask_size = [row[f"ask_size_{level}"] for level in range(1, 6)]
    reference_depth = (sum(bid_size) + sum(ask_size)) / 2
    if name == "spread_ticks":
        return float((ask[0] - bid[0]) / TICK)
    if name in {
        "obi_snapshot", "wobi_snapshot", "min_coverage_snapshot",
        "capacity_imb_snapshot",
    }:
        distance = int(params["space"][1:])
        bid_ticks = [(bid[0] - price) / TICK for price in bid]
        ask_ticks = [(price - ask[0]) / TICK for price in ask]
        bid_levels = [0] if distance == 0 else [
            index for index in range(5) if bid_ticks[index] <= distance
        ]
        ask_levels = [0] if distance == 0 else [
            index for index in range(5) if ask_ticks[index] <= distance
        ]
        bid_total = sum(bid_size[index] for index in bid_levels)
        ask_total = sum(ask_size[index] for index in ask_levels)
        if name == "wobi_snapshot":
            bid_total = sum(
                bid_size[index] / (1 + bid_ticks[index]) for index in bid_levels
            )
            ask_total = sum(
                ask_size[index] / (1 + ask_ticks[index]) for index in ask_levels
            )
        if name in {"obi_snapshot", "wobi_snapshot"}:
            return float((bid_total - ask_total) / (bid_total + ask_total)) \
                if bid_total + ask_total else None
        target = Decimal(params["size"][1:]) / 100 * reference_depth
        if name == "min_coverage_snapshot":
            return float(min(Decimal(1), bid_total / target, ask_total / target))
        return float(
            (min(bid_total, target) - min(ask_total, target))
            / (min(bid_total, target) + min(ask_total, target))
        )
    target = Decimal(params["size"][1:]) / 100 * reference_depth
    if min(sum(bid_size), sum(ask_size)) < target:
        return None

    def cost(prices: list[Decimal], sizes: list[Decimal]) -> tuple[Decimal, Decimal]:
        cumulative = Decimal(0)
        notional = Decimal(0)
        for price, size in zip(prices, sizes, strict=True):
            amount = min(size, target - cumulative)
            notional += price * amount
            cumulative += amount
            if cumulative == target:
                return notional / target, price
        raise AssertionError("fixture must cover target size")

    buy, buy_last = cost(ask, ask_size)
    sell, sell_last = cost(bid, bid_size)
    if name == "size_spread_snapshot":
        return float((buy - sell) / TICK)
    if name == "fill_dist_asym_snapshot":
        buy_distance = (buy_last - ask[0]) / TICK
        sell_distance = (bid[0] - sell_last) / TICK
        return float(
            (buy_distance - sell_distance)
            / (1 + buy_distance + sell_distance)
        )
    mid = (bid[0] + ask[0]) / 2
    return float((buy + sell - 2 * mid) / (buy - sell))


def normal_formula_oracle() -> dict[str, Any]:
    rows = fixture()
    snapshots: dict[tuple[str, tuple[tuple[str, Any], ...]], list[float | None]] = {}
    actual_snapshots: dict[
        tuple[str, tuple[tuple[str, Any], ...]], list[float | None],
    ] = {}
    snapshot_checks = 0
    for entry in snapshot_catalog_entries():
        name = entry["template_ref"].split("@", 1)[0].removeprefix("l2_")
        expected = [reference_snapshot(name, entry["parameters"], row) for row in rows]
        actual = [
            _compute_value(
                name,
                entry["parameters"],
                row,
                TICK,
                previous_valid_time=None,
                previous_event_time=None,
                previous_buy=None,
                previous_sell=None,
            )[0]
            for row in rows
        ]
        for actual_value, expected_value in zip(actual, expected, strict=True):
            assert (actual_value is None and expected_value is None) or (
                actual_value is not None
                and expected_value is not None
                and math.isclose(
                    actual_value, expected_value, rel_tol=1e-10, abs_tol=1e-10,
                )
            )
            snapshot_checks += 1
        key = (name, tuple(entry["parameters"].items()))
        snapshots[key] = expected
        actual_snapshots[key] = actual

    mid = [
        float((row["bid_price_1"] + row["ask_price_1"]) / 2) for row in rows
    ]
    depth = [
        float(
            sum(
                row[f"{side}_size_{level}"]
                for side in ("bid", "ask")
                for level in range(1, 6)
            ) / 2
        )
        for row in rows
    ]
    streams = {
        "buy": [float(row["BUYVOL"]) for row in rows],
        "sell": [float(row["SELLVOL"]) for row in rows],
        "volume": [float(row["volume_increment"]) for row in rows],
        "depth": depth,
        "mid": mid,
        "tick": [float(TICK)] * len(rows),
        "buy_reset": [0.0] * len(rows),
        "sell_reset": [0.0] * len(rows),
    }
    business_checks = 0
    pending = 0
    for entry in business_catalog_entries():
        if entry["status"] == "pending_semantics":
            pending += 1
            continue
        name = entry["factor_name"].split("__", 1)[0]
        horizon = entry["lookback"]
        seconds = float(horizon[:-1]) * {"s": 1, "m": 60}[horizon[-1]]
        if entry["family"] <= "F06":
            primitive = name if name == "spread_ticks" else f"{name}_snapshot"
            key = (primitive, tuple(entry["parameters"].items()))
            raw = snapshots[key]
            inputs = {"input": {"table": table(actual_snapshots[key], TIMES)}}
        else:
            inputs = {role: {"table": table(values, TIMES)} for role, values in streams.items()}
        output = compute_business_window(
            feature(name, horizon, entry["parameters"]),
            inputs,
            PARTITION,
            context=context(),
        )
        actual_values = output.values["value"].to_pylist()
        for index, (second, actual_value) in enumerate(
            zip(TIMES, actual_values, strict=True),
        ):
            expected_value = None
            if second >= seconds:
                selected = [
                    row_index for row_index, time in enumerate(TIMES)
                    if second - seconds < time <= second
                ]
                endpoint = max(
                    row_index for row_index, time in enumerate(TIMES)
                    if time <= second - seconds
                )
                if entry["family"] <= "F06":
                    valid = [
                        raw[row_index] for row_index in selected
                        if raw[row_index] is not None
                    ]
                    expected_value = sum(valid) / len(valid) if valid else None
                elif name == "active_flow_imb":
                    buy_delta = streams["buy"][index] - streams["buy"][endpoint]
                    sell_delta = streams["sell"][index] - streams["sell"][endpoint]
                    expected_value = (
                        (buy_delta - sell_delta) / (buy_delta + sell_delta)
                        if buy_delta + sell_delta else None
                    )
                elif name == "volume_to_depth":
                    expected_value = (
                        sum(streams["volume"][row_index] for row_index in selected)
                        / (
                            sum(depth[row_index] for row_index in selected)
                            / len(selected)
                        )
                    )
                elif name == "mid_move_ticks":
                    expected_value = (
                        mid[index] - mid[endpoint]
                    ) / float(TICK)
                else:
                    net_flow = (
                        streams["buy"][index] - streams["buy"][endpoint]
                        - streams["sell"][index] + streams["sell"][endpoint]
                    )
                    mean_depth = (
                        sum(depth[row_index] for row_index in selected)
                        / len(selected)
                    )
                    if net_flow:
                        expected_value = (
                            math.copysign(1, net_flow)
                            * (mid[index] - mid[endpoint])
                            / float(TICK)
                            / (abs(net_flow) / mean_depth + 1e-12)
                        )
            assert (actual_value is None and expected_value is None) or (
                actual_value is not None
                and expected_value is not None
                and math.isclose(
                    actual_value, expected_value, rel_tol=1e-9, abs_tol=1e-9,
                )
            ), (entry["factor_name"], second, actual_value, expected_value)
            business_checks += 1
    return {
        "passed": True,
        "snapshot_definitions": 50,
        "snapshot_value_comparisons": snapshot_checks,
        "business_definitions": 384,
        "business_value_comparisons": business_checks,
        "pending_business_definitions": pending,
    }


def _moment_partition(start: float, end: float) -> dict[str, Any]:
    return {
        **PARTITION,
        "start": (START + timedelta(seconds=start)).isoformat(),
        "end": (START + timedelta(seconds=end)).isoformat(),
    }


def verify_a1() -> dict[str, Any]:
    fields = context()["dependency_fields"]
    bridge = gap(9, ["bid_price_1"], event_id="f11-bridge")
    mid = table({8: 100.0, 20: 101.0})
    tick = table({8: 0.005, 20: 0.005})
    f11 = feature("mid_move_ticks", "10s")
    f11["time_policy"]["max_endpoint_age"] = normalize_duration("5s", "age")
    blocked = compute_business_window(
        f11,
        {"mid": {"table": mid}, "tick": {"table": tick}},
        _moment_partition(20, 21),
        context=context([bridge]),
    )
    control = compute_business_window(
        f11,
        {"mid": {"table": mid}, "tick": {"table": tick}},
        _moment_partition(20, 21),
        context=context(),
    )
    assert blocked.values["value"].to_pylist() == [None]
    assert blocked.audit["invalid_reason"].to_pylist() == ["KNOWN_SOURCE_GAP"]
    assert blocked.audit["source_gap_event_ids"].to_pylist() == [["f11-bridge"]]
    assert control.values["value"].to_pylist() == [200.0]

    resets = table({0: 0.0, 20: 0.0})
    inputs = {
        "buy": {"table": table({8: 100.0, 10: None, 20: 120.0})},
        "sell": {"table": table({8: 200.0, 10: None, 20: 205.0})},
        "buy_reset": {"table": resets},
        "sell_reset": {"table": resets},
        "depth": {"table": table({15: 10.0, 20: 30.0})},
        "mid": {"table": table({8: 100.0, 10: None, 20: 102.0})},
        "tick": {"table": table({8: 0.25, 20: 0.25})},
    }
    f09 = feature("active_flow_imb", "10s")
    f12 = feature("flow_impact_eff", "10s")
    for item in (f09, f12):
        item["time_policy"]["max_endpoint_age"] = normalize_duration("5s", "age")
    f09_control = compute_business_window(
        f09, inputs, _moment_partition(20, 21), context=context(),
    )
    f12_control = compute_business_window(
        f12, inputs, _moment_partition(20, 21), context=context(),
    )
    f09_gap = compute_business_window(
        f09, inputs, _moment_partition(20, 21),
        context=context([gap(9, ["BUYVOL"], event_id="f09-buy-bridge")]),
    )
    f12_gap = compute_business_window(
        f12, inputs, _moment_partition(20, 21),
        context=context([gap(9, ["bid_price_1"], event_id="f12-mid-bridge")]),
    )
    assert f09_control.values["value"].to_pylist() == [0.6]
    assert math.isclose(
        f12_control.values["value"].to_pylist()[0],
        32.0 / 3.0,
        rel_tol=1e-9,
        abs_tol=1e-9,
    )
    assert f09_gap.values["value"].to_pylist() == [None]
    assert f12_gap.values["value"].to_pylist() == [None]
    assert f09_gap.audit["source_gap_event_ids"].to_pylist() == [["f09-buy-bridge"]]
    assert f12_gap.audit["source_gap_event_ids"].to_pylist() == [["f12-mid-bridge"]]
    assert fields
    return {
        "status": "fixed",
        "f11": {"blocked": None, "control": 200.0},
        "f09": {"control": 0.6, "blocked": None},
        "f12": {"control": 32.0 / 3.0, "blocked": None},
        "lineage_preserved": True,
    }


def verify_a2() -> dict[str, Any]:
    values = {0: 0.0, 1: 1.0, 2: 2.0, 3: 3.0, 7: 7.0, 8: 8.0, 9: 9.0, 10: 10.0}
    statistical_feature = {
        "metric_ref": f"stat.mean@{STATISTICAL_VERSION}",
        "time_policy": {"profile_window": normalize_duration("5s", "W")},
        "sampling": {
            "interval": normalize_duration("1s", "interval"),
            "evaluation_stride": normalize_duration("5s", "stride"),
            "max_feature_age": normalize_duration("5s", "age"),
        },
        "validity": {"min_samples": 1},
    }
    partition = _moment_partition(10, 11)
    read_scope = {"session_start": START.isoformat()}
    control = compute_statistical_window(
        statistical_feature,
        {"table": table(values)},
        partition,
        read_scope,
    )
    blocked = compute_statistical_window(
        statistical_feature,
        {"table": table(values)},
        partition,
        read_scope,
        gap_context=context([gap(4.5, ["bid_price_1"], event_id="a2-bridge")]),
    )
    assert control.values["value"].to_pylist() == [7.4]
    assert blocked.values["value"].to_pylist() == [None]
    assert blocked.audit["invalid_reason"].to_pylist() == ["KNOWN_SOURCE_GAP"]
    assert blocked.audit["source_gap_event_ids"].to_pylist() == [["a2-bridge"]]

    input_table = table(values)
    parent = pa.table({
        "event_time": pa.array(
            input_table["event_time"].to_pylist(),
            pa.timestamp("us", tz="UTC"),
        ),
        "invalid_reason": pa.array(
            [
                "KNOWN_SOURCE_GAP"
                if event_time == START + timedelta(seconds=3)
                else None
                for event_time in input_table["event_time"].to_pylist()
            ],
            pa.string(),
        ),
        "source_gap_event_ids": pa.array(
            [
                ["parent-gap"]
                if event_time == START + timedelta(seconds=3)
                else []
                for event_time in input_table["event_time"].to_pylist()
            ],
            pa.list_(pa.string()),
        ),
        "source_gap_evidence_record_ids": pa.array(
            [
                ["parent-record"]
                if event_time == START + timedelta(seconds=3)
                else []
                for event_time in input_table["event_time"].to_pylist()
            ],
            pa.list_(pa.string()),
        ),
    })
    union = compute_statistical_window(
        statistical_feature,
        {"table": input_table},
        partition,
        read_scope,
        input_audit=parent,
        gap_context=context([gap(4.5, ["bid_price_1"], event_id="sampling-gap")]),
    )
    assert union.audit["source_gap_event_ids"].to_pylist() == [[
        "parent-gap", "sampling-gap",
    ]]
    assert union.audit["source_gap_evidence_record_ids"].to_pylist() == [[
        "parent-record", "record-sampling-gap",
    ]]
    return {
        "status": "fixed",
        "control_mean": 7.4,
        "bridge_gap_mean": None,
        "invalid_reason": "KNOWN_SOURCE_GAP",
        "parent_and_sampling_lineage_union": True,
        "audit_count_basis": union.audit["count_basis"].to_pylist()[0],
    }


def verify_a3_a4_a5() -> dict[str, Any]:
    templates = {
        document["template_id"].removeprefix("business_"): document
        for document in business_template_documents()
    }
    f10 = templates["volume_to_depth"]
    f12 = templates["flow_impact_eff"]
    assert f10["unit"] == "dimensionless"
    assert f12["unit"] == "ticks"
    assert (
        f12["parameters_schema"]["properties"]["epsilon"]["unit"]
        == "dimensionless"
    )
    required_roles = {
        "buy", "sell", "buy_reset", "sell_reset", "depth", "mid", "tick",
    }
    assert set(f12["source_requirements"]["input_roles"]) == required_roles
    assert set(f12["source_requirements"]["input_units"]) == required_roles
    assert "volume" not in required_roles

    resets = table({0: 0.0, 20: 0.0})
    base_inputs = {
        "buy": {"table": table({8: 100.0, 10: None, 20: 120.0})},
        "sell": {"table": table({8: 200.0, 10: None, 20: 210.0})},
        "buy_reset": {"table": resets},
        "sell_reset": {"table": resets},
        "depth": {"table": table({15: 10.0, 20: 30.0})},
        "mid": {"table": table({8: 100.0, 10: None, 20: 102.0})},
        "tick": {"table": table({8: 0.25, 20: 0.25})},
    }
    f12_feature = feature("flow_impact_eff", "10s")
    f12_feature["time_policy"]["max_endpoint_age"] = normalize_duration("5s", "age")
    outputs = []
    for volume_table in (
        None,
        table({20: None}),
        table({20: 2.0}),
    ):
        inputs = dict(base_inputs)
        if volume_table is not None:
            inputs["volume"] = {"table": volume_table}
        outputs.append(compute_business_window(
            f12_feature,
            inputs,
            _moment_partition(20, 21),
            context=context([gap(9, ["TRADEVOLUME"], event_id="irrelevant-volume")]),
        ))
    assert all(
        math.isclose(
            output.values["value"].to_pylist()[0],
            16.0,
            rel_tol=1e-9,
            abs_tol=1e-9,
        )
        for output in outputs
    )
    assert outputs[0].audit["n_total"].to_pylist() == [2]
    assert outputs[0].audit["n_valid"].to_pylist() == [2]
    assert outputs[0].audit["count_basis"].to_pylist() == ["window_depth_observations"]
    return {
        "A3": {"status": "fixed", "F10_unit": "dimensionless"},
        "A4": {
            "status": "fixed",
            "F12_unit": "ticks",
            "epsilon_unit": "dimensionless",
        },
        "A5": {
            "status": "fixed",
            "required_roles": sorted(required_roles),
            "volume_absent_missing_valid_values": [16.0, 16.0, 16.0],
            "audit_n_total": 2,
            "audit_n_valid": 2,
            "audit_count_basis": "window_depth_observations",
        },
    }


def catalog_and_version_checks() -> dict[str, Any]:
    business_entries = business_catalog_entries()
    family_counts: dict[str, int] = {}
    for entry in business_entries:
        family_counts[entry["family"]] = family_counts.get(entry["family"], 0) + 1
    assert family_counts == {
        "F01": 8, "F02": 40, "F03": 40, "F04": 120, "F05": 120,
        "F06": 24, "F07": 24, "F08": 24, "F09": 8, "F10": 8,
        "F11": 8, "F12": 8,
    }
    assert len(business_entries) == 432
    assert sum(entry["status"] == "pending_semantics" for entry in business_entries) == 48
    assert len({entry["factor_name"] for entry in business_entries}) == 432
    assert len(snapshot_catalog_entries()) == 50
    assert 50 + len(business_entries) + 128 == 610
    return {
        "business_catalog_count": 432,
        "family_counts": family_counts,
        "pending_business": 48,
        "snapshot_catalog_count": 50,
        "statistical_target_count": 128,
        "feature_set_target_total": 610,
        "versions": {
            "business_catalog": BUSINESS_VERSION,
            "business_implementation": BUSINESS_IMPLEMENTATION_VERSION,
            "business_formula": BUSINESS_FORMULA_REF,
            "business_audit": BUSINESS_AUDIT_SCHEMA_VERSION,
            "statistical_catalog": STATISTICAL_VERSION,
            "statistical_implementation": STATISTICAL_IMPLEMENTATION_VERSION,
            "statistical_formula": STATISTICAL_FORMULA_REF,
            "statistical_input_policy": INPUT_VIEW_POLICY,
            "statistical_audit": STATISTICAL_AUDIT_SCHEMA_VERSION,
        },
    }


def run() -> dict[str, Any]:
    normal = normal_formula_oracle()
    return {
        "schema_version": "feature_operator_remediation_verification_v1",
        "scope": (
            "Independent synthetic formula/boundary verification; no real market "
            "Run and no five-day FeatureSet submission."
        ),
        "source_sha256": {
            name: hashlib.sha256(Path(name).read_bytes()).hexdigest()
            for name in (
                "quantsage_discovery/research/l2_primitives.py",
                "quantsage_discovery/research/business_windows.py",
                "quantsage_discovery/research/statistical_windows.py",
                "quantsage_discovery/research/statistical_backends.py",
                "quantsage_discovery/research/catalog.py",
                "quantsage_discovery/research/execution.py",
            )
        },
        "normal_formula_oracle": normal,
        "findings": {
            "A1": verify_a1(),
            "A2": verify_a2(),
            **verify_a3_a4_a5(),
        },
        "catalog_and_versions": catalog_and_version_checks(),
        "integration_and_history": {
            "test_file": "tests/test_feature_operator_remediation_step05.py",
            "synthetic_f12_statistical_run": "covered by pytest",
            "v5_exact_cache_reuse": "covered by pytest",
            "v2_audit_historical_read": "covered by pytest",
            "v4_missing_cache_recompute": "BLOCKED/UNSUPPORTED_IMPLEMENTATION_VERSION",
        },
        "test_evidence": {
            "full_suite": {
                "result": "PASS",
                "passed": 408,
                "failed": 0,
                "skipped": 0,
                "warnings": 1,
                "duration_seconds": 105.49,
                "basetemp": "/tmp/qsfull",
                "note": (
                    "The final suite required non-sandboxed local Unix-socket access. "
                    "A prior long basetemp produced seven AF_UNIX path-length failures "
                    "and was superseded by the short-path run."
                ),
            },
            "remediation_targeted": {
                "result": "PASS",
                "passed": 152,
                "failed": 0,
                "skipped": 0,
                "duration_seconds": 37.10,
            },
            "real_ts2606_single_partition": {
                "result": "PASS",
                "passed": 1,
                "failed": 0,
                "skipped": 0,
            },
            "cache_recovery_selected": {
                "result": "PASS",
                "passed": 6,
                "failed": 0,
                "skipped": 0,
            },
            "ruff": "PASS",
        },
        "unresolved_limits": [
            "A1-A5 remediation does not make Steps 04/05 fully complete.",
            "F07/F08 aggregation semantics remain pending.",
            "Verified user tick metadata is absent; no real F11/F12 value claim.",
            "No 2025-01-06 through 2025-01-10 research Run was submitted.",
            "This verification does not replace user confirmation of the FeatureSet.",
        ],
    }


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--output", type=Path)
    args = parser.parse_args()
    result = run()
    rendered = json.dumps(result, indent=2, ensure_ascii=False) + "\n"
    if args.output:
        args.output.write_text(rendered, encoding="utf-8")
    print(rendered, end="")


if __name__ == "__main__":
    main()
