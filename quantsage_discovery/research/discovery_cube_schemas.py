"""Versioned Arrow contracts for Step 10 Discovery Cube."""

from __future__ import annotations

import pyarrow as pa

CUBE_REGISTRY_SCHEMA_VERSION = "cube_registry_v1"
CUBE_CELL_SCHEMA_VERSION = "cube_cell_table_v1"
CUBE_TRIAL_SCHEMA_VERSION = "cube_trial_table_v1"
CUBE_RESULT_SCHEMA_VERSION = "cube_result_table_v1"
CUBE_EVIDENCE_SCHEMA_VERSION = "cube_evidence_table_v1"
CUBE_QUALITY_SCHEMA_VERSION = "cube_quality_report_v1"
CUBE_MANIFEST_SCHEMA_VERSION = "cube_manifest_v1"


CUBE_CELL_SCHEMA = pa.schema([
    pa.field("cube_cell_id", pa.string(), nullable=False),
    pa.field("hypothesis_id", pa.string(), nullable=False),
    pa.field("feature_id", pa.string(), nullable=False),
    pa.field("feature_ref", pa.string(), nullable=False),
    pa.field("condition_id", pa.string(), nullable=False),
    pa.field("condition_ref", pa.string(), nullable=False),
    pa.field("condition_expr", pa.string(), nullable=False),
    pa.field("horizon_basis", pa.string(), nullable=False),
    pa.field("horizon", pa.string(), nullable=False),
    pa.field("horizon_ns", pa.int64(), nullable=False),
    pa.field("outcome_id", pa.string(), nullable=False),
    pa.field("outcome_direction", pa.string(), nullable=False),
    pa.field("sample_unit", pa.string(), nullable=False),
    pa.field("control_definition", pa.string(), nullable=False),
    pa.field("metric", pa.string(), nullable=False),
    pa.field("fit_split", pa.string(), nullable=False),
    pa.field("status", pa.string(), nullable=False),
    pa.field("search_family_id", pa.string(), nullable=False),
    pa.field("registered_before_test", pa.bool_(), nullable=False),
    pa.field("details_json", pa.string(), nullable=False),
])


CUBE_TRIAL_SCHEMA = pa.schema([
    pa.field("trial_id", pa.string(), nullable=False),
    pa.field("ordinal", pa.int64(), nullable=False),
    pa.field("hypothesis_id", pa.string(), nullable=False),
    pa.field("cube_cell_id", pa.string(), nullable=False),
    pa.field("feature_id", pa.string(), nullable=False),
    pa.field("condition_id", pa.string(), nullable=False),
    pa.field("horizon_ns", pa.int64(), nullable=False),
    pa.field("horizon", pa.string(), nullable=False),
    pa.field("outcome_id", pa.string(), nullable=False),
    pa.field("status", pa.string(), nullable=False),
    pa.field("reason_code", pa.string()),
    pa.field("reason", pa.string()),
    pa.field("search_family_id", pa.string(), nullable=False),
    pa.field("registered_before_test", pa.bool_(), nullable=False),
    pa.field("details_json", pa.string(), nullable=False),
])


CUBE_RESULT_SCHEMA = pa.schema([
    pa.field("result_id", pa.string(), nullable=False),
    pa.field("cube_cell_id", pa.string(), nullable=False),
    pa.field("hypothesis_id", pa.string(), nullable=False),
    pa.field("feature_id", pa.string(), nullable=False),
    pa.field("condition_id", pa.string(), nullable=False),
    pa.field("horizon_basis", pa.string(), nullable=False),
    pa.field("horizon", pa.string(), nullable=False),
    pa.field("horizon_ns", pa.int64(), nullable=False),
    pa.field("outcome_id", pa.string(), nullable=False),
    pa.field("status", pa.string(), nullable=False),
    pa.field("status_reason", pa.string()),
    pa.field("direction", pa.string()),
    pa.field("effect_matched", pa.float64()),
    pa.field("effect_unconditioned", pa.float64()),
    pa.field("ci_low", pa.float64()),
    pa.field("ci_high", pa.float64()),
    pa.field("n_events", pa.int64(), nullable=False),
    pa.field("n_controls", pa.int64(), nullable=False),
    pa.field("n_days", pa.int64(), nullable=False),
    pa.field("coverage", pa.float64()),
    pa.field("censored", pa.int64(), nullable=False),
    pa.field("search_family_size", pa.int64(), nullable=False),
    pa.field("bootstrap_iterations", pa.int64(), nullable=False),
    pa.field("outcome_transform", pa.string(), nullable=False),
    pa.field("quality_flags", pa.list_(pa.string()), nullable=False),
])


CUBE_EVIDENCE_SCHEMA = pa.schema([
    pa.field("evidence_id", pa.string(), nullable=False),
    pa.field("cube_cell_id", pa.string(), nullable=False),
    pa.field("hypothesis_id", pa.string(), nullable=False),
    pa.field("evidence_role", pa.string(), nullable=False),
    pa.field("source_id", pa.string(), nullable=False),
    pa.field("source_ref", pa.string(), nullable=False),
    pa.field("instrument_id", pa.string()),
    pa.field("trade_date", pa.string()),
    pa.field("session_id", pa.string()),
    pa.field("decision_time", pa.timestamp("us", tz="UTC")),
    pa.field("event_time", pa.timestamp("us", tz="UTC")),
    pa.field("available_time", pa.timestamp("us", tz="UTC")),
    pa.field("target_time", pa.timestamp("us", tz="UTC")),
    pa.field("horizon_age_ms", pa.int64()),
    pa.field("outcome_value", pa.float64()),
    pa.field("matched_control_ref", pa.string()),
    pa.field("status", pa.string(), nullable=False),
    pa.field("details_json", pa.string(), nullable=False),
])


def _empty(schema: pa.Schema) -> pa.Table:
    return pa.Table.from_arrays(
        [pa.array([], type=field.type) for field in schema],
        schema=schema,
    )


def empty_cube_cells() -> pa.Table:
    return _empty(CUBE_CELL_SCHEMA)


def empty_cube_trials() -> pa.Table:
    return _empty(CUBE_TRIAL_SCHEMA)


def empty_cube_results() -> pa.Table:
    return _empty(CUBE_RESULT_SCHEMA)


def empty_cube_evidence() -> pa.Table:
    return _empty(CUBE_EVIDENCE_SCHEMA)
