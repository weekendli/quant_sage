"""Versioned Arrow contracts for Step 11 falsification and validation."""

from __future__ import annotations

import pyarrow as pa

FALSIFICATION_REPORT_SCHEMA_VERSION = "falsification_report_table_v1"
FALSIFICATION_TEST_SCHEMA_VERSION = "falsification_test_table_v1"
FALSIFICATION_EVIDENCE_SCHEMA_VERSION = "falsification_evidence_table_v1"
FALSIFICATION_REGISTRY_SCHEMA_VERSION = "falsification_registry_v1"
FALSIFICATION_HOLDOUT_LEDGER_SCHEMA_VERSION = "falsification_holdout_ledger_v1"
FALSIFICATION_QUALITY_SCHEMA_VERSION = "falsification_quality_report_v1"
FALSIFICATION_MANIFEST_SCHEMA_VERSION = "falsification_manifest_v1"


FALSIFICATION_REPORT_SCHEMA = pa.schema([
    pa.field("report_id", pa.string(), nullable=False),
    pa.field("hypothesis_id", pa.string(), nullable=False),
    pa.field("hypothesis_version", pa.string(), nullable=False),
    pa.field("search_family_id", pa.string(), nullable=False),
    pa.field("split_id", pa.string(), nullable=False),
    pa.field("status", pa.string(), nullable=False),
    pa.field("status_reason", pa.string()),
    pa.field("effect", pa.float64()),
    pa.field("ci_low", pa.float64()),
    pa.field("ci_high", pa.float64()),
    pa.field("p_value", pa.float64()),
    pa.field("adjusted_p_value", pa.float64()),
    pa.field("multiple_testing_method", pa.string(), nullable=False),
    pa.field("discovery_effect", pa.float64()),
    pa.field("development_effect", pa.float64()),
    pa.field("holdout_effect", pa.float64()),
    pa.field("placebo_effect", pa.float64()),
    pa.field("n_rows", pa.int64(), nullable=False),
    pa.field("n_events", pa.int64(), nullable=False),
    pa.field("n_controls", pa.int64(), nullable=False),
    pa.field("n_event_episodes", pa.int64(), nullable=False),
    pa.field("n_unique_days", pa.int64(), nullable=False),
    pa.field("n_independent_blocks_est", pa.int64(), nullable=False),
    pa.field("n_trials_in_family", pa.int64(), nullable=False),
    pa.field("cross_period_json", pa.string(), nullable=False),
    pa.field("limitations_json", pa.string(), nullable=False),
    pa.field("quality_flags", pa.list_(pa.string()), nullable=False),
    pa.field("input_refs", pa.list_(pa.string()), nullable=False),
    pa.field("created_at", pa.timestamp("us", tz="UTC"), nullable=False),
])


FALSIFICATION_TEST_SCHEMA = pa.schema([
    pa.field("test_result_id", pa.string(), nullable=False),
    pa.field("report_id", pa.string(), nullable=False),
    pa.field("hypothesis_id", pa.string(), nullable=False),
    pa.field("test_kind", pa.string(), nullable=False),
    pa.field("split_role", pa.string(), nullable=False),
    pa.field("method", pa.string(), nullable=False),
    pa.field("status", pa.string(), nullable=False),
    pa.field("effect", pa.float64()),
    pa.field("ci_low", pa.float64()),
    pa.field("ci_high", pa.float64()),
    pa.field("p_value", pa.float64()),
    pa.field("adjusted_p_value", pa.float64()),
    pa.field("n_rows", pa.int64(), nullable=False),
    pa.field("n_events", pa.int64(), nullable=False),
    pa.field("n_controls", pa.int64(), nullable=False),
    pa.field("n_unique_days", pa.int64(), nullable=False),
    pa.field("n_independent_blocks_est", pa.int64(), nullable=False),
    pa.field("reason_code", pa.string()),
    pa.field("reason", pa.string()),
    pa.field("details_json", pa.string(), nullable=False),
    pa.field("quality_flags", pa.list_(pa.string()), nullable=False),
])


FALSIFICATION_EVIDENCE_SCHEMA = pa.schema([
    pa.field("evidence_id", pa.string(), nullable=False),
    pa.field("report_id", pa.string(), nullable=False),
    pa.field("hypothesis_id", pa.string(), nullable=False),
    pa.field("cube_cell_id", pa.string(), nullable=False),
    pa.field("split_role", pa.string(), nullable=False),
    pa.field("evidence_role", pa.string(), nullable=False),
    pa.field("trade_date", pa.string()),
    pa.field("decision_time", pa.timestamp("us", tz="UTC")),
    pa.field("target_time", pa.timestamp("us", tz="UTC")),
    pa.field("outcome_value", pa.float64()),
    pa.field("matched_control_ref", pa.string()),
    pa.field("status", pa.string(), nullable=False),
    pa.field("source_ref", pa.string()),
    pa.field("quality_flags", pa.list_(pa.string()), nullable=False),
    pa.field("details_json", pa.string(), nullable=False),
])


def empty_falsification_reports() -> pa.Table:
    return pa.Table.from_arrays(
        [pa.array([], type=field.type) for field in FALSIFICATION_REPORT_SCHEMA],
        schema=FALSIFICATION_REPORT_SCHEMA,
    )


def empty_falsification_tests() -> pa.Table:
    return pa.Table.from_arrays(
        [pa.array([], type=field.type) for field in FALSIFICATION_TEST_SCHEMA],
        schema=FALSIFICATION_TEST_SCHEMA,
    )


def empty_falsification_evidence() -> pa.Table:
    return pa.Table.from_arrays(
        [pa.array([], type=field.type) for field in FALSIFICATION_EVIDENCE_SCHEMA],
        schema=FALSIFICATION_EVIDENCE_SCHEMA,
    )
