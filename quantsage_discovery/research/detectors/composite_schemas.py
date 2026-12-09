"""Versioned Arrow contracts for the composite event executor."""

from __future__ import annotations

import pyarrow as pa

COMPOSITE_DECISION_SCHEMA_VERSION = "composite_decision_table_v1"
COMPOSITE_TRIGGER_SCHEMA_VERSION = "composite_trigger_table_v1"
COMPOSITE_EPISODE_SCHEMA_VERSION = "composite_episode_table_v1"
COMPOSITE_EVIDENCE_SCHEMA_VERSION = "composite_evidence_table_v1"
COMPOSITE_MANIFEST_SCHEMA_VERSION = "composite_manifest_v1"
COMPOSITE_QUALITY_SCHEMA_VERSION = "composite_quality_report_v1"
COMPOSITE_CHECKPOINT_SCHEMA_VERSION = "composite_checkpoint_v1"

COMPOSITE_DECISION_SCHEMA = pa.schema([
    pa.field("decision_id", pa.string(), nullable=False),
    pa.field("run_identity_hash", pa.string(), nullable=False),
    pa.field("rule_version", pa.string(), nullable=False),
    pa.field("profile", pa.string(), nullable=False),
    pa.field("instrument_id", pa.string(), nullable=False),
    pa.field("trade_date", pa.string(), nullable=False),
    pa.field("session_id", pa.string(), nullable=False),
    pa.field("split_id", pa.string(), nullable=False),
    pa.field("rule_type", pa.string(), nullable=False),
    pa.field("subtype", pa.string(), nullable=False),
    pa.field("direction", pa.string(), nullable=False),
    pa.field("event_time", pa.timestamp("us", tz="UTC"), nullable=False),
    pa.field("available_time", pa.timestamp("us", tz="UTC")),
    pa.field("detected_time", pa.timestamp("us", tz="UTC")),
    pa.field("parent_event_id", pa.string()),
    pa.field("predicate", pa.string(), nullable=False),
    pa.field("status", pa.string(), nullable=False),
    pa.field("candidate_start", pa.timestamp("us", tz="UTC")),
    pa.field("confirmation_elapsed_ms", pa.int64()),
    pa.field("consecutive_valid_grids", pa.int64(), nullable=False),
    pa.field("supporting_items", pa.list_(pa.string()), nullable=False),
    pa.field("member_evidence_refs", pa.list_(pa.string()), nullable=False),
    pa.field("raw_values_json", pa.string(), nullable=False),
    pa.field("deviation_directions_json", pa.string(), nullable=False),
    pa.field("base_ready", pa.bool_(), nullable=False),
    pa.field("raw_ready", pa.bool_(), nullable=False),
    pa.field("step7_asof_ref", pa.string()),
    pa.field("quality_flags", pa.list_(pa.string()), nullable=False),
])

COMPOSITE_TRIGGER_SCHEMA = pa.schema([
    pa.field("trigger_id", pa.string(), nullable=False),
    pa.field("event_id", pa.string(), nullable=False),
    pa.field("parent_event_id", pa.string()),
    pa.field("trigger_kind", pa.string(), nullable=False),
    pa.field("run_identity_hash", pa.string(), nullable=False),
    pa.field("rule_version", pa.string(), nullable=False),
    pa.field("profile", pa.string(), nullable=False),
    pa.field("instrument_id", pa.string(), nullable=False),
    pa.field("trade_date", pa.string(), nullable=False),
    pa.field("session_id", pa.string(), nullable=False),
    pa.field("split_id", pa.string(), nullable=False),
    pa.field("rule_type", pa.string(), nullable=False),
    pa.field("subtype", pa.string(), nullable=False),
    pa.field("direction", pa.string(), nullable=False),
    pa.field("candidate_start", pa.timestamp("us", tz="UTC")),
    pa.field("confirmed_time", pa.timestamp("us", tz="UTC"), nullable=False),
    pa.field("trigger_time", pa.timestamp("us", tz="UTC"), nullable=False),
    pa.field("available_time", pa.timestamp("us", tz="UTC")),
    pa.field("detected_time", pa.timestamp("us", tz="UTC")),
    pa.field("supporting_items", pa.list_(pa.string()), nullable=False),
    pa.field("member_evidence_refs", pa.list_(pa.string()), nullable=False),
    pa.field("step7_asof_ref", pa.string()),
    pa.field("confidence", pa.float64()),
    pa.field("quality_flags", pa.list_(pa.string()), nullable=False),
])

COMPOSITE_EPISODE_SCHEMA = pa.schema([
    pa.field("event_id", pa.string(), nullable=False),
    pa.field("parent_event_id", pa.string()),
    pa.field("base_episode_id", pa.string()),
    pa.field("run_identity_hash", pa.string(), nullable=False),
    pa.field("rule_version", pa.string(), nullable=False),
    pa.field("profile", pa.string(), nullable=False),
    pa.field("instrument_id", pa.string(), nullable=False),
    pa.field("trade_date", pa.string(), nullable=False),
    pa.field("session_id", pa.string(), nullable=False),
    pa.field("split_id", pa.string(), nullable=False),
    pa.field("rule_type", pa.string(), nullable=False),
    pa.field("subtype", pa.string(), nullable=False),
    pa.field("direction", pa.string(), nullable=False),
    pa.field("candidate_start", pa.timestamp("us", tz="UTC")),
    pa.field("confirmed_time", pa.timestamp("us", tz="UTC"), nullable=False),
    pa.field("event_time", pa.timestamp("us", tz="UTC"), nullable=False),
    pa.field("available_time", pa.timestamp("us", tz="UTC")),
    pa.field("detected_time", pa.timestamp("us", tz="UTC")),
    pa.field("end_time", pa.timestamp("us", tz="UTC")),
    pa.field("first_false_time", pa.timestamp("us", tz="UTC")),
    pa.field("censor_time", pa.timestamp("us", tz="UTC")),
    pa.field("last_valid_time", pa.timestamp("us", tz="UTC")),
    pa.field("end_reason", pa.string()),
    pa.field("observed_duration_ms", pa.int64()),
    pa.field("duration_ms", pa.int64()),
    pa.field("left_truncated", pa.bool_(), nullable=False),
    pa.field("right_censored", pa.bool_(), nullable=False),
    pa.field("new_start_in_scope", pa.bool_(), nullable=False),
    pa.field("supporting_items", pa.list_(pa.string()), nullable=False),
    pa.field("frozen_baseline_refs", pa.list_(pa.string()), nullable=False),
    pa.field("member_evidence_refs", pa.list_(pa.string()), nullable=False),
    pa.field("step7_asof_ref", pa.string()),
    pa.field("confidence", pa.float64()),
    pa.field("quality_flags", pa.list_(pa.string()), nullable=False),
])

COMPOSITE_EVIDENCE_SCHEMA = pa.schema([
    pa.field("evidence_id", pa.string(), nullable=False),
    pa.field("run_identity_hash", pa.string(), nullable=False),
    pa.field("composite_event_id", pa.string()),
    pa.field("composite_trigger_id", pa.string()),
    pa.field("decision_id", pa.string()),
    pa.field("evidence_role", pa.string(), nullable=False),
    pa.field("item_id", pa.string()),
    pa.field("feature_ref", pa.string()),
    pa.field("value_hash", pa.string()),
    pa.field("audit_hash", pa.string()),
    pa.field("base_detector_id", pa.string()),
    pa.field("base_event_id", pa.string()),
    pa.field("base_trigger_id", pa.string()),
    pa.field("evidence_time", pa.timestamp("us", tz="UTC")),
    pa.field("available_time", pa.timestamp("us", tz="UTC")),
    pa.field("raw_value", pa.float64()),
    pa.field("robust_z", pa.float64()),
    pa.field("cusum_positive", pa.float64()),
    pa.field("cusum_negative", pa.float64()),
    pa.field("baseline_median", pa.float64()),
    pa.field("baseline_mad", pa.float64()),
    pa.field("baseline_scale", pa.float64()),
    pa.field("detector_direction", pa.string()),
    pa.field("status", pa.string(), nullable=False),
    pa.field("quality_flags", pa.list_(pa.string()), nullable=False),
])

COMPOSITE_TABLE_SCHEMAS = {
    "decisions": COMPOSITE_DECISION_SCHEMA,
    "triggers": COMPOSITE_TRIGGER_SCHEMA,
    "episodes": COMPOSITE_EPISODE_SCHEMA,
    "evidence": COMPOSITE_EVIDENCE_SCHEMA,
}


def empty_composite_table(alias: str) -> pa.Table:
    """Return a schema-complete empty table for a composite output alias."""
    try:
        schema = COMPOSITE_TABLE_SCHEMAS[alias]
    except KeyError as exc:
        raise ValueError(f"unknown composite table alias: {alias}") from exc
    return pa.Table.from_arrays(
        [pa.array([], type=field.type) for field in schema],
        schema=schema,
    )
