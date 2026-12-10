"""Versioned Arrow contracts for Step 08 phenomenon discovery."""

from __future__ import annotations

import pyarrow as pa

PHENOMENON_REGISTRY_SCHEMA_VERSION = "phenomenon_registry_v1"
PHENOMENON_EVIDENCE_SCHEMA_VERSION = "phenomenon_evidence_table_v1"
PHENOMENON_QUALITY_SCHEMA_VERSION = "phenomenon_quality_report_v1"
PHENOMENON_MANIFEST_SCHEMA_VERSION = "phenomenon_manifest_v1"

PHENOMENON_EVIDENCE_SCHEMA = pa.schema([
    pa.field("evidence_id", pa.string(), nullable=False),
    pa.field("phenomenon_id", pa.string(), nullable=False),
    pa.field("evidence_role", pa.string(), nullable=False),
    pa.field("detector_id", pa.string(), nullable=False),
    pa.field("kind", pa.string(), nullable=False),
    pa.field("observable_id", pa.string(), nullable=False),
    pa.field("observable_role", pa.string(), nullable=False),
    pa.field("instrument_id", pa.string(), nullable=False),
    pa.field("trade_date", pa.string(), nullable=False),
    pa.field("session_id", pa.string(), nullable=False),
    pa.field("event_time", pa.timestamp("us", tz="UTC"), nullable=False),
    pa.field("available_time", pa.timestamp("us", tz="UTC")),
    pa.field("detected_time", pa.timestamp("us", tz="UTC")),
    pa.field("value", pa.float64()),
    pa.field("state", pa.string()),
    pa.field("source_artifact_id", pa.string(), nullable=False),
    pa.field("source_content_hash", pa.string(), nullable=False),
    pa.field("quality_flags", pa.list_(pa.string()), nullable=False),
    pa.field("details_json", pa.string(), nullable=False),
])


def empty_phenomenon_evidence() -> pa.Table:
    return pa.Table.from_arrays(
        [pa.array([], type=field.type) for field in PHENOMENON_EVIDENCE_SCHEMA],
        schema=PHENOMENON_EVIDENCE_SCHEMA,
    )
