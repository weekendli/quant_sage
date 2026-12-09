"""Versioned Arrow contracts for Step 09 hypothesis generation."""

from __future__ import annotations

import pyarrow as pa

HYPOTHESIS_REGISTRY_SCHEMA_VERSION = "hypothesis_registry_v1"
HYPOTHESIS_EVIDENCE_SCHEMA_VERSION = "hypothesis_evidence_table_v1"
HYPOTHESIS_PROPOSAL_LOG_SCHEMA_VERSION = "hypothesis_proposal_log_table_v1"
HYPOTHESIS_QUALITY_SCHEMA_VERSION = "hypothesis_quality_report_v1"
HYPOTHESIS_MANIFEST_SCHEMA_VERSION = "hypothesis_manifest_v1"


HYPOTHESIS_EVIDENCE_SCHEMA = pa.schema([
    pa.field("evidence_id", pa.string(), nullable=False),
    pa.field("hypothesis_id", pa.string(), nullable=False),
    pa.field("evidence_role", pa.string(), nullable=False),
    pa.field("source_id", pa.string(), nullable=False),
    pa.field("source_ref", pa.string()),
    pa.field("source_artifact_id", pa.string()),
    pa.field("source_content_hash", pa.string()),
    pa.field("details_json", pa.string(), nullable=False),
])


HYPOTHESIS_PROPOSAL_LOG_SCHEMA = pa.schema([
    pa.field("proposal_id", pa.string(), nullable=False),
    pa.field("ordinal", pa.int64(), nullable=False),
    pa.field("generator", pa.string(), nullable=False),
    pa.field("source_phenomenon_id", pa.string(), nullable=False),
    pa.field("outcome_id", pa.string(), nullable=False),
    pa.field("status", pa.string(), nullable=False),
    pa.field("reason_code", pa.string()),
    pa.field("reason", pa.string()),
    pa.field("hypothesis_id", pa.string()),
    pa.field("details_json", pa.string(), nullable=False),
])


def empty_hypothesis_evidence() -> pa.Table:
    return pa.Table.from_arrays(
        [pa.array([], type=field.type) for field in HYPOTHESIS_EVIDENCE_SCHEMA],
        schema=HYPOTHESIS_EVIDENCE_SCHEMA,
    )


def empty_hypothesis_proposal_log() -> pa.Table:
    return pa.Table.from_arrays(
        [
            pa.array([], type=field.type)
            for field in HYPOTHESIS_PROPOSAL_LOG_SCHEMA
        ],
        schema=HYPOTHESIS_PROPOSAL_LOG_SCHEMA,
    )
