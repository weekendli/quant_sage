"""Audit storage preserves contracts and reduces ordered-window storage."""

import json
from datetime import UTC, datetime, timedelta

import pyarrow as pa
import pyarrow.parquet as pq
import pytest

from quantsage_discovery.core.types import ArtifactRef
from quantsage_discovery.research.audit_storage import exception_audit, write_audit_parquet
from quantsage_discovery.research.business_windows import (
    BUSINESS_AUDIT_SCHEMA,
    validate_business_audit_parquet,
)
from quantsage_discovery.research.detectors.common import iter_audit_quality_events
from quantsage_discovery.research.l2_primitives import (
    L2_PRIMITIVE_AUDIT_SCHEMA,
    validate_l2_primitive_audit_parquet,
)
from quantsage_discovery.research.statistical_windows import (
    STATISTICAL_AUDIT_SCHEMA,
    validate_statistical_audit_parquet,
)


def _audit_table(schema, count):
    rows = []
    start = datetime(2026, 1, 5, tzinfo=UTC)
    for i in range(count):
        row = {}
        for field in schema:
            if field.nullable and i % 3 == 0:
                value = None
            elif pa.types.is_timestamp(field.type):
                value = start + timedelta(microseconds=i * 500_001)
            elif pa.types.is_integer(field.type):
                value = i
            elif pa.types.is_floating(field.type):
                value = i / 13.0
            elif pa.types.is_boolean(field.type):
                value = bool(i % 2)
            elif pa.types.is_list(field.type):
                value = ["KNOWN_SOURCE_GAP", "evidence-1"] if i % 2 else []
            else:
                value = f"record-{i}" if field.name == "record_id" else "constant"
            row[field.name] = value
        rows.append(row)
    return pa.Table.from_pylist(rows, schema=schema.with_metadata({b"audit": b"preserve"}))


@pytest.mark.parametrize("schema,validate", [
    (L2_PRIMITIVE_AUDIT_SCHEMA, validate_l2_primitive_audit_parquet),
    (BUSINESS_AUDIT_SCHEMA, validate_business_audit_parquet),
    (STATISTICAL_AUDIT_SCHEMA, validate_statistical_audit_parquet),
])
@pytest.mark.parametrize("count", [0, 19])
def test_audit_roundtrip_preserves_schema_values_nulls_and_lineage(tmp_path, schema, validate, count):
    table = _audit_table(schema, count)
    path = tmp_path / "audit.parquet"
    write_audit_parquet(table, path)
    restored = pq.read_table(path)
    # Both writers normalize list child names from "item" to "element".
    baseline = tmp_path / "baseline.parquet"
    pq.write_table(table, baseline, compression="zstd", version="2.6")
    assert restored.equals(table)
    assert restored.equals(pq.read_table(baseline), check_metadata=True)
    assert restored.schema.metadata == table.schema.metadata
    validate(path)


def test_ordered_window_audit_is_smaller_than_previous_writer(tmp_path):
    table = _audit_table(BUSINESS_AUDIT_SCHEMA, 4096)
    original = tmp_path / "original.parquet"
    compact = tmp_path / "compact.parquet"
    pq.write_table(table, original, compression="zstd", version="2.6")
    write_audit_parquet(table, compact)
    assert pq.read_table(compact).equals(pq.read_table(original), check_metadata=True)
    assert compact.stat().st_size < original.stat().st_size * 0.5


def _summary(table):
    return json.loads(table.schema.metadata[b"quantsage.audit.storage"])


def test_normal_rows_omitted_but_shared_source_warnings_and_provenance_retained(tmp_path):
    rows = []
    for i in range(5):
        row = _audit_table(L2_PRIMITIVE_AUDIT_SCHEMA, 1).to_pylist()[0]
        row.update(
            is_valid=True, invalid_reason=None, record_id=f"record-{i}",
            source_quality_flags=["VOLUME_INCREMENT_UNVERIFIED"],
            raw_file_sha256="a" * 64, dependency_mask=["bid_price_1", "ask_price_1"],
        )
        rows.append(row)
    table = pa.Table.from_pylist(rows, schema=L2_PRIMITIVE_AUDIT_SCHEMA)
    sparse = exception_audit(table)
    assert sparse.num_rows == 0
    summary = _summary(sparse)
    assert summary["covered_row_count"] == summary["omitted_row_count"] == 5
    assert summary["shared_source_quality_flags"] == ["VOLUME_INCREMENT_UNVERIFIED"]
    assert summary["dependency_mask"] == ["bid_price_1", "ask_price_1"]
    assert summary["raw_file_sha256"] == "a" * 64
    path = tmp_path / "empty-audit.parquet"
    write_audit_parquet(sparse, path)
    validate_l2_primitive_audit_parquet(path)
    assert _summary(pq.read_table(path)) == summary


@pytest.mark.parametrize("chunked", [False, True])
def test_sparse_audit_keeps_invalid_incomplete_warning_and_gap_rows(chunked):
    row = _audit_table(STATISTICAL_AUDIT_SCHEMA, 1).to_pylist()[0]
    row.update(
        invalid_reason=None, n_total=10, n_valid=10, warning_flags=["METRIC:mean"],
        backend_warnings=[], source_gap_event_ids=[], source_gap_evidence_record_ids=[],
        library_name="builtin", library_version="1", metric_id="mean",
    )
    overrides = [
        {},  # Normal metric identity is not an exception.
        {"invalid_reason": "STALE_DATA"},
        {"warning_flags": ["METRIC:mean", "SOURCE_WARNING"]},
        {"source_gap_event_ids": ["gap-1"]},
        {"source_gap_evidence_record_ids": ["evidence-1"]},
        {"backend_warnings": ["NUMERICAL_WARNING"]},
        {"n_valid": 9},
        {},
    ]
    rows = [{**row, **extra, "event_time": row["event_time"] + timedelta(seconds=i)}
            for i, extra in enumerate(overrides)]
    table = pa.Table.from_pylist(rows, schema=STATISTICAL_AUDIT_SCHEMA)
    if chunked:
        table = pa.concat_tables([table.slice(0, 3), table.slice(3, 2), table.slice(5)])
    sparse = exception_audit(table)
    assert sparse.to_pylist() == rows[1:7]
    assert _summary(sparse)["exception_row_count"] == 6
    assert _summary(sparse)["library_version"] == "1"


def test_false_validity_and_extra_source_warning_are_exceptions():
    row = _audit_table(L2_PRIMITIVE_AUDIT_SCHEMA, 1).to_pylist()[0]
    row.update(is_valid=True, invalid_reason=None, source_quality_flags=["SHARED"])
    rows = [row, {**row, "is_valid": False},
            {**row, "source_quality_flags": ["SHARED", "DEPTH_BOOK_INVALID"]}]
    table = pa.Table.from_pylist(rows, schema=L2_PRIMITIVE_AUDIT_SCHEMA)
    sparse = exception_audit(table)
    assert sparse.to_pylist() == rows[1:]
    assert _summary(sparse)["shared_source_quality_flags"] == ["SHARED"]


@pytest.mark.parametrize("schema", [
    L2_PRIMITIVE_AUDIT_SCHEMA, BUSINESS_AUDIT_SCHEMA, STATISTICAL_AUDIT_SCHEMA,
])
def test_empty_input_remains_valid_sparse_audit(schema, tmp_path):
    sparse = exception_audit(schema.empty_table())
    assert _summary(sparse)["covered_row_count"] == 0
    path = tmp_path / "empty.parquet"
    write_audit_parquet(sparse, path)
    assert pq.read_table(path).equals(sparse)


@pytest.mark.parametrize("with_gap", [False, True])
def test_detectors_read_identical_quality_events_from_dense_and_sparse_audits(tmp_path, with_gap):
    rows = _audit_table(BUSINESS_AUDIT_SCHEMA, 3).to_pylist()
    for row in rows:
        row.update(invalid_reason=None, warning_flags=[], n_total=10, n_valid=10,
                   source_gap_event_ids=[], source_gap_evidence_record_ids=[])
    if with_gap:
        rows[1].update(invalid_reason="KNOWN_SOURCE_GAP",
                       source_gap_event_ids=["gap-1"],
                       source_gap_evidence_record_ids=["evidence-1"])
    table = pa.Table.from_pylist(rows, schema=BUSINESS_AUDIT_SCHEMA)
    event_lists = []
    for name, audit in [("dense", table), ("sparse", exception_audit(table))]:
        path = tmp_path / f"{name}.parquet"
        write_audit_parquet(audit, path)
        ref = ArtifactRef(artifact_id=name, artifact_type="business_window_audit",
                          schema_version="business_window_audit_v3", uri=path.as_uri(),
                          content_hash="unused-in-this-reader", row_count=audit.num_rows)
        event_lists.append(list(iter_audit_quality_events(ref)))
    assert event_lists[0] == event_lists[1]
    assert len(event_lists[1]) == int(with_gap)
