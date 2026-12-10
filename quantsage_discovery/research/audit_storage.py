"""Sparse exception audits with compact Parquet encoding.

Keep the public Arrow column schemas intact. File metadata identifies the sparse
policy, records coverage, and retains shared provenance and source warnings.
"""

from __future__ import annotations

import json
from pathlib import Path

import pyarrow as pa
import pyarrow.compute as pc
import pyarrow.parquet as pq

AUDIT_STORAGE_POLICY = "exceptions_v1"


def exception_audit(table: pa.Table) -> pa.Table:
    """Retain row exceptions; represent common source warnings once per file.

    An omitted row has no row-specific exception under this policy. It can still
    carry the source warnings recorded in shared_source_quality_flags. Missing
    or corrupt audit files never mean that their covered values were normal.
    """
    metadata = dict(table.schema.metadata or {})
    shared_flags: set[str] = set()
    if table.num_rows and "source_quality_flags" in table.column_names:
        column = table["source_quality_flags"]
        shared_flags = set(column[0].as_py() or ())
        for chunk in column.chunks:
            if not shared_flags:
                break
            for flags in chunk.to_pylist():
                shared_flags.intersection_update(flags or ())
                if not shared_flags:
                    break

    mask = pa.array([False] * table.num_rows, type=pa.bool_())
    if "invalid_reason" in table.column_names:
        mask = pc.or_(mask, pc.is_valid(table["invalid_reason"]))
    if "is_valid" in table.column_names:
        mask = pc.or_(mask, pc.fill_null(pc.invert(table["is_valid"]), True))
    if {"n_total", "n_valid"}.issubset(table.column_names):
        incomplete = pc.less(table["n_valid"], table["n_total"])
        mask = pc.or_(mask, pc.fill_null(incomplete, True))
    row_indices = None
    for name in (
        "source_quality_flags", "warning_flags", "backend_warnings",
        "source_gap_event_ids", "source_gap_evidence_record_ids",
    ):
        if name not in table.column_names:
            continue
        column = table[name]
        if name == "warning_flags" or (name == "source_quality_flags" and shared_flags):
            flags = pc.list_flatten(column)
            if name == "warning_flags":
                # Step 05 puts METRIC:<name> in every row; it is identity, not a warning.
                relevant = pc.invert(pc.starts_with(flags, pattern="METRIC:"))
            else:
                relevant = pc.invert(pc.is_in(flags, value_set=pa.array(sorted(shared_flags))))
            parents = pc.filter(pc.list_parent_indices(column), relevant)
            if row_indices is None:
                row_indices = pa.array(range(table.num_rows), type=pa.int64())
            has_warning = pc.is_in(row_indices, value_set=parents)
        else:
            has_warning = pc.greater(pc.list_value_length(column), 0)
        mask = pc.or_(mask, pc.fill_null(has_warning, True))

    sparse = table.filter(mask)
    summary = {
        "policy": AUDIT_STORAGE_POLICY,
        "covered_row_count": table.num_rows,
        "exception_row_count": sparse.num_rows,
        "omitted_row_count": table.num_rows - sparse.num_rows,
        "shared_source_quality_flags": sorted(shared_flags),
    }
    # Retain constant backend identity even when every statistical row is normal.
    for name in (
        "metric_id", "library_name", "library_metric_name", "library_version",
        "source_revision", "parameters_json", "input_unit", "output_unit",
        "backend_kind", "count_basis", "gap_manifest_uri", "gap_manifest_hash",
        "gap_policy_version", "dependency_mask", "raw_file_sha256",
    ):
        if table.num_rows and name in table.column_names:
            column = table[name]
            if pa.types.is_list(column.type):
                first = column[0].as_py()
                constant = all(value == first for chunk in column.chunks for value in chunk.to_pylist())
            else:
                constant = len(pc.unique(column)) == 1
                first = column[0].as_py()
            if constant:
                summary[name] = first
    metadata[b"quantsage.audit.storage"] = json.dumps(summary, sort_keys=True).encode()
    return sparse.replace_schema_metadata(metadata)


def write_audit_parquet(table: pa.Table, path: Path) -> None:
    """Write an audit without dropping fields, rows, precision or metadata."""
    encodings = {}
    for field in table.schema:
        if pa.types.is_timestamp(field.type) or field.name == "raw_row_index":
            encodings[field.name] = "DELTA_BINARY_PACKED"
        elif field.name == "record_id" and pa.types.is_string(field.type):
            encodings[field.name] = "DELTA_BYTE_ARRAY"
        elif pa.types.is_floating(field.type):
            encodings[field.name] = "BYTE_STREAM_SPLIT"
    pq.write_table(
        table,
        path,
        compression="zstd",
        compression_level=3,
        version="2.6",
        use_dictionary=[name for name in table.column_names if name not in encodings],
        column_encoding=encodings,
    )
