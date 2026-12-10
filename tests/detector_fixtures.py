"""Serialized persisted FeatureResult fixtures for detector tests."""

from __future__ import annotations

import hashlib
import json
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import Any

import pyarrow as pa
import pyarrow.parquet as pq

from quantsage_discovery.core.registry import Registry
from quantsage_discovery.research.catalog import FeatureCatalog
from quantsage_discovery.research.detectors.common import load_registry_inputs
from quantsage_discovery.research.providers import (
    FEATURE_VALUES_SCHEMA,
    FEATURE_VALUES_SCHEMA_VERSION,
)
from quantsage_discovery.research.service import ResearchService
from tests.research_catalog_fixtures import (
    feature_set_document,
    recipe_item,
    register_synthetic_catalog,
)

INSTRUMENT = "T2603"
TRADE_DATE = "2026-01-05"
SESSION = "synthetic:2026-01-05:continuous_morning"
SESSION_START = datetime(2026, 1, 5, 1, 30, tzinfo=UTC)


def _hash(path: Path) -> str:
    return "sha256:" + hashlib.sha256(path.read_bytes()).hexdigest()


def _artifact_ref(
    path: Path,
    *,
    artifact_type: str,
    schema_version: str,
    run_id: str,
    stage_run_id: str,
    row_count: int,
    time_min: str | None,
    time_max: str | None,
) -> dict[str, Any]:
    digest = _hash(path)
    manifest_path = path.with_name("manifest.json")
    ref = {
        "artifact_id": "art_" + digest.removeprefix("sha256:"),
        "artifact_type": artifact_type,
        "schema_version": schema_version,
        "uri": path.resolve().as_uri(),
        "content_hash": digest,
        "manifest_uri": manifest_path.resolve().as_uri(),
        "partition_keys": {
            "instrument_id": INSTRUMENT,
            "trade_date": TRADE_DATE,
            "session_id": SESSION,
        },
        "row_count": row_count,
        "time_min": time_min,
        "time_max": time_max,
        "run_id": run_id,
        "stage_run_id": stage_run_id,
        "stage_name": "detector_fixture_upstream",
        "stage_version": "fixture_v1",
        "cache_key": digest,
    }
    manifest = {
        "artifact_id": ref["artifact_id"],
        "artifact_type": artifact_type,
        "schema_version": schema_version,
        "uri": ref["uri"],
        "content_hash": digest,
        "manifest_uri": ref["manifest_uri"],
        "run_id": run_id,
        "stage_run_id": stage_run_id,
        "stage_name": ref["stage_name"],
        "stage_version": ref["stage_version"],
        "cache_key": digest,
        "config_hash": digest,
        "code_revision": "fixture",
        "input_artifact_ids": [],
        "data_snapshot_id": "snapshot_fixture",
        "split_id": "detector_fixture_split",
        "partition_keys": ref["partition_keys"],
        "time_min": time_min,
        "time_max": time_max,
        "row_count": row_count,
        "quality_flags": [],
        "created_at": "2026-01-05T00:00:00+00:00",
    }
    manifest_path.write_text(
        json.dumps(manifest, sort_keys=True, separators=(",", ":")) + "\n",
        encoding="utf-8",
    )
    return ref


def _value_table(rows: list[dict[str, Any]]) -> pa.Table:
    return pa.Table.from_pylist([
        {
            "event_time": row["event_time"],
            "available_time": row.get("available_time"),
            "instrument_id": row.get("instrument_id", INSTRUMENT),
            "trade_date": row.get("trade_date", TRADE_DATE),
            "session_id": row.get("session_id", SESSION),
            "value": row.get("value"),
        }
        for row in rows
    ], schema=FEATURE_VALUES_SCHEMA)


def _audit_table(rows: list[dict[str, Any]], *, with_availability: bool) -> pa.Table:
    fields = [
        pa.field("event_time", pa.timestamp("us", tz="UTC"), nullable=False),
        pa.field("instrument_id", pa.string(), nullable=False),
        pa.field("trade_date", pa.string(), nullable=False),
        pa.field("session_id", pa.string(), nullable=False),
        pa.field("is_valid", pa.bool_()),
        pa.field("invalid_reason", pa.string()),
        pa.field("source_gap_event_ids", pa.list_(pa.string()), nullable=False),
        pa.field("source_gap_evidence_record_ids", pa.list_(pa.string()), nullable=False),
        pa.field("warning_flags", pa.list_(pa.string()), nullable=False),
    ]
    if with_availability:
        fields.insert(4, pa.field("available_time", pa.timestamp("us", tz="UTC")))
    schema = pa.schema(fields)
    return pa.Table.from_pylist([
        {
            "event_time": row["event_time"],
            "available_time": row.get("available_time"),
            "instrument_id": row.get("instrument_id", INSTRUMENT),
            "trade_date": row.get("trade_date", TRADE_DATE),
            "session_id": row.get("session_id", SESSION),
            "is_valid": row.get("is_valid"),
            "invalid_reason": row.get("invalid_reason"),
            "source_gap_event_ids": row.get("source_gap_event_ids", []),
            "source_gap_evidence_record_ids": row.get(
                "source_gap_evidence_record_ids", []
            ),
            "warning_flags": row.get("warning_flags", []),
        }
        for row in rows
    ], schema=schema)


@dataclass
class DetectorSourceFixture:
    registry: Registry
    service: ResearchService
    catalog: FeatureCatalog
    feature_set_ref: str
    input_run_id: str
    split_ref: dict[str, str]
    item_ids: tuple[str, ...]
    raw_rows: dict[str, list[dict[str, Any]]]
    audit_rows: dict[str, list[dict[str, Any]]]
    audit_with_availability: bool
    scope: dict[str, Any]

    def resolve(self):
        config_items = [
            {
                "item_id": item_id,
                "direction": "two_sided",
                "detectors": ["robust_z", "cusum"],
            }
            for item_id in self.item_ids
        ]
        return load_registry_inputs(
            self.registry,
            feature_set_ref=self.feature_set_ref,
            input_run_refs=[self.input_run_id],
            items=config_items,
            split_ref=self.split_ref,
        )


def make_detector_source(
    workspace: Path,
    *,
    rows: list[dict[str, Any]],
    item_ids: tuple[str, ...] = ("signal",),
    unselected_item_ids: tuple[str, ...] = ("unselected",),
    audit_rows: list[dict[str, Any]] | None = None,
    audit_with_availability: bool = False,
    scope_end: datetime | None = None,
    quality_flags: list[str] | None = None,
) -> DetectorSourceFixture:
    workspace.mkdir(parents=True, exist_ok=True)
    registry = Registry(workspace / "research.duckdb")
    service = ResearchService(registry)
    register_synthetic_catalog(service)
    all_items = [*item_ids, *unselected_item_ids]
    document = feature_set_document(
        feature_set_id="detector_fixture",
        items=[
            recipe_item(
                item_id,
                alias=item_id,
                step=3,
                parameters={"scale": index + 1},
            )
            for index, item_id in enumerate(all_items)
        ],
    )
    draft = service.save_feature_set(document)
    frozen = service.freeze_feature_set(
        "detector_fixture@1", expected_revision=draft["draft_revision"]
    )
    split_path = workspace / "split.json"
    split_document = {
        "schema_version": "split_manifest_v1",
        "split_id": "detector_fixture_split",
        "read_ranges": [{
            "instruments": [INSTRUMENT],
            "start": SESSION_START.isoformat(),
            "end": (scope_end or SESSION_START + timedelta(hours=1)).isoformat(),
            "session_filter": [SESSION],
        }],
    }
    split_path.write_text(
        json.dumps(split_document, sort_keys=True, separators=(",", ":")) + "\n",
        encoding="utf-8",
    )
    split_ref = {
        "uri": split_path.resolve().as_uri(),
        "content_hash": _hash(split_path),
        "split_id": "detector_fixture_split",
    }
    input_run_id = "run_detector_input"
    registry.create_run(
        run_id=input_run_id,
        config={"fixture": True},
        config_hash="sha256:" + "1" * 64,
        data_snapshot_id="snapshot_fixture",
        split_id="detector_fixture_split",
        as_of_cutoff=(scope_end or SESSION_START + timedelta(hours=1)).isoformat(),
        code_revision="fixture",
        graph={"fixture": True},
    )
    resolved = {item["item_id"]: item for item in frozen["resolved_items"]}
    if audit_rows is None:
        audit_rows = [
            {
                "event_time": row["event_time"],
                "available_time": row.get("available_time"),
                "is_valid": True,
                "invalid_reason": None,
            }
            for row in rows
        ]
    raw_rows: dict[str, list[dict[str, Any]]] = {}
    audits: dict[str, list[dict[str, Any]]] = {}
    for index, item_id in enumerate(item_ids):
        output = resolved[item_id]["outputs"][0]
        feature_ref = output["feature_ref"]
        definition_hash = output["definition_hash"]
        stage_run_id = f"stage_input_{index}"
        run_root = (
            workspace / "artifacts" / "runs" / input_run_id / "stages" / stage_run_id
            / "artifacts"
        )
        value_path = run_root / "result" / "payload"
        audit_path = run_root / "audit" / "payload"
        value_path.parent.mkdir(parents=True, exist_ok=True)
        audit_path.parent.mkdir(parents=True, exist_ok=True)
        value_table = _value_table(rows)
        audit_table = _audit_table(audit_rows, with_availability=audit_with_availability)
        pq.write_table(value_table, value_path, compression="zstd")
        pq.write_table(audit_table, audit_path, compression="zstd")
        value_ref = _artifact_ref(
            value_path,
            artifact_type="feature_values",
            schema_version=FEATURE_VALUES_SCHEMA_VERSION,
            run_id=input_run_id,
            stage_run_id=stage_run_id,
            row_count=value_table.num_rows,
            time_min=rows[0]["event_time"].astimezone(UTC).isoformat(),
            time_max=rows[-1]["event_time"].astimezone(UTC).isoformat(),
        )
        audit_ref = _artifact_ref(
            audit_path,
            artifact_type="synthetic_window_audit",
            schema_version="synthetic_window_audit_v1",
            run_id=input_run_id,
            stage_run_id=stage_run_id,
            row_count=audit_table.num_rows,
            time_min=rows[0]["event_time"].astimezone(UTC).isoformat(),
            time_max=rows[-1]["event_time"].astimezone(UTC).isoformat(),
        )
        result_id = f"result_input_{index}"
        scope = {
            "exchange": "CFFEX",
            "instrument_id": INSTRUMENT,
            "trade_date": TRADE_DATE,
            "session_id": SESSION,
            "start": rows[0]["event_time"].astimezone(UTC).isoformat(),
            "end": (scope_end or SESSION_START + timedelta(hours=1)).astimezone(UTC).isoformat(),
        }
        result = {
            "schema_version": "feature_result_v1",
            "result_id": result_id,
            "feature_ref": feature_ref,
            "definition_hash": definition_hash,
            "source_ref": "detector_fixture_source@1",
            "source_refs": ["detector_fixture_source@1"],
            "split_ref": split_ref,
            "scope": scope,
            "processed_scope": scope,
            "required_history": {
                "start": scope["start"],
                "end": scope["end"],
                "session_id": SESSION,
            },
            "input_result_refs": [],
            "producer_run_id": input_run_id,
            "producer_work_id": f"work_input_{index}",
            "producer_work_key": f"work_input_{index}",
            "producer_stage_run_id": stage_run_id,
            "producer_stage_name": "detector_fixture_upstream",
            "producer_stage_version": "fixture_v1",
            "producer_attempt": 1,
            "computation_fingerprint": value_ref["content_hash"],
            "artifacts": [
                {
                    "artifact_role": "feature_values",
                    "artifact_ref": value_ref,
                    "hash": value_ref["content_hash"],
                    "schema": FEATURE_VALUES_SCHEMA_VERSION,
                    "columns": list(FEATURE_VALUES_SCHEMA.names),
                    "row_count": value_table.num_rows,
                },
                {
                    "artifact_role": "window_audit",
                    "artifact_ref": audit_ref,
                    "hash": audit_ref["content_hash"],
                    "schema": "synthetic_window_audit_v1",
                    "columns": audit_table.schema.names,
                    "row_count": audit_table.num_rows,
                },
            ],
            "quality": {
                "n_total": value_table.num_rows,
                "n_valid": sum(row.get("value") is not None for row in rows),
                "invalid_reason_counts": {},
                "flags": quality_flags or [],
            },
            "time_metadata": {
                "availability_mode": "research_only",
                "event_time_column": "event_time",
                "available_time_column": None,
                "available_time_observed_count": sum(
                    row.get("available_time") is not None for row in rows
                ),
                "timezone": "UTC",
                "session_id": SESSION,
            },
            "created_at": "2026-01-05T00:00:00+00:00",
        }
        result_json = json.dumps(result, sort_keys=True, separators=(",", ":"))
        registry._call(
            lambda connection, result=result, result_json=result_json, index=index: (
                connection.execute(
                    "INSERT INTO feature_results(result_id,feature_ref,definition_hash,source_ref,"
                    "split_id,scope_json,required_history_json,computation_fingerprint,"
                    "producer_run_id,producer_work_key,result_json,created_at) "
                    "VALUES(?,?,?,?,?,?,?,?,?,?,?,?)",
                    (
                        result["result_id"],
                        result["feature_ref"],
                        result["definition_hash"],
                        result["source_ref"],
                        "detector_fixture_split",
                        json.dumps(result["scope"], sort_keys=True, separators=(",", ":")),
                        json.dumps(
                            result["required_history"], sort_keys=True, separators=(",", ":")
                        ),
                        result["computation_fingerprint"],
                        input_run_id,
                        result["producer_work_key"],
                        result_json,
                        result["created_at"],
                    ),
                )
                and connection.execute(
                    "INSERT INTO run_result_links(run_id,work_key,result_id,relation,created_at) "
                    "VALUES(?,?,?,?,?)",
                    (
                        input_run_id,
                        result["producer_work_key"],
                        result["result_id"],
                        "PRODUCED",
                        result["created_at"],
                    ),
                )
            )
        )
        raw_rows[item_id] = rows
        audits[item_id] = audit_rows
    return DetectorSourceFixture(
        registry=registry,
        service=service,
        catalog=FeatureCatalog(registry),
        feature_set_ref="detector_fixture@1",
        input_run_id=input_run_id,
        split_ref=split_ref,
        item_ids=item_ids,
        raw_rows=raw_rows,
        audit_rows=audits,
        audit_with_availability=audit_with_availability,
        scope={
            "instruments": [INSTRUMENT],
            "start": rows[0]["event_time"].astimezone(UTC).isoformat(),
            "end": (scope_end or SESSION_START + timedelta(hours=1)).astimezone(UTC).isoformat(),
        },
    )


def event_config(
    fixture: DetectorSourceFixture,
    *,
    min_obs: int = 3,
    baseline_window: str = "5s",
    max_age: str = "2s",
    items: list[dict[str, Any]] | None = None,
    start: str | None = None,
    end: str | None = None,
) -> dict[str, Any]:
    return {
        "event_engine": {
            "schema_version": "event_engine_v1",
            "enabled": True,
            "feature_set_ref": fixture.feature_set_ref,
            "input_run_refs": [fixture.input_run_id],
            "split_ref": fixture.split_ref,
            "scope": {
                "instruments": [INSTRUMENT],
                "start": start or fixture.scope["start"],
                "end": end or fixture.scope["end"],
            },
            "missing_dependencies": "error",
            "availability_mode": "research_only",
            "unknown_availability_policy": "event_time_replay",
            "sampling": {
                "interval": "1s",
                "grid_origin": "session_start",
                "alignment": "backward_asof",
                "max_feature_age": max_age,
                "on_gap": "reset",
                "on_session_boundary": "reset",
            },
            "robust_z": {
                "baseline_window": baseline_window,
                "min_obs": min_obs,
                "scale": "MAD",
                "scale_multiplier": 1.4826,
                "event_threshold": 3.0,
                "strong_event_threshold": 4.0,
                "mad_zero_policy": "discrete_change",
            },
            "cusum": {
                "input": "robust_z",
                "k": 0.5,
                "h": 5.0,
                "reset_threshold": 0.5,
                "reset_duration": "3s",
            },
            "items": items or [
                {
                    "item_id": item_id,
                    "direction": "two_sided",
                    "detectors": ["robust_z", "cusum"],
                }
                for item_id in fixture.item_ids
            ],
        }
    }
