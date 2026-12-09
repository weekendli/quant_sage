"""Persistent detector execution on the existing Registry and ArtifactStore."""

from __future__ import annotations

import fcntl
import json
import os
import time
from collections import defaultdict
from collections.abc import Callable, Mapping, Sequence
from contextlib import contextmanager
from datetime import UTC, datetime
from pathlib import Path
from statistics import median
from types import SimpleNamespace
from typing import Any

import pyarrow as pa
import pyarrow.parquet as pq

from quantsage_discovery.core.artifacts import (
    ArtifactStore,
    artifact_path,
    durable_write_json,
    hash_path,
)
from quantsage_discovery.core.errors import ArtifactValidationError
from quantsage_discovery.core.registry import Registry
from quantsage_discovery.core.types import (
    ArtifactManifest,
    ArtifactRef,
    ResourceBudget,
    RunContext,
    StageResult,
    StageStatus,
)
from quantsage_discovery.core.utils import canonical_json
from quantsage_discovery.research.errors import CoverageInsufficientError

from .common import (
    DetectorConfigError,
    DetectorInput,
    canonical_hash,
    empty_table,
    iso_time,
    iter_audit_quality_events,
    load_registry_inputs,
    normalize_duration,
    restore_detector_inputs,
    time_text,
)
from .events import (
    DETECTOR_MANIFEST_SCHEMA_VERSION,
    DETECTOR_SCORE_SCHEMA,
    DETECTOR_SCORE_SCHEMA_VERSION,
    EVENT_CHECKPOINT_SCHEMA_VERSION,
    EVENT_EPISODE_SCHEMA,
    EVENT_EPISODE_SCHEMA_VERSION,
    EVENT_QUALITY_SCHEMA_VERSION,
    EVENT_TRIGGER_SCHEMA,
    EVENT_TRIGGER_SCHEMA_VERSION,
    EventRunContext,
    EventSeriesProcessor,
    event_config_hash,
    event_execution_identity,
    event_identity,
    resolve_event_config,
)

STAGE_NAME = "research_step_6"
STAGE_VERSION = "event_engine_v1"
CODE_REVISION = "event_engine_v1"


def _json_validator(expected: str):
    def validate(path: Path) -> None:
        try:
            document = json.loads(path.read_text(encoding="utf-8"))
        except (OSError, json.JSONDecodeError) as exc:
            raise ArtifactValidationError(f"invalid detector JSON artifact: {exc}") from exc
        if not isinstance(document, dict) or document.get("schema_version") != expected:
            raise ArtifactValidationError(f"detector JSON artifact must be {expected}")

    return validate


def _parquet_validator(schema: pa.Schema):
    def validate(path: Path) -> None:
        try:
            actual = pq.read_schema(path)
        except Exception as exc:
            raise ArtifactValidationError(f"cannot read detector Parquet: {exc}") from exc
        if not actual.equals(schema, check_metadata=False):
            raise ArtifactValidationError("detector Parquet schema does not match its contract")

    return validate


def _detector_store(registry: Registry) -> ArtifactStore:
    store = ArtifactStore(registry.path.parent / "artifacts")
    store.register_validator(
        "detector_score_table", DETECTOR_SCORE_SCHEMA_VERSION,
        _parquet_validator(DETECTOR_SCORE_SCHEMA),
    )
    store.register_validator(
        "event_trigger_table", EVENT_TRIGGER_SCHEMA_VERSION,
        _parquet_validator(EVENT_TRIGGER_SCHEMA),
    )
    store.register_validator(
        "event_episode_table", EVENT_EPISODE_SCHEMA_VERSION,
        _parquet_validator(EVENT_EPISODE_SCHEMA),
    )
    store.register_validator(
        "detector_manifest", DETECTOR_MANIFEST_SCHEMA_VERSION,
        _json_validator(DETECTOR_MANIFEST_SCHEMA_VERSION),
    )
    store.register_validator(
        "event_quality_report", EVENT_QUALITY_SCHEMA_VERSION,
        _json_validator(EVENT_QUALITY_SCHEMA_VERSION),
    )
    store.register_validator(
        "event_checkpoint", EVENT_CHECKPOINT_SCHEMA_VERSION,
        _json_validator(EVENT_CHECKPOINT_SCHEMA_VERSION),
    )
    return store


def _verify_split_ref(split_ref: Mapping[str, Any]) -> None:
    uri = split_ref.get("uri")
    expected = split_ref.get("content_hash")
    if not isinstance(uri, str) or not isinstance(expected, str):
        raise DetectorConfigError("split_ref must contain uri and content_hash")
    path = artifact_path(uri)
    if not path.is_file():
        raise DetectorConfigError(f"frozen split_ref artifact is missing: {path}")
    actual = hash_path(path)
    if actual != expected:
        raise DetectorConfigError(
            f"frozen split_ref hash changed: expected {expected}, found {actual}"
        )
    try:
        document = json.loads(path.read_text(encoding="utf-8"))
    except (OSError, json.JSONDecodeError) as exc:
        raise DetectorConfigError(f"frozen split_ref is not valid JSON: {exc}") from exc
    if document.get("split_id") != split_ref.get("split_id"):
        raise DetectorConfigError("split_ref.split_id disagrees with the frozen split manifest")


def _scope_intersection(
    config_scope: Mapping[str, Any],
    result_scope: Mapping[str, Any],
) -> tuple[datetime, datetime] | None:
    configured_start = iso_time(config_scope["start"], "scope.start")
    configured_end = iso_time(config_scope["end"], "scope.end")
    result_start = iso_time(result_scope["start"], "result.scope.start")
    result_end = iso_time(result_scope["end"], "result.scope.end")
    start = max(configured_start, result_start)
    end = min(configured_end, result_end)
    if start >= end:
        return None
    return start, end


def _group_inputs(
    config: Mapping[str, Any],
    inputs: DetectorInput,
) -> list[dict[str, Any]]:
    by_scope: dict[tuple[str, str, str], list[Any]] = defaultdict(list)
    for selected in inputs.results:
        scope = selected.result.get("scope")
        if not isinstance(scope, Mapping):
            raise DetectorConfigError("selected FeatureResult has no scope")
        instrument = str(scope.get("instrument_id", ""))
        if instrument not in config["scope"]["instruments"]:
            continue
        session_id = str(scope.get("session_id", ""))
        sessions = config["scope"].get("session_filter")
        if sessions is not None and session_id not in sessions:
            continue
        intersection = _scope_intersection(config["scope"], scope)
        if intersection is None:
            continue
        by_scope[(instrument, str(scope.get("trade_date")), session_id)].append(selected)

    if not by_scope:
        raise DetectorConfigError("the selected scope does not intersect any persisted FeatureResult")
    expected_items = set(inputs.selected_items)
    for key, selected_results in by_scope.items():
        missing = expected_items - {selected.item_id for selected in selected_results}
        if missing:
            raise DetectorConfigError(
                f"selected scope {key} is missing persisted results for items: {sorted(missing)}"
            )
    groups = []
    for key, selected_results in sorted(by_scope.items()):
        for selected in sorted(
            selected_results, key=lambda item: inputs.selected_items.index(item.item_id)
        ):
            scope = selected.result["scope"]
            start, end = _scope_intersection(config["scope"], scope)
            session_start_text = config["scope"].get("session_starts", {}).get(key[2])
            session_start = (
                iso_time(session_start_text, f"scope.session_starts.{key[2]}")
                if session_start_text is not None
                else iso_time(scope["start"], "result.scope.start")
            )
            groups.append({
                "instrument_id": key[0],
                "trade_date": key[1],
                "session_id": key[2],
                "authorized_start": iso_time(scope["start"], "result.scope.start"),
                "session_start": session_start,
                "start": start,
                "end": end,
                "results": [selected],
            })
    return groups


def _validate_split_coverage(
    config: Mapping[str, Any],
    groups: Sequence[Mapping[str, Any]],
) -> None:
    path = artifact_path(config["split_ref"]["uri"])
    try:
        document = json.loads(path.read_text(encoding="utf-8"))
    except (OSError, json.JSONDecodeError) as exc:
        raise DetectorConfigError(f"cannot read frozen split coverage: {exc}") from exc
    ranges = document.get("read_ranges")
    if not isinstance(ranges, list) or not ranges:
        raise CoverageInsufficientError(
            "frozen split read_ranges must be a non-empty array; "
            "role alone does not authorize dates"
        )
    normalized = []
    for index, item in enumerate(ranges):
        if not isinstance(item, Mapping):
            raise DetectorConfigError(f"split.read_ranges[{index}] must be an object")
        instruments = item.get("instruments")
        sessions = item.get("session_filter")
        if not isinstance(instruments, list) or not instruments:
            raise DetectorConfigError(
                f"split.read_ranges[{index}].instruments must be non-empty"
            )
        if sessions is not None and not isinstance(sessions, list):
            raise DetectorConfigError(
                f"split.read_ranges[{index}].session_filter must be an array"
            )
        normalized.append({
            "instruments": set(instruments),
            "sessions": set(sessions) if sessions is not None else None,
            "start": iso_time(item["start"], f"split.read_ranges[{index}].start"),
            "end": iso_time(item["end"], f"split.read_ranges[{index}].end"),
        })
    for group in groups:
        if not any(
            group["instrument_id"] in item["instruments"]
            and (item["sessions"] is None or group["session_id"] in item["sessions"])
            and item["start"] <= group["start"] < group["end"] <= item["end"]
            for item in normalized
        ):
            raise CoverageInsufficientError(
                "selected result coverage is outside the frozen split authorization "
                f"for {group['instrument_id']} {group['session_id']}"
            )


def _iter_value_rows(ref: ArtifactRef, *, batch_rows: int = 65_536):
    path = artifact_path(ref.uri)
    parquet = pq.ParquetFile(path)
    columns = [
        name
        for name in (
            "event_time", "available_time", "instrument_id", "trade_date",
            "session_id", "value", "record_id",
        )
        if name in parquet.schema_arrow.names
    ]
    for batch in parquet.iter_batches(batch_size=batch_rows, columns=columns):
        yield from batch.to_pylist()


def _write_score_batches(
    output: Path,
    scores,
    *,
    batch_rows: int,
    expected_dimensions: tuple[str, str],
) -> tuple[int, str | None, str | None]:
    writer = pq.ParquetWriter(output, DETECTOR_SCORE_SCHEMA, compression="zstd")
    batch: list[dict[str, Any]] = []
    count = 0
    minimum = maximum = None
    try:
        for row in scores:
            batch.append(row)
            event_time = row["event_time"]
            minimum = event_time if minimum is None else min(minimum, event_time)
            maximum = event_time if maximum is None else max(maximum, event_time)
            if len(batch) >= batch_rows:
                writer.write_table(pa.Table.from_pylist(batch, schema=DETECTOR_SCORE_SCHEMA))
                count += len(batch)
                batch.clear()
        if batch:
            writer.write_table(pa.Table.from_pylist(batch, schema=DETECTOR_SCORE_SCHEMA))
            count += len(batch)
    finally:
        writer.close()
    return (
        count,
        None if minimum is None else time_text(minimum),
        None if maximum is None else time_text(maximum),
    )


def _checkpoint_path(store: ArtifactStore, run_id: str) -> Path:
    return store.root / ".checkpoints" / "event_engine" / f"{run_id}.json"


def _new_checkpoint(
    *,
    run_id: str,
    identity_hash: str,
    execution_identity_hash: str,
    code_revision: str,
    config_hash: str,
    input_hashes: dict[str, str],
    total_groups: int,
) -> dict[str, Any]:
    return {
        "schema_version": EVENT_CHECKPOINT_SCHEMA_VERSION,
        "run_id": run_id,
        "identity_hash": identity_hash,
        "execution_identity_hash": execution_identity_hash,
        "code_revision": code_revision,
        "config_hash": config_hash,
        "input_hashes": input_hashes,
        "next_group_index": 0,
        "score_shards": [],
        "triggers": [],
        "episodes": [],
        "group_reports": [],
        "current_group_state": None,
        "progress": {
            "schema_version": "event_progress_v1",
            "status": "RUNNING",
            "completed_groups": 0,
            "total_groups": total_groups,
            "scores": 0,
            "triggers": 0,
            "episodes": 0,
            "updated_at": datetime.now(UTC).isoformat(timespec="microseconds"),
        },
        "complete": False,
    }


def _validate_checkpoint(
    checkpoint: Mapping[str, Any],
    *,
    run_id: str,
    identity_hash: str,
    execution_identity_hash: str,
    code_revision: str,
    config_hash: str,
    input_hashes: dict[str, str],
) -> None:
    expected = {
        "schema_version": EVENT_CHECKPOINT_SCHEMA_VERSION,
        "run_id": run_id,
        "identity_hash": identity_hash,
        "execution_identity_hash": execution_identity_hash,
        "code_revision": code_revision,
        "config_hash": config_hash,
        "input_hashes": input_hashes,
    }
    for key, value in expected.items():
        if checkpoint.get(key) != value:
            raise DetectorConfigError(
                f"checkpoint {key} does not match the frozen detector identity"
            )


def _update_checkpoint_progress(
    checkpoint: dict[str, Any],
    *,
    completed_groups: int,
    status: str = "RUNNING",
) -> None:
    current = checkpoint.get("current_group_state") or {}
    current_fragments = current.get("fragments", [])
    score_rows = sum(
        int(item["row_count"]) for item in checkpoint.get("score_shards", [])
    ) + sum(int(item.get("row_count", 0)) for item in current_fragments)
    checkpoint["progress"] = {
        "schema_version": "event_progress_v1",
        "status": status,
        "completed_groups": completed_groups,
        "total_groups": int((checkpoint.get("progress") or {}).get("total_groups", 0)),
        "scores": score_rows,
        "triggers": len(checkpoint.get("triggers", [])),
        "episodes": len(checkpoint.get("episodes", [])),
        "updated_at": datetime.now(UTC).isoformat(timespec="microseconds"),
    }


def _json_safe(value: Any) -> Any:
    if isinstance(value, datetime):
        return time_text(value)
    if isinstance(value, Path):
        return value.as_posix()
    if isinstance(value, Mapping):
        return {str(key): _json_safe(item) for key, item in value.items()}
    if isinstance(value, (list, tuple, set)):
        return [_json_safe(item) for item in value]
    return value


def _read_table_rows(path: Path, schema: pa.Schema) -> list[dict[str, Any]]:
    if not path.is_file():
        return []
    table = pq.read_table(path, schema=schema)
    return table.to_pylist()


def _write_rows_table(
    path: Path,
    rows: Sequence[Mapping[str, Any]],
    schema: pa.Schema,
) -> None:
    timestamp_fields = {
        field.name for field in schema if pa.types.is_timestamp(field.type)
    }
    normalized_rows = []
    for row in rows:
        normalized = dict(row)
        for name in timestamp_fields:
            value = normalized.get(name)
            if isinstance(value, str):
                normalized[name] = iso_time(value, name)
        normalized_rows.append(normalized)
    table = (
        pa.Table.from_pylist(normalized_rows, schema=schema)
        if normalized_rows
        else empty_table(schema)
    )
    pq.write_table(table, path, compression="zstd", version="2.6")


def _write_score_fragment(
    path: Path,
    rows: Sequence[Mapping[str, Any]],
) -> None:
    if path.exists():
        path.unlink()
    _write_rows_table(path, rows, DETECTOR_SCORE_SCHEMA)


def _load_final_refs(
    store: ArtifactStore,
    *,
    run_id: str,
    stage_run_id: str,
    aliases: Sequence[str],
) -> dict[str, ArtifactRef]:
    refs: dict[str, ArtifactRef] = {}
    final_root = store.root / "runs" / run_id / "stages" / stage_run_id
    for alias in aliases:
        manifest_path = final_root / "artifacts" / alias / "manifest.json"
        if not manifest_path.is_file():
            raise DetectorConfigError(f"published detector manifest is missing for alias {alias}")
        try:
            manifest = ArtifactManifest.from_dict(
                json.loads(manifest_path.read_text(encoding="utf-8"))
            )
        except Exception as exc:
            raise DetectorConfigError(f"cannot recover published detector manifest: {exc}") from exc
        ref = manifest.to_ref()
        store.verify(ref)
        refs[alias] = ref
    return refs


def _existing_complete_run(
    registry: Registry,
    store: ArtifactStore,
    run_id: str,
    config_hash: str,
    *,
    code_revision: str | None = None,
) -> dict[str, Any] | None:
    run = registry.get_run(run_id)
    if run is None:
        return None
    if run.get("config_hash") != config_hash:
        raise DetectorConfigError("derived detector run_id collides with different configuration")
    if code_revision is not None and run.get("code_revision") != code_revision:
        raise DetectorConfigError(
            "derived detector run_id collides with a different compatibility revision"
        )
    stages = [
        stage for stage in registry.get_run_stages(run_id)
        if stage.get("stage_name") == STAGE_NAME
    ]
    if len(stages) != 1:
        return None
    stage = stages[0]
    if stage["status"] not in {StageStatus.SUCCEEDED.value, StageStatus.CACHED.value}:
        return None
    aliases = sorted(stage.get("artifacts", {}))
    for ref in stage.get("artifacts", {}).values():
        store.verify(ArtifactRef.from_dict(ref))
    manifest = json.loads(
        artifact_path(stage["artifacts"]["manifest"]["uri"]).read_text(encoding="utf-8")
    )
    return {
        "schema_version": "detector_run_result_v1",
        "status": "COMPLETE",
        "cached": True,
        "run_id": run_id,
        "stage_run_id": stage["stage_run_id"],
        "artifacts": {alias: stage["artifacts"][alias] for alias in aliases},
        "manifest": manifest,
    }


def _recover_published_stage(
    registry: Registry,
    store: ArtifactStore,
    *,
    run_id: str,
    stage_run_id: str,
) -> dict[str, Any] | None:
    final_root = store.root / "runs" / run_id / "stages" / stage_run_id
    if not final_root.is_dir():
        return None
    aliases = (
        "scores", "triggers", "episodes", "quality", "manifest", "checkpoint",
    )
    refs = _load_final_refs(
        store, run_id=run_id, stage_run_id=stage_run_id, aliases=aliases
    )
    stage = registry.get_stage_run_by_id(stage_run_id)
    if stage is None:
        raise DetectorConfigError("published detector bundle has no registered stage")
    run = registry.get_run(run_id)
    publication_revision = (
        run.get("code_revision") if run is not None else None
    ) or CODE_REVISION
    if stage["status"] in {
        StageStatus.PENDING.value, StageStatus.FAILED.value,
    }:
        registry.set_stage_running(
            stage_run_id,
            cache_key=refs["manifest"].cache_key or refs["manifest"].content_hash,
            config_hash=refs["manifest"].cache_key or refs["manifest"].content_hash,
            code_revision=publication_revision,
            inputs={},
        )
    if stage["status"] != StageStatus.RUNNING.value:
        return None
    registry.set_stage_complete(
        stage_run_id, StageStatus.SUCCEEDED, artifacts=refs,
        metrics={"recovered_published_bundle": 1},
    )
    registry.finish_run(run_id, "COMPLETE")
    manifest = json.loads(
        artifact_path(refs["manifest"].uri).read_text(encoding="utf-8")
    )
    return {
        "schema_version": "detector_run_result_v1",
        "status": "COMPLETE",
        "recovered": True,
        "run_id": run_id,
        "stage_run_id": stage_run_id,
        "artifacts": {alias: ref.to_dict() for alias, ref in refs.items()},
        "manifest": manifest,
    }


def _result_input_hashes(inputs: DetectorInput) -> dict[str, str]:
    return {
        result.result["result_id"]: canonical_hash({
            "value": result.value_hash,
            "audit": result.audit_hash,
            "value_schema": result.value_ref.schema_version,
            "audit_schema": result.audit_schema,
        })
        for result in inputs.results
    }


def event_execution_envelope(
    config: Mapping[str, Any],
    inputs: DetectorInput,
    *,
    code_revision: str,
) -> dict[str, Any]:
    """Return the shared scope-aware execution identity and deterministic IDs."""
    logical_identity = event_identity(config, inputs)
    logical_identity_hash = canonical_hash(logical_identity)
    execution_identity = event_execution_identity(
        config, inputs, code_revision=code_revision,
    )
    execution_identity_hash = canonical_hash(execution_identity)
    input_hashes = _result_input_hashes(inputs)
    run_seed = canonical_hash({
        "execution_identity_hash": execution_identity_hash,
        "input_hashes": input_hashes,
    }).removeprefix("sha256:")
    return {
        "logical_identity": logical_identity,
        "logical_identity_hash": logical_identity_hash,
        "execution_identity": execution_identity,
        "execution_identity_hash": execution_identity_hash,
        "input_hashes": input_hashes,
        "run_id": f"run_event_{run_seed[:32]}",
        "stage_run_id": f"stage_event_{run_seed[:32]}",
    }


def run_event_detector(
    registry: Registry,
    raw_config: Mapping[str, Any],
    *,
    code_revision: str = CODE_REVISION,
    score_batch_rows: int = 4096,
    fault_hook: Callable[[str, Mapping[str, Any]], None] | None = None,
    prepared_inputs: Mapping[str, Any] | None = None,
    expected_run_id: str | None = None,
) -> dict[str, Any]:
    """Resolve or restore one exact input bundle, then execute under a shared Run lock."""
    config = resolve_event_config(raw_config)
    _verify_split_ref(config["split_ref"])
    inputs = (
        restore_detector_inputs(prepared_inputs, registry=registry)
        if prepared_inputs is not None
        else load_registry_inputs(
            registry,
            feature_set_ref=config["feature_set_ref"],
            input_run_refs=config["input_run_refs"],
            items=config["items"],
            split_ref=config["split_ref"],
            scope=config["scope"],
        )
    )
    envelope = event_execution_envelope(
        config, inputs, code_revision=code_revision,
    )
    run_id = envelope["run_id"]
    if expected_run_id is not None and expected_run_id != run_id:
        raise DetectorConfigError(
            "frozen event configuration and inputs do not match the registered Run identity"
        )
    store = _detector_store(registry)
    with _event_run_lock(store, run_id):
        return _run_event_detector_prepared(
            registry,
            config,
            inputs,
            code_revision=code_revision,
            score_batch_rows=score_batch_rows,
            fault_hook=fault_hook,
        )


@contextmanager
def _event_run_lock(store: ArtifactStore, run_id: str):
    lock_root = store.root / ".execution-locks"
    lock_root.mkdir(parents=True, exist_ok=True)
    lock_path = lock_root / f"{run_id}.lock"
    descriptor = os.open(lock_path, os.O_CREAT | os.O_RDWR | os.O_CLOEXEC, 0o600)
    os.fchmod(descriptor, 0o600)
    try:
        fcntl.flock(descriptor, fcntl.LOCK_EX)
        yield
    finally:
        fcntl.flock(descriptor, fcntl.LOCK_UN)
        os.close(descriptor)


def _run_event_detector_prepared(
    registry: Registry,
    config: Mapping[str, Any],
    inputs: DetectorInput,
    *,
    code_revision: str = CODE_REVISION,
    score_batch_rows: int = 4096,
    fault_hook: Callable[[str, Mapping[str, Any]], None] | None = None,
) -> dict[str, Any]:
    """Execute one explicit event_engine_v1 Run and publish immutable artifacts."""
    if type(score_batch_rows) is not int or score_batch_rows < 1:
        raise DetectorConfigError("score_batch_rows must be a positive integer")
    if fault_hook is not None and not callable(fault_hook):
        raise DetectorConfigError("fault_hook must be callable or None")
    started = time.perf_counter()
    envelope = event_execution_envelope(
        config, inputs, code_revision=code_revision,
    )
    identity = envelope["logical_identity"]
    identity_hash = envelope["logical_identity_hash"]
    execution_identity = envelope["execution_identity"]
    execution_identity_hash = envelope["execution_identity_hash"]
    config_hash = event_config_hash(config)
    input_hashes = envelope["input_hashes"]
    run_id = envelope["run_id"]
    stage_run_id = envelope["stage_run_id"]
    store = _detector_store(registry)

    existing = _existing_complete_run(
        registry, store, run_id, config_hash, code_revision=code_revision,
    )
    if existing is not None:
        return existing
    recovered = _recover_published_stage(
        registry, store, run_id=run_id, stage_run_id=stage_run_id
    )
    if recovered is not None:
        return recovered

    groups = _group_inputs(config, inputs)
    _validate_split_coverage(config, groups)
    if registry.get_run(run_id) is None:
        registry.create_run(
            run_id=run_id,
            config=config,
            config_hash=config_hash,
            data_snapshot_id=canonical_hash(input_hashes),
            split_id=config["split_ref"]["split_id"],
            as_of_cutoff=config["scope"]["end"],
            code_revision=code_revision,
            graph={
                "schema_version": "event_engine_graph_v1",
                "stage": STAGE_NAME,
                "stage_version": STAGE_VERSION,
                "identity_hash": identity_hash,
            },
        )
    else:
        current_run = registry.get_run(run_id)
        if current_run is not None and current_run["status"] in {"REGISTERED", "FAILED"}:
            registry.finish_run(run_id, "RUNNING")
    stage = registry.get_stage_run_by_id(stage_run_id)
    if stage is None:
        stage = registry.ensure_stage_run(
            run_id=run_id,
            stage_name=STAGE_NAME,
            stage_version=STAGE_VERSION,
            partition={
                "instruments": ",".join(config["scope"]["instruments"]),
                "start": config["scope"]["start"],
                "end": config["scope"]["end"],
            },
            stage_run_id=stage_run_id,
            cache_key=identity_hash,
            config_hash=config_hash,
            code_revision=code_revision,
        )
    if stage["status"] in {StageStatus.SUCCEEDED.value, StageStatus.CACHED.value}:
        recovered = _existing_complete_run(
            registry, store, run_id, config_hash, code_revision=code_revision,
        )
        if recovered is not None:
            return recovered
    if stage["status"] == StageStatus.RUNNING.value:
        registry.set_research_work_pending(
            stage_run_id, reason="Previous event detector process stopped before publication"
        )
        stage = registry.get_stage_run_by_id(stage_run_id)
    if stage["status"] == StageStatus.PENDING.value:
        registry.set_stage_running(
            stage_run_id,
            cache_key=identity_hash,
            config_hash=config_hash,
            code_revision=code_revision,
            inputs={
                result.result["result_id"]: result.value_ref
                for result in inputs.results
            },
        )

    checkpoint_path = _checkpoint_path(store, run_id)
    if checkpoint_path.is_file():
        try:
            checkpoint = json.loads(checkpoint_path.read_text(encoding="utf-8"))
        except (OSError, json.JSONDecodeError) as exc:
            raise DetectorConfigError(f"cannot read event checkpoint: {exc}") from exc
        _validate_checkpoint(
            checkpoint,
            run_id=run_id,
            identity_hash=identity_hash,
            execution_identity_hash=execution_identity_hash,
            code_revision=code_revision,
            config_hash=config_hash,
            input_hashes=input_hashes,
        )
    else:
        checkpoint = _new_checkpoint(
            run_id=run_id,
            identity_hash=identity_hash,
            execution_identity_hash=execution_identity_hash,
            code_revision=code_revision,
            config_hash=config_hash,
            input_hashes=input_hashes,
            total_groups=len(groups),
        )
        durable_write_json(checkpoint_path, checkpoint)

    checkpoint_root = checkpoint_path.parent / f"{run_id}.shards"
    checkpoint_root.mkdir(parents=True, exist_ok=True)
    for group_index in range(int(checkpoint["next_group_index"]), len(groups)):
        group = groups[group_index]
        selected = group["results"][0]
        direction = next(
            item["direction"] for item in config["items"]
            if item["item_id"] == selected.item_id
        )
        enabled = next(
            item["detectors"] for item in config["items"]
            if item["item_id"] == selected.item_id
        )
        context = EventRunContext(
            instrument_id=group["instrument_id"],
            trade_date=group["trade_date"],
            session_id=group["session_id"],
            session_start=group["session_start"],
            authorized_start=group["authorized_start"],
            scope_start=group["start"],
            scope_end=group["end"],
            unknown_availability=not inputs.audit_availability_known,
            base_quality_flags=inputs.quality_flags,
        )
        processor = EventSeriesProcessor(
            config=config,
            selection=selected,
            direction=direction,
            enabled_detectors=enabled,
            context=context,
            run_identity_hash=identity_hash,
        )
        current = checkpoint.get("current_group_state")
        fragments: list[dict[str, Any]] = []
        start_grid_time = None
        if current is not None:
            if (
                int(current.get("group_index", -1)) != group_index
                or current.get("item_id") != selected.item_id
            ):
                raise DetectorConfigError("checkpoint current group does not match frozen work")
            processor.restore_state(current["processor_state"])
            fragments = list(current.get("fragments", []))
            if processor.last_grid_time is not None:
                start_grid_time = processor.last_grid_time + normalize_duration(
                    config["sampling"]["interval"], "sampling.interval"
                )

        score_iter = processor.process(
            _iter_value_rows(selected.value_ref),
            iter_audit_quality_events(selected.audit_ref),
            start_grid_time=start_grid_time,
        )
        pending_rows: list[dict[str, Any]] = []
        fragment_index = len(fragments)
        for score in score_iter:
            pending_rows.append(score)
            if len(pending_rows) < score_batch_rows:
                continue
            fragment_path = checkpoint_root / (
                f"group-{group_index:05d}-fragment-{fragment_index:05d}.parquet"
            )
            _write_score_fragment(fragment_path, pending_rows)
            fragments.append({
                "path": str(fragment_path),
                "row_count": len(pending_rows),
                "time_min": min(row["event_time"] for row in pending_rows),
                "time_max": max(row["event_time"] for row in pending_rows),
            })
            fragment_index += 1
            pending_rows.clear()
            checkpoint["current_group_state"] = {
                "group_index": group_index,
                "item_id": selected.item_id,
                "fragments": list(fragments),
                "processor_state": processor.snapshot_state(),
            }
            _update_checkpoint_progress(
                checkpoint,
                completed_groups=int(checkpoint["next_group_index"]),
            )
            checkpoint = _json_safe(checkpoint)
            durable_write_json(checkpoint_path, checkpoint)
            if fault_hook is not None:
                fault_hook(
                    "after_score_checkpoint",
                    {
                        "run_id": run_id,
                        "stage_run_id": stage_run_id,
                        "group_index": group_index,
                        "checkpoint_path": checkpoint_path,
                    },
                )
        if pending_rows:
            fragment_path = checkpoint_root / (
                f"group-{group_index:05d}-fragment-{fragment_index:05d}.parquet"
            )
            _write_score_fragment(fragment_path, pending_rows)
            fragments.append({
                "path": str(fragment_path),
                "row_count": len(pending_rows),
                "time_min": min(row["event_time"] for row in pending_rows),
                "time_max": max(row["event_time"] for row in pending_rows),
            })
            pending_rows.clear()
        triggers, episodes = processor.finalize()
        checkpoint["triggers"].extend(_json_safe(triggers))
        checkpoint["episodes"].extend(_json_safe(episodes))
        group_items = [{
            "item_id": selected.item_id,
            "feature_ref": selected.feature_ref,
            "score_rows": processor.score_count,
            "valid_rows": processor.valid_count,
            "detectable_rows": processor.detectable_count,
            "warmup_rows": processor.warmup_count,
            "invalid_reason_counts": dict(processor.invalid_counts),
            "trigger_count": processor.trigger_count,
            "episode_count": processor.episode_count,
            "left_truncated_count": processor.left_truncated_count,
            "new_start_count": processor.new_start_count,
            "right_censored_count": processor.right_censored_count,
            "completed_durations_ms": [
                int((closed.end - closed.episode.start).total_seconds() * 1000)
                for closed in processor.closed_episodes
                if closed.end is not None and not closed.left_truncated
            ],
        }]
        checkpoint["score_shards"].extend([
            {
                **fragment,
                "time_min": _json_safe(fragment["time_min"]),
                "time_max": _json_safe(fragment["time_max"]),
                "instrument_id": group["instrument_id"],
                "trade_date": group["trade_date"],
                "session_id": group["session_id"],
            }
            for fragment in fragments
        ])
        checkpoint["group_reports"].append({
            "instrument_id": group["instrument_id"],
            "trade_date": group["trade_date"],
            "session_id": group["session_id"],
            "items": group_items,
        })
        checkpoint["next_group_index"] = group_index + 1
        checkpoint["current_group_state"] = None
        _update_checkpoint_progress(
            checkpoint,
            completed_groups=int(checkpoint["next_group_index"]),
        )
        checkpoint = _json_safe(checkpoint)
        durable_write_json(checkpoint_path, checkpoint)
        if fault_hook is not None:
            fault_hook(
                "after_group_checkpoint",
                {
                    "run_id": run_id,
                    "stage_run_id": stage_run_id,
                    "group_index": group_index,
                    "checkpoint_path": checkpoint_path,
                },
            )

    score_rows = sum(int(item["row_count"]) for item in checkpoint["score_shards"])
    score_time_min = min(
        (item["time_min"] for item in checkpoint["score_shards"] if item["time_min"]),
        default=None,
    )
    score_time_max = max(
        (item["time_max"] for item in checkpoint["score_shards"] if item["time_max"]),
        default=None,
    )
    triggers = checkpoint["triggers"]
    episodes = checkpoint["episodes"]
    quality_scope_hours = (
        iso_time(config["scope"]["end"], "scope.end")
        - iso_time(config["scope"]["start"], "scope.start")
    ).total_seconds() / 3600
    quality = {
        "schema_version": EVENT_QUALITY_SCHEMA_VERSION,
        "scope": config["scope"],
        "scope_hours": quality_scope_hours,
        "items": _aggregate_item_reports(
            checkpoint["group_reports"], scope_hours=quality_scope_hours
        ),
        "definitions": {
            "valid_rows": "finite input that could be scored after warm-up",
            "detectable_rows": "rows with a non-null joint detector decision",
            "invalid_rows": "warm-up, invalid, stale, no-input and known-gap exclusions",
            "event_rate_denominator": "scope wall-clock hours in the frozen scope",
            "episode_count": "new episodes started inside scope; left-truncated carried episodes excluded",
            "duration_denominator": "naturally completed, non-left-truncated episodes",
        },
    }
    checkpoint["complete"] = True
    _update_checkpoint_progress(
        checkpoint,
        completed_groups=int(checkpoint["next_group_index"]),
        status="COMPLETE",
    )
    checkpoint = _json_safe(checkpoint)
    durable_write_json(checkpoint_path, checkpoint)

    context = RunContext(
        run_id=run_id,
        config_hash=config_hash,
        split_id=config["split_ref"]["split_id"],
        data_snapshot_id=canonical_hash(input_hashes),
        as_of_cutoff=config["scope"]["end"],
        artifact_store=store,
        artifact_transaction=None,
        rng_seed=0,
        logger=SimpleNamespace(emit=lambda *args, **kwargs: None),
        resource_budget=ResourceBudget(),
        config=config,
        stage_config=config,
        stage_run_id=stage_run_id,
        stage_name=STAGE_NAME,
        partition_keys={
            "instruments": ",".join(config["scope"]["instruments"]),
            "start": config["scope"]["start"],
            "end": config["scope"]["end"],
        },
        code_revision=code_revision,
    )
    transaction = store.begin(
        context, STAGE_NAME, STAGE_VERSION, identity_hash,
        inputs={
            result.result["result_id"]: result.value_ref
            for result in inputs.results
        },
        publication_id=stage_run_id,
    )
    try:
        score_path = transaction.reserve_output(
            "scores",
            artifact_type="detector_score_table",
            schema_version=DETECTOR_SCORE_SCHEMA_VERSION,
            partition_keys=context.partition_keys,
            row_count=score_rows,
            time_min=score_time_min,
            time_max=score_time_max,
            quality_flags=inputs.quality_flags,
        )
        writer = pq.ParquetWriter(
            score_path, DETECTOR_SCORE_SCHEMA, compression="zstd"
        )
        try:
            for shard in checkpoint["score_shards"]:
                table = pq.read_table(shard["path"], schema=DETECTOR_SCORE_SCHEMA)
                writer.write_table(table)
        finally:
            writer.close()
        trigger_path = transaction.reserve_output(
            "triggers",
            artifact_type="event_trigger_table",
            schema_version=EVENT_TRIGGER_SCHEMA_VERSION,
            partition_keys=context.partition_keys,
            row_count=len(triggers),
            time_min=(
                min(row["trigger_time"] for row in triggers) if triggers else None
            ),
            time_max=(
                max(row["trigger_time"] for row in triggers) if triggers else None
            ),
            quality_flags=inputs.quality_flags,
        )
        _write_rows_table(trigger_path, triggers, EVENT_TRIGGER_SCHEMA)
        episode_path = transaction.reserve_output(
            "episodes",
            artifact_type="event_episode_table",
            schema_version=EVENT_EPISODE_SCHEMA_VERSION,
            partition_keys=context.partition_keys,
            row_count=len(episodes),
            time_min=(
                min(row["start_time"] for row in episodes) if episodes else None
            ),
            time_max=(
                max(
                    row["end_time"] or row["censor_time"] or row["start_time"]
                    for row in episodes
                )
                if episodes
                else None
            ),
            quality_flags=inputs.quality_flags,
        )
        _write_rows_table(episode_path, episodes, EVENT_EPISODE_SCHEMA)
        quality_ref = transaction.write_json(
            "quality",
            quality,
            artifact_type="event_quality_report",
            schema_version=EVENT_QUALITY_SCHEMA_VERSION,
            partition_keys=context.partition_keys,
            row_count=len(quality["items"]),
            quality_flags=inputs.quality_flags,
        )
        checkpoint_ref = transaction.write_json(
            "checkpoint",
            checkpoint,
            artifact_type="event_checkpoint",
            schema_version=EVENT_CHECKPOINT_SCHEMA_VERSION,
            partition_keys=context.partition_keys,
            row_count=1,
            quality_flags=inputs.quality_flags,
        )
        score_ref = transaction.register_output("scores")
        trigger_ref = transaction.register_output("triggers")
        episode_ref = transaction.register_output("episodes")
        manifest_path = transaction.reserve_output(
            "manifest",
            artifact_type="detector_manifest",
            schema_version=DETECTOR_MANIFEST_SCHEMA_VERSION,
            relative_path="payload.json",
            partition_keys=context.partition_keys,
            row_count=1,
            quality_flags=inputs.quality_flags,
        )
        final_refs = {
            "scores": transaction.final_ref(score_ref),
            "triggers": transaction.final_ref(trigger_ref),
            "episodes": transaction.final_ref(episode_ref),
            "quality": transaction.final_ref(quality_ref),
            "checkpoint": transaction.final_ref(checkpoint_ref),
        }
        manifest = {
            "schema_version": DETECTOR_MANIFEST_SCHEMA_VERSION,
            "engine": STAGE_NAME,
            "engine_version": STAGE_VERSION,
            "run_id": run_id,
            "stage_run_id": stage_run_id,
            "config": config,
            "config_hash": config_hash,
            "identity": identity,
            "identity_hash": identity_hash,
            "execution_identity": execution_identity,
            "execution_identity_hash": execution_identity_hash,
            "code_revision": code_revision,
            "feature_set_ref": inputs.feature_set_ref,
            "feature_set_hash": inputs.feature_set_hash,
            "split_ref": config["split_ref"],
            "scope": config["scope"],
            "selected_items": list(inputs.selected_items),
            "unselected_items": list(inputs.unselected_items),
            "input_results": [
                {
                    "result_id": result.result["result_id"],
                    "feature_ref": result.feature_ref,
                    "definition_hash": result.definition_hash,
                    "value_hash": result.value_hash,
                    "audit_hash": result.audit_hash,
                    "audit_schema": result.audit_schema,
                    "n_total": result.n_total,
                    "n_valid": result.n_valid,
                }
                for result in inputs.results
            ],
            "audit_availability_known": inputs.audit_availability_known,
            "quality_flags": list(inputs.quality_flags),
            "artifacts": {
                alias: ref.to_dict() for alias, ref in final_refs.items()
            },
            "counts": {
                "scores": score_rows,
                "triggers": len(triggers),
                "episodes": len(episodes),
                "new_episodes": sum(
                    bool(row["new_start_in_scope"]) for row in episodes
                ),
                "left_truncated_episodes": sum(
                    bool(row["left_truncated"]) for row in episodes
                ),
                "right_censored_episodes": sum(
                    bool(row["right_censored"]) for row in episodes
                ),
            },
            "resource": {
                "score_batch_rows": score_batch_rows,
                "parquet_compression": "zstd",
                "checkpoint_group_count": len(groups),
            },
            "numerical_tolerance": {
                "policy": "exact_comparison",
                "value": 0.0,
                "reason": "stdlib binary64 deterministic single-process arithmetic",
            },
        }
        manifest_path.write_text(canonical_json(manifest) + "\n", encoding="utf-8")
        manifest_ref = transaction.register_output("manifest")
        transaction.prepare(
            StageResult(
                artifacts={
                    "scores": score_ref,
                    "triggers": trigger_ref,
                    "episodes": episode_ref,
                    "quality": quality_ref,
                    "manifest": manifest_ref,
                    "checkpoint": checkpoint_ref,
                },
                metrics={
                    "scores": score_rows,
                    "triggers": len(triggers),
                    "episodes": len(episodes),
                    "groups": len(groups),
                },
            ),
            code_revision,
        )
        published = transaction.publish(preserve_invalid=True)
        registry.set_stage_complete(
            stage_run_id,
            StageStatus.SUCCEEDED,
            artifacts=published,
            metrics={
                "scores": score_rows,
                "triggers": len(triggers),
                "episodes": len(episodes),
                "groups": len(groups),
                "elapsed_ms": round((time.perf_counter() - started) * 1000, 3),
            },
            warnings=inputs.quality_flags,
            duration_ms=round((time.perf_counter() - started) * 1000, 3),
        )
        registry.finish_run(run_id, "COMPLETE")
        return {
            "schema_version": "detector_run_result_v1",
            "status": "COMPLETE",
            "run_id": run_id,
            "stage_run_id": stage_run_id,
            "artifacts": {
                alias: ref.to_dict() for alias, ref in published.items()
            },
            "manifest": manifest,
            "elapsed_ms": round((time.perf_counter() - started) * 1000, 3),
        }
    except Exception as exc:
        transaction.abort()
        current = registry.get_stage_run_by_id(stage_run_id)
        if current is not None and current["status"] == StageStatus.RUNNING.value:
            registry.set_stage_failed(
                stage_run_id,
                error={
                    "code": getattr(exc, "code", "EVENT_DETECTOR_FAILED"),
                    "type": type(exc).__name__,
                    "message": str(exc),
                },
                duration_ms=round((time.perf_counter() - started) * 1000, 3),
            )
            registry.finish_run(run_id, "FAILED")
        raise


def _aggregate_item_reports(
    group_reports: Sequence[Mapping[str, Any]],
    *,
    scope_hours: float,
) -> list[dict[str, Any]]:
    by_item: dict[str, dict[str, Any]] = {}
    for group in group_reports:
        for report in group["items"]:
            item = by_item.setdefault(
                report["item_id"],
                {
                    "item_id": report["item_id"],
                    "feature_ref": report["feature_ref"],
                    "score_rows": 0,
                    "valid_rows": 0,
                    "detectable_rows": 0,
                    "warmup_rows": 0,
                    "invalid_rows": 0,
                    "invalid_reason_counts": defaultdict(int),
                    "trigger_count": 0,
                    "episode_count": 0,
                    "new_episode_count": 0,
                    "left_truncated_count": 0,
                    "right_censored_count": 0,
                    "completed_durations_ms": [],
                    "sessions": set(),
                },
            )
            item["score_rows"] += int(report["score_rows"])
            item["valid_rows"] += int(report["valid_rows"])
            item["detectable_rows"] += int(report["detectable_rows"])
            item["warmup_rows"] += int(report["warmup_rows"])
            item["invalid_rows"] += (
                sum(int(value) for value in report["invalid_reason_counts"].values())
                + int(report["warmup_rows"])
            )
            for key, value in report["invalid_reason_counts"].items():
                item["invalid_reason_counts"][key] += int(value)
            item["trigger_count"] += int(report["trigger_count"])
            item["episode_count"] += int(report["episode_count"])
            item["new_episode_count"] += int(report["new_start_count"])
            item["left_truncated_count"] += int(report["left_truncated_count"])
            item["right_censored_count"] += int(report["right_censored_count"])
            item["completed_durations_ms"].extend(
                int(value) for value in report["completed_durations_ms"]
            )
            item["sessions"].add(group["session_id"])
    # Each group carries identical scope duration in practice; derive from unique session spans
    # outside this helper if a future multi-session Run needs a different denominator.
    output = []
    for item in by_item.values():
        durations = sorted(item.pop("completed_durations_ms"))
        sessions = sorted(item.pop("sessions"))
        item["invalid_reason_counts"] = dict(sorted(item["invalid_reason_counts"].items()))
        item["sessions"] = sessions
        item["events_per_hour"] = (
            item["new_episode_count"] / scope_hours if scope_hours > 0 else None
        )
        item["events_per_session"] = (
            item["new_episode_count"] / len(sessions) if sessions else None
        )
        item["completed_duration_ms"] = {
            "n": len(durations),
            "median": median(durations) if durations else None,
            "p90": (
                durations[min(len(durations) - 1, int(0.9 * (len(durations) - 1)))]
                if durations
                else None
            ),
        }
        item["false_alarm_rate"] = {
            "available": False,
            "reason": "NO_CONFIRMED_NORMAL_PERIOD_LABELS",
        }
        item["detection_delay"] = {
            "available": False,
            "reason": "NO_CONFIRMED_CHANGE_LABELS",
        }
        output.append(item)
    return output
