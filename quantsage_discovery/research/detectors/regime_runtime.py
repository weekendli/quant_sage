"""Persistent Step 07 regime execution on the existing research Registry."""

from __future__ import annotations

import json
import time
from collections import Counter, defaultdict
from collections.abc import Callable, Mapping, Sequence
from datetime import UTC, date, datetime, timedelta
from pathlib import Path
from statistics import median
from types import SimpleNamespace
from typing import Any

import pyarrow as pa
import pyarrow.parquet as pq

from quantsage_discovery.core.artifacts import ArtifactStore, artifact_path, durable_write_json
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
from quantsage_discovery.research.repository import ResearchRepository

from .common import (
    DetectorConfigError,
    DetectorInput,
    canonical_hash,
    empty_table,
    iso_time,
    load_registry_inputs,
    time_text,
)
from .regimes import (
    HMM_BACKEND_VERSION,
    PCA_BACKEND_VERSION,
    REGIME_CHECKPOINT_SCHEMA_VERSION,
    REGIME_EPISODE_SCHEMA,
    REGIME_EPISODE_SCHEMA_VERSION,
    REGIME_MANIFEST_SCHEMA_VERSION,
    REGIME_QUALITY_SCHEMA_VERSION,
    REGIME_STATE_SCHEMA,
    REGIME_STATE_SCHEMA_VERSION,
    REGIME_TRANSITION_SCHEMA,
    REGIME_TRANSITION_SCHEMA_VERSION,
    HMMModel,
    RegimePoint,
    RegimeProcessor,
    SessionVectorSet,
    TradingDay,
    fit_model_record,
    model_schedule_targets,
    regime_config_hash,
    regime_identity,
    resolve_regime_config,
    sample_session_vectors,
    select_day_model,
)
from .runtime import _verify_split_ref

STAGE_NAME = "research_step_7"
STAGE_VERSION = "regime_engine_v1"
CODE_REVISION = "regime_engine_v1"


def _json_validator(expected: str):
    def validate(path: Path) -> None:
        try:
            value = json.loads(path.read_text(encoding="utf-8"))
        except (OSError, json.JSONDecodeError) as exc:
            raise ArtifactValidationError(f"invalid regime JSON artifact: {exc}") from exc
        if not isinstance(value, dict) or value.get("schema_version") != expected:
            raise ArtifactValidationError(f"regime JSON artifact must be {expected}")

    return validate


def _parquet_validator(schema: pa.Schema):
    def validate(path: Path) -> None:
        try:
            actual = pq.read_schema(path)
        except Exception as exc:
            raise ArtifactValidationError(f"cannot read regime Parquet: {exc}") from exc
        if not actual.equals(schema, check_metadata=False):
            raise ArtifactValidationError("regime Parquet schema does not match contract")

    return validate


def _store(registry: Registry) -> ArtifactStore:
    store = ArtifactStore(registry.path.parent / "artifacts")
    store.register_validator(
        "regime_state_table", REGIME_STATE_SCHEMA_VERSION,
        _parquet_validator(REGIME_STATE_SCHEMA),
    )
    store.register_validator(
        "regime_transition_table", REGIME_TRANSITION_SCHEMA_VERSION,
        _parquet_validator(REGIME_TRANSITION_SCHEMA),
    )
    store.register_validator(
        "regime_episode_table", REGIME_EPISODE_SCHEMA_VERSION,
        _parquet_validator(REGIME_EPISODE_SCHEMA),
    )
    store.register_validator(
        "regime_manifest", REGIME_MANIFEST_SCHEMA_VERSION,
        _json_validator(REGIME_MANIFEST_SCHEMA_VERSION),
    )
    store.register_validator(
        "regime_quality_report", REGIME_QUALITY_SCHEMA_VERSION,
        _json_validator(REGIME_QUALITY_SCHEMA_VERSION),
    )
    store.register_validator(
        "regime_checkpoint", REGIME_CHECKPOINT_SCHEMA_VERSION,
        _json_validator(REGIME_CHECKPOINT_SCHEMA_VERSION),
    )
    return store


def _read_split(config: Mapping[str, Any]) -> dict[str, Any]:
    _verify_split_ref(config["split_ref"])
    path = artifact_path(config["split_ref"]["uri"])
    try:
        document = json.loads(path.read_text(encoding="utf-8"))
    except (OSError, json.JSONDecodeError) as exc:
        raise DetectorConfigError(f"cannot read frozen split: {exc}") from exc
    return document


def _calendar_dates(
    registry: Registry,
    inputs: DetectorInput,
    split_document: Mapping[str, Any],
    config: Mapping[str, Any],
) -> list[str]:
    dates: set[str] = set()
    trading_days = split_document.get("trading_days") or split_document.get("trading_dates")
    if isinstance(trading_days, list):
        for item in trading_days:
            if isinstance(item, str):
                dates.add(item)
            elif isinstance(item, Mapping) and isinstance(item.get("trade_date"), str):
                dates.add(item["trade_date"])
    if not dates:
        repository = ResearchRepository(registry)
        source_ref = inputs.results[0].result["source_ref"]
        source_id, version = source_ref.split("@", 1)
        source = repository.get_source(source_id, int(version))
        if source and source.get("calendar_ref"):
            calendar_path = artifact_path(source["calendar_ref"]["uri"])
            calendar = json.loads(calendar_path.read_text(encoding="utf-8"))
            dates.update(
                str(item) for item in calendar.get("trading_dates", [])
            )
    dates.update(str(result.result["scope"]["trade_date"]) for result in inputs.results)
    start = iso_time(config["scope"]["start"], "scope.start").date()
    end = iso_time(config["scope"]["end"], "scope.end").date()
    current = start
    while current <= end:
        dates.add(current.isoformat())
        current += timedelta(days=1)
    return sorted(dates)


def _session_groups(config: Mapping[str, Any], inputs: DetectorInput) -> list[dict[str, Any]]:
    grouped: dict[tuple[str, str, str], list[Any]] = defaultdict(list)
    for result in inputs.results:
        scope = result.result["scope"]
        if scope["instrument_id"] not in config["scope"]["instruments"]:
            continue
        session_filter = config["scope"].get("session_filter")
        if session_filter is not None and scope["session_id"] not in session_filter:
            continue
        grouped[(
            scope["instrument_id"], scope["trade_date"], scope["session_id"]
        )].append(result)
    expected = set(inputs.selected_items)
    output = []
    for key, results in sorted(grouped.items()):
        mapping = {result.item_id: result for result in results}
        missing = expected - mapping.keys()
        if missing:
            raise DetectorConfigError(
                f"regime session {key} is missing selected results: {sorted(missing)}"
            )
        ordered = [mapping[item] for item in inputs.selected_items]
        scope = ordered[0].result["scope"]
        session_start = iso_time(scope["start"], "result.scope.start")
        session_end = iso_time(scope["end"], "result.scope.end")
        output.append({
            "instrument_id": key[0],
            "trade_date": key[1],
            "session_id": key[2],
            "session_start": session_start,
            "session_end": session_end,
            "results": ordered,
        })
    if not output:
        raise DetectorConfigError("regime scope does not intersect selected persisted results")
    return output


def _session_vectors(
    group: Mapping[str, Any],
    config: Mapping[str, Any],
    inputs: DetectorInput,
) -> SessionVectorSet:
    return sample_session_vectors(
        group["results"],
        config,
        session_start=group["session_start"],
        session_end=group["session_end"],
        audit_availability_known=inputs.audit_availability_known,
    )


def _training_sets_for_target(
    *,
    target_index: int,
    calendar: Sequence[str],
    groups_by_date: Mapping[str, list[Mapping[str, Any]]],
    config: Mapping[str, Any],
    inputs: DetectorInput,
    cache: dict[tuple[str, str, str], SessionVectorSet],
) -> list[SessionVectorSet]:
    preferred = int(config["training"]["preferred_history_trading_days"])
    training_dates = list(calendar[max(0, target_index - preferred):target_index])
    output = []
    for trade_date in training_dates:
        for group in groups_by_date.get(trade_date, []):
            key = (group["instrument_id"], group["trade_date"], group["session_id"])
            vectors = cache.get(key)
            if vectors is None:
                vectors = _session_vectors(group, config, inputs)
                cache[key] = vectors
            output.append(vectors)
    return output


def _target_trade_date_for_index(
    index: int,
    *,
    anchor_index: int,
    refit_every: int,
    calendar: Sequence[str],
) -> str:
    target_index = anchor_index + ((index - anchor_index) // refit_every) * refit_every
    if target_index < 0 or target_index >= len(calendar):
        raise DetectorConfigError("regime schedule target falls outside frozen calendar")
    return calendar[target_index]


def _scope_groups(
    groups: Sequence[Mapping[str, Any]],
    config: Mapping[str, Any],
) -> list[dict[str, Any]]:
    scope_start = iso_time(config["scope"]["start"], "scope.start")
    scope_end = iso_time(config["scope"]["end"], "scope.end")
    output = []
    for group in groups:
        start = max(scope_start, group["session_start"])
        end = min(scope_end, group["session_end"])
        if start < end:
            output.append({**group, "scope_start": start, "scope_end": end})
    return output


def _state_row_unavailable(
    point: RegimePoint,
    *,
    group: Mapping[str, Any],
    reason: str,
    base_flags: Sequence[str],
) -> dict[str, Any]:
    return {
        "instrument_id": group["instrument_id"],
        "trade_date": group["trade_date"],
        "session_id": group["session_id"],
        "event_time": point.event_time,
        "available_time": point.available_time,
        "detected_time": point.detected_time,
        "model_ref": None,
        "model_selection": "unavailable",
        "model_scheduled_start": None,
        "model_age_trading_days": None,
        "model_overdue_trading_days": None,
        "degraded": True,
        "raw_state": None,
        "confirmed_state": None,
        "filtered_probabilities": [],
        "max_probability": None,
        "second_best_probability": None,
        "probability_margin": None,
        "confidence_band": None,
        "episode_id": None,
        "regime_start_time": None,
        "observed_duration_seconds": None,
        "status": "MODEL_UNAVAILABLE",
        "quality_flags": sorted(set(base_flags) | set(point.quality_flags) | {reason}),
        "input_result_ids": list(point.input_result_ids),
    }


def _write_rows(path: Path, rows: Sequence[Mapping[str, Any]], schema: pa.Schema) -> None:
    timestamp_fields = {
        field.name for field in schema if pa.types.is_timestamp(field.type)
    }
    normalized = []
    for row in rows:
        item = dict(row)
        for field_name in timestamp_fields:
            if isinstance(item.get(field_name), str):
                item[field_name] = iso_time(item[field_name], field_name)
        normalized.append(item)
    table = (
        pa.Table.from_pylist(normalized, schema=schema)
        if normalized
        else empty_table(schema)
    )
    pq.write_table(table, path, compression="zstd", version="2.6")


def _json_safe(value: Any) -> Any:
    if isinstance(value, datetime):
        return time_text(value)
    if isinstance(value, date):
        return value.isoformat()
    if isinstance(value, Mapping):
        return {str(key): _json_safe(item) for key, item in value.items()}
    if isinstance(value, (list, tuple, set)):
        return [_json_safe(item) for item in value]
    return value


def _checkpoint_path(store: ArtifactStore, run_id: str) -> Path:
    return store.root / ".checkpoints" / "regime_engine" / f"{run_id}.json"


def _new_checkpoint(
    *,
    run_id: str,
    identity_hash: str,
    config_hash: str,
    input_hashes: dict[str, str],
) -> dict[str, Any]:
    return {
        "schema_version": REGIME_CHECKPOINT_SCHEMA_VERSION,
        "run_id": run_id,
        "identity_hash": identity_hash,
        "config_hash": config_hash,
        "input_hashes": input_hashes,
        "next_group_index": 0,
        "state_fragments": [],
        "transitions": [],
        "episodes": [],
        "group_reports": [],
        "current_group_state": None,
        "models": {},
        "targets": [],
        "complete": False,
    }


def _validate_checkpoint(
    checkpoint: Mapping[str, Any],
    *,
    run_id: str,
    identity_hash: str,
    config_hash: str,
    input_hashes: dict[str, str],
) -> None:
    expected = {
        "schema_version": REGIME_CHECKPOINT_SCHEMA_VERSION,
        "run_id": run_id,
        "identity_hash": identity_hash,
        "config_hash": config_hash,
        "input_hashes": input_hashes,
    }
    for key, expected_value in expected.items():
        if checkpoint.get(key) != expected_value:
            raise DetectorConfigError(
                f"regime checkpoint {key} does not match frozen identity"
            )


def _input_hashes(inputs: DetectorInput) -> dict[str, str]:
    return {
        result.result["result_id"]: canonical_hash({
            "value": result.value_hash,
            "audit": result.audit_hash,
            "value_schema": result.value_ref.schema_version,
            "audit_schema": result.audit_schema,
        })
        for result in inputs.results
    }


def _quality_report(
    *,
    config: Mapping[str, Any],
    models: Mapping[str, Mapping[str, Any]],
    states: Sequence[Mapping[str, Any]],
    episodes: Sequence[Mapping[str, Any]],
    processors: Sequence[RegimeProcessor],
    inputs: DetectorInput,
) -> dict[str, Any]:
    raw = Counter(row["raw_state"] for row in states if row["raw_state"] is not None)
    confirmed = Counter(
        row["confirmed_state"] for row in states if row["confirmed_state"] is not None
    )
    raw_den = sum(raw.values())
    confirmed_den = sum(confirmed.values())
    durations = sorted(
        float(row["duration_seconds"])
        for row in episodes
        if row["duration_seconds"] is not None and not row["left_truncated"]
    )
    occupancy = {
        state: count / raw_den if raw_den else None
        for state, count in sorted(raw.items())
    }
    confirmed_occupancy = {
        state: count / confirmed_den if confirmed_den else None
        for state, count in sorted(confirmed.items())
    }
    minimum_occupancy = float(config["quality"]["minimum_occupancy"])
    duration_target = (
        iso_time(
            "1970-01-01T00:00:00+00:00", "epoch"
        ) + timedelta(0)
    )
    del duration_target
    from .common import normalize_duration

    target_seconds = normalize_duration(
        config["quality"]["median_duration_target"], "median_duration_target"
    ).total_seconds()
    median_duration = median(durations) if durations else None
    degraded_reasons = []
    if raw_den and any(
        value is None or value < minimum_occupancy
        for value in occupancy.values()
    ):
        degraded_reasons.append("MINIMUM_OCCUPANCY_NOT_MET")
    if median_duration is None:
        degraded_reasons.append("INSUFFICIENT_COMPLETED_EPISODES")
    elif median_duration <= target_seconds:
        degraded_reasons.append("MEDIAN_DURATION_TARGET_NOT_MET")
    expected = {}
    for target_date, model in models.items():
        if model.get("status") != "AVAILABLE":
            continue
        hmm = HMMModel.from_dict(model["hmm"])
        interval = float(
            normalize_duration(
                config["sampling"]["interval"], "sampling.interval"
            ).total_seconds()
        )
        values = {}
        for index, row in enumerate(hmm.transition_matrix):
            self_probability = float(row[index])
            values[model["label_map"][str(index)]] = (
                None
                if self_probability >= 1.0
                else {
                    "expected_steps": 1.0 / (1.0 - self_probability),
                    "expected_seconds": interval / (1.0 - self_probability),
                }
            )
        expected[target_date] = values
    ll_total = sum(processor.log_likelihood for processor in processors)
    ll_count = sum(processor.log_likelihood_count for processor in processors)
    return {
        "schema_version": REGIME_QUALITY_SCHEMA_VERSION,
        "scope": config["scope"],
        "selected_items": list(inputs.selected_items),
        "unselected_items": list(inputs.unselected_items),
        "training": {
            target: {
                "status": model.get("status"),
                "reason": model.get("reason"),
                "valid_training_trading_days": model.get("valid_training_trading_days"),
                "minimum_history_trading_days": model.get("minimum_history_trading_days"),
                "training_dates": model.get("training_dates", []),
                "attempts": model.get("attempts", []),
                "label_mapping": model.get("mapping"),
            }
            for target, model in sorted(models.items())
        },
        "raw_occupancy": occupancy,
        "confirmed_occupancy": confirmed_occupancy,
        "raw_denominator": raw_den,
        "confirmed_denominator": confirmed_den,
        "unknown_count": sum(1 for row in states if row["confirmed_state"] is None),
        "model_unavailable_count": sum(
            1 for row in states if row["status"] == "MODEL_UNAVAILABLE"
        ),
        "oos_log_likelihood": {
            "total": ll_total if ll_count else None,
            "n_observations": ll_count,
            "per_observation": ll_total / ll_count if ll_count else None,
        },
        "duration_seconds": {
            "n_completed_non_left_truncated": len(durations),
            "median": median_duration,
            "p90": (
                durations[min(len(durations) - 1, int(0.9 * (len(durations) - 1)))]
                if durations
                else None
            ),
        },
        "expected_duration": expected,
        "health_target": {
            "minimum_occupancy": minimum_occupancy,
            "median_duration_target_seconds": target_seconds,
            "degraded": bool(degraded_reasons),
            "reasons": degraded_reasons,
        },
        "transition_probability_above_0_70_non_transition": (
            sum(
                1 for row in states
                if row["max_probability"] is not None
                and row["max_probability"] > 0.70
                and row["confirmed_state"] == row["raw_state"]
            ) / raw_den
            if raw_den
            else None
        ),
        "future_response": {
            "available": False,
            "reason": "OUT_OF_SCOPE_FUTURE_RESPONSE_VALIDATION",
        },
        "quality_flags": list(inputs.quality_flags),
    }


def _final_refs(
    store: ArtifactStore,
    *,
    run_id: str,
    stage_run_id: str,
) -> dict[str, ArtifactRef]:
    final_root = store.root / "runs" / run_id / "stages" / stage_run_id
    aliases = ("states", "transitions", "episodes", "quality", "manifest", "checkpoint")
    refs = {}
    for alias in aliases:
        manifest_path = final_root / "artifacts" / alias / "manifest.json"
        if not manifest_path.is_file():
            raise DetectorConfigError(f"published regime manifest is missing: {alias}")
        manifest = ArtifactManifest.from_dict(
            json.loads(manifest_path.read_text(encoding="utf-8"))
        )
        ref = manifest.to_ref()
        store.verify(ref)
        refs[alias] = ref
    return refs


def _existing_complete(
    registry: Registry,
    store: ArtifactStore,
    run_id: str,
    config_hash: str,
) -> dict[str, Any] | None:
    run = registry.get_run(run_id)
    if run is None:
        return None
    if run["config_hash"] != config_hash:
        raise DetectorConfigError("derived regime run_id conflicts with a different config")
    stages = [
        stage for stage in registry.get_run_stages(run_id)
        if stage["stage_name"] == STAGE_NAME
    ]
    if len(stages) != 1 or stages[0]["status"] not in {
        StageStatus.SUCCEEDED.value, StageStatus.CACHED.value,
    }:
        return None
    stage = stages[0]
    for ref in stage["artifacts"].values():
        store.verify(ArtifactRef.from_dict(ref))
    manifest = json.loads(
        artifact_path(stage["artifacts"]["manifest"]["uri"]).read_text(encoding="utf-8")
    )
    return {
        "schema_version": "regime_run_result_v1",
        "status": "COMPLETE",
        "cached": True,
        "run_id": run_id,
        "stage_run_id": stage["stage_run_id"],
        "artifacts": dict(stage["artifacts"]),
        "manifest": manifest,
    }


def _recover_published(
    registry: Registry,
    store: ArtifactStore,
    *,
    run_id: str,
    stage_run_id: str,
) -> dict[str, Any] | None:
    final_root = store.root / "runs" / run_id / "stages" / stage_run_id
    if not final_root.is_dir():
        return None
    refs = _final_refs(store, run_id=run_id, stage_run_id=stage_run_id)
    stage = registry.get_stage_run_by_id(stage_run_id)
    if stage is None:
        raise DetectorConfigError("published regime bundle has no registered stage")
    if stage["status"] == StageStatus.PENDING.value:
        registry.set_stage_running(
            stage_run_id,
            cache_key=refs["manifest"].content_hash,
            config_hash=refs["manifest"].cache_key or refs["manifest"].content_hash,
            code_revision=CODE_REVISION,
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
        "schema_version": "regime_run_result_v1",
        "status": "COMPLETE",
        "recovered": True,
        "run_id": run_id,
        "stage_run_id": stage_run_id,
        "artifacts": {alias: ref.to_dict() for alias, ref in refs.items()},
        "manifest": manifest,
    }


def _write_state_fragment(
    path: Path,
    rows: Sequence[Mapping[str, Any]],
) -> None:
    if path.exists():
        path.unlink()
    _write_rows(path, rows, REGIME_STATE_SCHEMA)


def run_regime_detector(
    registry: Registry,
    raw_config: Mapping[str, Any],
    *,
    code_revision: str = CODE_REVISION,
    state_batch_rows: int = 2048,
    fault_hook: Callable[[str, Mapping[str, Any]], None] | None = None,
) -> dict[str, Any]:
    if type(state_batch_rows) is not int or state_batch_rows < 1:
        raise DetectorConfigError("state_batch_rows must be a positive integer")
    if fault_hook is not None and not callable(fault_hook):
        raise DetectorConfigError("fault_hook must be callable or None")
    started = time.perf_counter()
    config = resolve_regime_config(raw_config)
    split_document = _read_split(config)
    inputs = load_registry_inputs(
        registry,
        feature_set_ref=config["feature_set_ref"],
        input_run_refs=config["step05_run_refs"],
        items=config["features"],
        split_ref=config["split_ref"],
    )
    identity = regime_identity(config, inputs)
    identity_hash = canonical_hash(identity)
    config_hash = regime_config_hash(config)
    input_hashes = _input_hashes(inputs)
    run_seed = canonical_hash({
        "identity_hash": identity_hash,
        "input_hashes": input_hashes,
    }).removeprefix("sha256:")
    run_id = f"run_regime_{run_seed[:32]}"
    stage_run_id = f"stage_regime_{run_seed[:32]}"
    store = _store(registry)

    cached = _existing_complete(registry, store, run_id, config_hash)
    if cached is not None:
        return cached
    recovered = _recover_published(
        registry, store, run_id=run_id, stage_run_id=stage_run_id
    )
    if recovered is not None:
        return recovered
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
                "schema_version": "regime_engine_graph_v1",
                "stage": STAGE_NAME,
                "stage_version": STAGE_VERSION,
                "identity_hash": identity_hash,
            },
        )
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
    if stage["status"] == StageStatus.RUNNING.value:
        registry.set_research_work_pending(
            stage_run_id, reason="Previous regime process stopped before publication"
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

    groups = _session_groups(config, inputs)
    scope_groups = _scope_groups(groups, config)
    groups_by_date: dict[str, list[Mapping[str, Any]]] = defaultdict(list)
    for group in groups:
        groups_by_date[group["trade_date"]].append(group)
    calendar = _calendar_dates(registry, inputs, split_document, config)
    anchor = (
        split_document.get("schedule_anchor_trade_date")
        or split_document.get("inference_start")
        or (
            split_document.get("source_date_range", {}).get("start")
            if isinstance(split_document.get("source_date_range"), Mapping)
            else None
        )
        or config["scope"]["start"][:10]
    )
    if anchor not in calendar:
        calendar.append(anchor)
        calendar.sort()
    trading_days = [TradingDay(item, ()) for item in calendar]
    targets = model_schedule_targets(
        trading_days,
        anchor_trade_date=anchor,
        refit_every=int(config["training"]["refit_every_trading_days"]),
        inference_days=int(config["training"]["inference_trading_days"]),
    )
    index_by_date = {item: index for index, item in enumerate(calendar)}
    anchor_index = index_by_date[anchor]
    needed_targets: set[str] = set()
    for group in scope_groups:
        index = index_by_date[group["trade_date"]]
        target = _target_trade_date_for_index(
            index,
            anchor_index=anchor_index,
            refit_every=int(config["training"]["refit_every_trading_days"]),
            calendar=calendar,
        )
        needed_targets.add(target)
        target_index = index_by_date[target]
        previous_index = target_index - int(
            config["training"]["refit_every_trading_days"]
        )
        if previous_index >= anchor_index:
            needed_targets.add(calendar[previous_index])

    checkpoint_path = _checkpoint_path(store, run_id)
    if checkpoint_path.is_file():
        checkpoint = json.loads(checkpoint_path.read_text(encoding="utf-8"))
        _validate_checkpoint(
            checkpoint,
            run_id=run_id,
            identity_hash=identity_hash,
            config_hash=config_hash,
            input_hashes=input_hashes,
        )
    else:
        checkpoint = _new_checkpoint(
            run_id=run_id,
            identity_hash=identity_hash,
            config_hash=config_hash,
            input_hashes=input_hashes,
        )
    checkpoint["targets"] = _json_safe(targets)
    training_cache: dict[tuple[str, str, str], SessionVectorSet] = {}
    fitting_allowed = bool(
        split_document.get("fitting_allowed")
        or split_document.get("role") in {"train", "development"}
    )
    previous: dict[str, Any] | None = None
    for target in sorted(needed_targets, key=index_by_date.get):
        if target in checkpoint["models"]:
            model_record = checkpoint["models"][target]
            if model_record.get("status") == "AVAILABLE":
                previous = model_record
            continue
        target_index = index_by_date[target]
        training_sets = _training_sets_for_target(
            target_index=target_index,
            calendar=calendar,
            groups_by_date=groups_by_date,
            config=config,
            inputs=inputs,
            cache=training_cache,
        )
        target_group = next(
            (group for group in groups_by_date.get(target, [])),
            None,
        )
        target_session_start = (
            target_group["session_start"]
            if target_group is not None
            else datetime.combine(
                date.fromisoformat(target), datetime.min.time(), tzinfo=UTC
            )
        )
        model_record = fit_model_record(
            target_trade_date=target,
            target_session_start=target_session_start,
            training_sets=training_sets,
            selected_results=groups[0]["results"],
            config=config,
            previous_model=previous,
            fitting_allowed=fitting_allowed,
        )
        checkpoint["models"][target] = _json_safe(model_record)
        checkpoint = _json_safe(checkpoint)
        durable_write_json(checkpoint_path, checkpoint)
        if model_record.get("status") == "AVAILABLE":
            previous = model_record
    if fault_hook is not None:
        fault_hook(
            "after_models",
            {
                "run_id": run_id,
                "stage_run_id": stage_run_id,
                "checkpoint_path": checkpoint_path,
            },
        )

    checkpoint_root = checkpoint_path.parent / f"{run_id}.fragments"
    checkpoint_root.mkdir(parents=True, exist_ok=True)
    processors: list[RegimeProcessor] = []
    for group_index in range(int(checkpoint["next_group_index"]), len(scope_groups)):
        group = scope_groups[group_index]
        vectors = training_cache.get(
            (group["instrument_id"], group["trade_date"], group["session_id"])
        )
        if vectors is None:
            vectors = _session_vectors(group, config, inputs)
            training_cache[(
                group["instrument_id"], group["trade_date"], group["session_id"]
            )] = vectors
        selection = select_day_model(
            trade_date=group["trade_date"],
            trading_days=trading_days,
            targets=targets,
            models=checkpoint["models"],
            on_model_unavailable=config["on_model_unavailable"],
        )
        current = checkpoint.get("current_group_state")
        fragments: list[dict[str, Any]] = []
        processor: RegimeProcessor | None = None
        start_time = None
        if current is not None:
            if int(current.get("group_index", -1)) != group_index:
                raise DetectorConfigError("regime checkpoint current group mismatch")
            fragments = list(current.get("state_fragments", []))
            selection = current["selection"]
            if current.get("processor_state") is not None:
                processor = RegimeProcessor(
                    config=config,
                    identity_hash=identity_hash,
                    instrument_id=group["instrument_id"],
                    trade_date=group["trade_date"],
                    session_id=group["session_id"],
                    session_start=vectors.session_start,
                    session_end=vectors.session_end,
                    scope_start=group["scope_start"],
                    scope_end=group["scope_end"],
                    model_selection=selection,
                    base_quality_flags=inputs.quality_flags,
                )
                processor.restore_state(current["processor_state"])
                if processor.last_grid_time is not None:
                    from .common import normalize_duration

                    start_time = processor.last_grid_time + normalize_duration(
                        config["sampling"]["interval"], "interval"
                    )
        elif selection["selection"] == "unavailable":
            rows = [
                _state_row_unavailable(
                    point,
                    group=group,
                    reason=selection["fallback_reason"],
                    base_flags=inputs.quality_flags,
                )
                for point in vectors.points
                if group["scope_start"] <= point.event_time < group["scope_end"]
            ]
            fragment_path = checkpoint_root / f"group-{group_index:05d}-fragment-00000.parquet"
            _write_state_fragment(fragment_path, rows)
            fragments = [{
                "path": str(fragment_path),
                "row_count": len(rows),
                "time_min": _json_safe(rows[0]["event_time"] if rows else None),
                "time_max": _json_safe(rows[-1]["event_time"] if rows else None),
            }]
        else:
            processor = RegimeProcessor(
                config=config,
                identity_hash=identity_hash,
                instrument_id=group["instrument_id"],
                trade_date=group["trade_date"],
                session_id=group["session_id"],
                session_start=vectors.session_start,
                session_end=vectors.session_end,
                scope_start=group["scope_start"],
                scope_end=group["scope_end"],
                model_selection=selection,
                base_quality_flags=inputs.quality_flags,
            )
        rows_batch: list[dict[str, Any]] = []
        if processor is not None:
            for row in processor.process(vectors.points, start_time=start_time):
                rows_batch.append(row)
                if len(rows_batch) < state_batch_rows:
                    continue
                fragment_path = checkpoint_root / (
                    f"group-{group_index:05d}-fragment-{len(fragments):05d}.parquet"
                )
                _write_state_fragment(fragment_path, rows_batch)
                fragments.append({
                    "path": str(fragment_path),
                    "row_count": len(rows_batch),
                    "time_min": _json_safe(rows_batch[0]["event_time"]),
                    "time_max": _json_safe(rows_batch[-1]["event_time"]),
                })
                rows_batch.clear()
                checkpoint["current_group_state"] = {
                    "group_index": group_index,
                    "selection": selection,
                    "state_fragments": list(fragments),
                    "processor_state": processor.snapshot_state(),
                }
                checkpoint = _json_safe(checkpoint)
                durable_write_json(checkpoint_path, checkpoint)
                if fault_hook is not None:
                    fault_hook(
                        "after_state_checkpoint",
                        {
                            "run_id": run_id,
                            "stage_run_id": stage_run_id,
                            "group_index": group_index,
                            "checkpoint_path": checkpoint_path,
                        },
                    )
            if rows_batch:
                fragment_path = checkpoint_root / (
                    f"group-{group_index:05d}-fragment-{len(fragments):05d}.parquet"
                )
                _write_state_fragment(fragment_path, rows_batch)
                fragments.append({
                    "path": str(fragment_path),
                    "row_count": len(rows_batch),
                    "time_min": _json_safe(rows_batch[0]["event_time"]),
                    "time_max": _json_safe(rows_batch[-1]["event_time"]),
                })
                rows_batch.clear()
            transitions, episodes = processor.finalize()
            checkpoint["transitions"].extend(_json_safe(transitions))
            checkpoint["episodes"].extend(_json_safe(episodes))
            processors.append(processor)
            group_report = {
                "instrument_id": group["instrument_id"],
                "trade_date": group["trade_date"],
                "session_id": group["session_id"],
                "selection": processor.model_selection["selection"],
                "degraded": bool(processor.model_selection["degraded"]),
                "state_counts": dict(processor.state_counts),
                "confirmed_counts": dict(processor.confirmed_counts),
                "transition_count": processor.transition_count,
                "log_likelihood": processor.log_likelihood,
                "log_likelihood_count": processor.log_likelihood_count,
            }
        else:
            group_report = {
                "instrument_id": group["instrument_id"],
                "trade_date": group["trade_date"],
                "session_id": group["session_id"],
                "selection": selection["selection"],
                "degraded": True,
                "state_counts": {
                    "MODEL_UNAVAILABLE": sum(item["row_count"] for item in fragments)
                },
                "confirmed_counts": {},
                "transition_count": 0,
                "log_likelihood": 0.0,
                "log_likelihood_count": 0,
            }
        checkpoint["state_fragments"].extend([
            {
                **fragment,
                "instrument_id": group["instrument_id"],
                "trade_date": group["trade_date"],
                "session_id": group["session_id"],
            }
            for fragment in fragments
        ])
        checkpoint["group_reports"].append(group_report)
        checkpoint["next_group_index"] = group_index + 1
        checkpoint["current_group_state"] = None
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

    state_rows = sum(int(item["row_count"]) for item in checkpoint["state_fragments"])
    state_time_min = min(
        (item["time_min"] for item in checkpoint["state_fragments"] if item["time_min"]),
        default=None,
    )
    state_time_max = max(
        (item["time_max"] for item in checkpoint["state_fragments"] if item["time_max"]),
        default=None,
    )
    # Re-read state rows only for quality aggregation.
    state_values = []
    for fragment in checkpoint["state_fragments"]:
        state_values.extend(
            pq.read_table(fragment["path"], schema=REGIME_STATE_SCHEMA).to_pylist()
        )
    quality = _quality_report(
        config=config,
        models=checkpoint["models"],
        states=state_values,
        episodes=checkpoint["episodes"],
        processors=processors,
        inputs=inputs,
    )
    checkpoint["complete"] = True
    checkpoint = _json_safe(checkpoint)
    durable_write_json(checkpoint_path, checkpoint)
    manifest_models = {
        target: model for target, model in sorted(checkpoint["models"].items())
    }
    primary_reason = None
    if state_values and all(row["status"] == "MODEL_UNAVAILABLE" for row in state_values):
        primary_reason = next(
            (
                model.get("reason") for model in manifest_models.values()
                if model.get("status") != "AVAILABLE"
            ),
            "NO_COMPLIANT_MODEL",
        )

    context = RunContext(
        run_id=run_id,
        config_hash=config_hash,
        split_id=config["split_ref"]["split_id"],
        data_snapshot_id=canonical_hash(input_hashes),
        as_of_cutoff=config["scope"]["end"],
        artifact_store=store,
        artifact_transaction=None,
        rng_seed=int(config["hmm"]["random_seed"]),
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
        states_path = transaction.reserve_output(
            "states",
            artifact_type="regime_state_table",
            schema_version=REGIME_STATE_SCHEMA_VERSION,
            partition_keys=context.partition_keys,
            row_count=state_rows,
            time_min=state_time_min,
            time_max=state_time_max,
            quality_flags=inputs.quality_flags,
        )
        writer = pq.ParquetWriter(states_path, REGIME_STATE_SCHEMA, compression="zstd")
        try:
            for fragment in checkpoint["state_fragments"]:
                writer.write_table(
                    pq.read_table(fragment["path"], schema=REGIME_STATE_SCHEMA)
                )
        finally:
            writer.close()
        transitions_path = transaction.reserve_output(
            "transitions",
            artifact_type="regime_transition_table",
            schema_version=REGIME_TRANSITION_SCHEMA_VERSION,
            partition_keys=context.partition_keys,
            row_count=len(checkpoint["transitions"]),
            quality_flags=inputs.quality_flags,
        )
        _write_rows(
            transitions_path, checkpoint["transitions"], REGIME_TRANSITION_SCHEMA
        )
        episodes_path = transaction.reserve_output(
            "episodes",
            artifact_type="regime_episode_table",
            schema_version=REGIME_EPISODE_SCHEMA_VERSION,
            partition_keys=context.partition_keys,
            row_count=len(checkpoint["episodes"]),
            quality_flags=inputs.quality_flags,
        )
        _write_rows(episodes_path, checkpoint["episodes"], REGIME_EPISODE_SCHEMA)
        quality_ref = transaction.write_json(
            "quality",
            quality,
            artifact_type="regime_quality_report",
            schema_version=REGIME_QUALITY_SCHEMA_VERSION,
            partition_keys=context.partition_keys,
            row_count=1,
            quality_flags=inputs.quality_flags,
        )
        checkpoint_ref = transaction.write_json(
            "checkpoint",
            checkpoint,
            artifact_type="regime_checkpoint",
            schema_version=REGIME_CHECKPOINT_SCHEMA_VERSION,
            partition_keys=context.partition_keys,
            row_count=1,
            quality_flags=inputs.quality_flags,
        )
        states_ref = transaction.register_output("states")
        transitions_ref = transaction.register_output("transitions")
        episodes_ref = transaction.register_output("episodes")
        manifest_path = transaction.reserve_output(
            "manifest",
            artifact_type="regime_manifest",
            schema_version=REGIME_MANIFEST_SCHEMA_VERSION,
            relative_path="payload.json",
            partition_keys=context.partition_keys,
            row_count=1,
            quality_flags=inputs.quality_flags,
        )
        final_refs = {
            alias: transaction.final_ref(ref)
            for alias, ref in {
                "states": states_ref,
                "transitions": transitions_ref,
                "episodes": episodes_ref,
                "quality": quality_ref,
                "checkpoint": checkpoint_ref,
            }.items()
        }
        manifest = {
            "schema_version": REGIME_MANIFEST_SCHEMA_VERSION,
            "engine": STAGE_NAME,
            "engine_version": STAGE_VERSION,
            "algorithm": "gaussian_hmm",
            "hmm_backend": HMM_BACKEND_VERSION,
            "pca_backend": PCA_BACKEND_VERSION,
            "run_id": run_id,
            "stage_run_id": stage_run_id,
            "config": config,
            "config_hash": config_hash,
            "identity": identity,
            "identity_hash": identity_hash,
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
            "schedule_anchor_trade_date": anchor,
            "targets": targets,
            "models": manifest_models,
            "model_status": (
                "MODEL_UNAVAILABLE" if primary_reason else "AVAILABLE"
            ),
            "model_unavailable_reason": primary_reason,
            "quality_flags": list(inputs.quality_flags),
            "artifacts": {
                alias: ref.to_dict() for alias, ref in final_refs.items()
            },
            "counts": {
                "states": state_rows,
                "transitions": len(checkpoint["transitions"]),
                "episodes": len(checkpoint["episodes"]),
                "models_available": sum(
                    model.get("status") == "AVAILABLE"
                    for model in manifest_models.values()
                ),
                "models_unavailable": sum(
                    model.get("status") != "AVAILABLE"
                    for model in manifest_models.values()
                ),
            },
            "resource": {
                "state_batch_rows": state_batch_rows,
                "parquet_compression": "zstd",
            },
            "numerical_tolerance": {
                "hmm_likelihood": 1e-10,
                "posterior_probability": 1e-12,
                "pca_explained_variance": 1e-15,
            },
        }
        manifest_path.write_text(canonical_json(manifest) + "\n", encoding="utf-8")
        manifest_ref = transaction.register_output("manifest")
        transaction.prepare(
            StageResult(
                artifacts={
                    "states": states_ref,
                    "transitions": transitions_ref,
                    "episodes": episodes_ref,
                    "quality": quality_ref,
                    "manifest": manifest_ref,
                    "checkpoint": checkpoint_ref,
                },
                metrics={
                    "states": state_rows,
                    "transitions": len(checkpoint["transitions"]),
                    "episodes": len(checkpoint["episodes"]),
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
                "states": state_rows,
                "transitions": len(checkpoint["transitions"]),
                "episodes": len(checkpoint["episodes"]),
                "elapsed_ms": round((time.perf_counter() - started) * 1000, 3),
            },
            warnings=inputs.quality_flags,
            duration_ms=round((time.perf_counter() - started) * 1000, 3),
        )
        registry.finish_run(run_id, "COMPLETE")
        return {
            "schema_version": "regime_run_result_v1",
            "status": "COMPLETE",
            "run_id": run_id,
            "stage_run_id": stage_run_id,
            "artifacts": {alias: ref.to_dict() for alias, ref in published.items()},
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
                    "code": getattr(exc, "code", "REGIME_DETECTOR_FAILED"),
                    "type": type(exc).__name__,
                    "message": str(exc),
                },
                duration_ms=round((time.perf_counter() - started) * 1000, 3),
            )
            registry.finish_run(run_id, "FAILED")
        raise
