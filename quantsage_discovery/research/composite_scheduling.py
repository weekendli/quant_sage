"""Prepared and typed background execution for composite_engine_v1 Runs."""

from __future__ import annotations

import json
import re
from collections.abc import Mapping
from dataclasses import replace
from typing import Any

import yaml

from quantsage_discovery.core.artifacts import hash_path
from quantsage_discovery.core.registry import Registry
from quantsage_discovery.core.types import StageStatus

from .detectors.common import (
    canonical_hash,
    iso_time,
    local_file_path,
    normalize_scope,
    require_object,
    required_text,
)
from .detectors.composite_runtime import (
    CODE_REVISION,
    FrozenCompositeInputs,
    _checkpoint_path,
    _composite_store,
    _existing_complete,
    _groups,
    composite_run_identity,
    preflight_composite_inputs,
    run_composite_detector,
)
from .errors import (
    ArtifactInvalidError,
    DependencyNotReadyError,
    IdempotencyConflictError,
    ResearchValidationError,
    SourceScopeMissingError,
    UnknownReferenceError,
)
from .repository import ResearchRepository
from .schemas import parse_versioned_ref, source_access_policy

COMPOSITE_RUN_REQUEST_SCHEMA = "composite_run_request_v1"
COMPOSITE_EXECUTION_SCHEMA = "composite_execution_v1"
COMPOSITE_RUN_STATUS_SCHEMA = "composite_run_status_v1"
COMPOSITE_RUN_LIST_SCHEMA = "composite_run_list_v1"
COMPOSITE_STAGE_NAME = "research_step_6_composite"

_COMPOSITE_RUN_ID = re.compile(r"^run_composite_[0-9a-f]{32}$")
_REQUEST_KEY = re.compile(r"^[A-Za-z0-9][A-Za-z0-9_.:-]{0,127}$")
_ACTOR_KINDS = {"human", "agent"}


def _strict_request_key(value: Any) -> str:
    if not isinstance(value, str) or _REQUEST_KEY.fullmatch(value) is None:
        raise ResearchValidationError(
            "request_key must be 1-128 safe characters and start with an alphanumeric"
        )
    return value


def _actor(value: Any) -> dict[str, str]:
    actor = require_object(value, required={"kind", "id"}, path="created_by")
    kind = required_text(actor["kind"], "created_by.kind")
    if kind not in _ACTOR_KINDS:
        raise ResearchValidationError(
            "created_by.kind must be human or agent",
            details={"allowed": sorted(_ACTOR_KINDS)},
        )
    identifier = required_text(actor["id"], "created_by.id")
    if len(identifier) > 128:
        raise ResearchValidationError("created_by.id exceeds 128 characters")
    return {"kind": kind, "id": identifier}


def _read_config_ref(value: Any) -> dict[str, Any]:
    ref = require_object(value, required={"uri", "content_hash"}, path="config_ref")
    path = local_file_path(ref["uri"], "config_ref.uri")
    expected = required_text(ref["content_hash"], "config_ref.content_hash")
    if not path.is_file():
        raise ResearchValidationError(f"config_ref artifact is missing: {path}")
    actual = hash_path(path)
    if actual != expected:
        raise ResearchValidationError(
            f"config_ref hash changed: expected {expected}, found {actual}"
        )
    try:
        document = yaml.safe_load(path.read_text(encoding="utf-8"))
    except (OSError, yaml.YAMLError) as exc:
        raise ResearchValidationError(
            f"config_ref is not valid YAML/JSON: {exc}"
        ) from exc
    if not isinstance(document, Mapping):
        raise ResearchValidationError("config_ref must resolve to an object")
    return dict(document)


def _execution_context(
    value: Any,
    config: Mapping[str, Any],
) -> dict[str, Any]:
    context = require_object(
        value,
        required={"source_refs", "split_ref", "scope"},
        optional={"study_id", "study_revision", "authorization_note"},
        path="execution_context",
    )
    source_refs = context["source_refs"]
    if not isinstance(source_refs, list) or not source_refs:
        raise ResearchValidationError(
            "execution_context.source_refs must be a non-empty array"
        )
    source_refs = [
        required_text(ref, "execution_context.source_refs[]")
        for ref in source_refs
    ]
    if len(set(source_refs)) != len(source_refs):
        raise ResearchValidationError(
            "execution_context.source_refs must be unique"
        )
    split_ref = require_object(
        context["split_ref"],
        required={"uri", "content_hash", "split_id"},
        path="execution_context.split_ref",
    )
    if dict(split_ref) != dict(config["split_ref"]):
        raise ResearchValidationError(
            "execution_context.split_ref must exactly match "
            "composite_config.split_ref"
        )
    scope = normalize_scope(context["scope"], path="execution_context.scope")
    if scope != dict(config["scope"]):
        raise ResearchValidationError(
            "execution_context.scope must exactly match "
            "the normalized composite_config.scope"
        )
    normalized: dict[str, Any] = {
        "source_refs": sorted(source_refs),
        "split_ref": dict(split_ref),
        "scope": scope,
    }
    has_study = "study_id" in context
    has_revision = "study_revision" in context
    if has_study != has_revision:
        raise ResearchValidationError(
            "execution_context.study_id and study_revision must be provided together"
        )
    if has_study:
        normalized["study_id"] = required_text(
            context["study_id"], "execution_context.study_id"
        )
        revision = context["study_revision"]
        if type(revision) is not int or revision < 1:
            raise ResearchValidationError(
                "execution_context.study_revision must be an integer >= 1"
            )
        normalized["study_revision"] = revision
    if "authorization_note" in context:
        normalized["authorization_note"] = required_text(
            context["authorization_note"],
            "execution_context.authorization_note",
        )
    return normalized


def _latest_health(
    registry: Registry,
    result_ids: list[str],
) -> str | None:
    unverified = False
    for result_id in result_ids:
        result = registry.get_feature_result(result_id)
        if result is None:
            raise DependencyNotReadyError(
                "frozen FeatureResult no longer exists",
                details={"result_id": result_id},
            )
        checks = result.get("health_checks") or []
        latest = (
            checks[-1].get("status")
            if checks and isinstance(checks[-1], Mapping)
            else None
        )
        if latest in {"missing", "invalid"}:
            raise DependencyNotReadyError(
                "selected FeatureResult is not healthy",
                details={
                    "result_id": result_id,
                    "health_status": latest,
                },
            )
        if latest in {None, "unverified"}:
            unverified = True
    return "unverified" if unverified else None


def _apply_health_flags(
    registry: Registry,
    frozen: FrozenCompositeInputs,
) -> FrozenCompositeInputs:
    result_ids = [
        str(result.result["result_id"])
        for result in frozen.raw_inputs.results
    ]
    latest = _latest_health(registry, result_ids)
    if latest not in {None, "unverified"}:
        return frozen
    flags = set(frozen.raw_inputs.quality_flags)
    flags.add("input_health_unverified")
    return replace(
        frozen,
        raw_inputs=replace(
            frozen.raw_inputs,
            quality_flags=tuple(sorted(flags)),
        ),
    )


def _scope_is_authorized(
    ranges: Any,
    instrument: str,
    start: Any,
    end: Any,
    sessions: set[str] | None,
) -> bool:
    if not isinstance(ranges, list) or not ranges:
        return False
    for item in ranges:
        if not isinstance(item, Mapping):
            continue
        if instrument not in item.get("instruments", []):
            continue
        allowed_start = iso_time(item["start"], "allowed_scope.start")
        allowed_end = iso_time(item["end"], "allowed_scope.end")
        if start < allowed_start or end > allowed_end:
            continue
        allowed_sessions = item.get("session_filter")
        if sessions is not None and (
            allowed_sessions is None
            or not sessions.issubset(set(allowed_sessions))
        ):
            continue
        return True
    return False


def _verify_execution_binding(
    registry: Registry,
    context: Mapping[str, Any],
    frozen: FrozenCompositeInputs,
) -> None:
    selected_sources = {
        str(result.result.get("source_ref"))
        for result in frozen.raw_inputs.results
        if result.result.get("source_ref") is not None
    }
    declared_sources = set(context["source_refs"])
    missing_sources = selected_sources - declared_sources
    if missing_sources:
        raise SourceScopeMissingError(
            "execution_context.source_refs does not authorize all selected results",
            details={"missing_source_refs": sorted(missing_sources)},
        )
    repository = ResearchRepository(registry)
    split_identity = {
        "uri": context["split_ref"]["uri"],
        "content_hash": context["split_ref"]["content_hash"],
    }
    for source_ref in context["source_refs"]:
        source_id, version = parse_versioned_ref(
            source_ref,
            "execution_context.source_refs[]",
        )
        source = repository.get_source(source_id, version)
        if source is None:
            raise UnknownReferenceError(
                "execution_context.source_refs contains an unknown DataSource",
                details={"source_ref": source_ref},
            )
        access = source_access_policy(source)
        if "research" not in access.get("allowed_uses", []):
            raise SourceScopeMissingError(
                "DataSource does not permit research use",
                details={"source_ref": source_ref},
            )
        authorized_splits = access.get("split_refs", [])
        if not any(
            isinstance(item, Mapping)
            and item.get("uri") == split_identity["uri"]
            and item.get("content_hash") == split_identity["content_hash"]
            for item in authorized_splits
        ):
            raise SourceScopeMissingError(
                "split_ref is not authorized by every bound DataSource",
                details={"source_ref": source_ref},
            )
    if "study_id" not in context:
        return
    study = repository.get_study(
        context["study_id"],
        context["study_revision"],
    )
    if study is None:
        raise UnknownReferenceError(
            "execution_context Study revision does not exist",
            details={
                "study_id": context["study_id"],
                "study_revision": context["study_revision"],
            },
        )
    if study.get("status") != "active":
        raise ResearchValidationError(
            "execution_context Study revision is not active",
            details={"study_id": context["study_id"]},
        )
    feature_set_ref = frozen.config["feature_set_ref"]
    if feature_set_ref not in study.get("feature_set_refs", []):
        raise ResearchValidationError(
            "execution_context Study does not authorize the FeatureSet",
            details={"feature_set_ref": feature_set_ref},
        )
    authorized_sources = set(study.get("source_refs", []))
    unauthorized = declared_sources - authorized_sources
    if unauthorized:
        raise ResearchValidationError(
            "execution_context sources are outside the Study authorization",
            details={"source_refs": sorted(unauthorized)},
        )
    allowed_scope = study.get("limits", {}).get("allowed_scope", [])
    scope = context["scope"]
    start = iso_time(scope["start"], "execution_context.scope.start")
    end = iso_time(scope["end"], "execution_context.scope.end")
    sessions = set(scope.get("session_filter", [])) or None
    for instrument in scope["instruments"]:
        if not _scope_is_authorized(
            allowed_scope,
            instrument,
            start,
            end,
            sessions,
        ):
            raise SourceScopeMissingError(
                "requested composite scope exceeds Study allowed_scope",
                details={"instrument_id": instrument},
            )


def resolve_composite_run_request(
    document: Mapping[str, Any],
) -> dict[str, Any]:
    request = require_object(
        document,
        required={
            "schema_version",
            "request_key",
            "created_by",
            "execution_context",
        },
        optional={"composite_config", "config_ref", "runtime_options"},
        path="composite_run_request",
    )
    if request["schema_version"] != COMPOSITE_RUN_REQUEST_SCHEMA:
        raise ResearchValidationError(
            "composite_run_request.schema_version must be "
            f"{COMPOSITE_RUN_REQUEST_SCHEMA}"
        )
    has_inline = "composite_config" in request
    has_ref = "config_ref" in request
    if has_inline == has_ref:
        raise ResearchValidationError(
            "composite_run_request must contain exactly one of "
            "composite_config or config_ref"
        )
    raw_config = (
        request["composite_config"]
        if has_inline
        else _read_config_ref(request["config_ref"])
    )
    if not isinstance(raw_config, Mapping):
        raise ResearchValidationError("composite_config must be an object")
    runtime = require_object(
        request.get("runtime_options", {}),
        required=set(),
        path="runtime_options",
    )
    normalized: dict[str, Any] = {
        "schema_version": COMPOSITE_RUN_REQUEST_SCHEMA,
        "composite_config": dict(raw_config),
        "request_key": _strict_request_key(request["request_key"]),
        "created_by": _actor(request["created_by"]),
        "runtime_options": dict(runtime),
    }
    if "config_ref" in request:
        normalized["config_ref"] = dict(request["config_ref"])
    return normalized


def prepare_composite_run(
    registry: Registry,
    document: Mapping[str, Any],
) -> dict[str, Any]:
    """Resolve and freeze all inputs without registering or executing."""
    normalized = resolve_composite_run_request(document)
    frozen = preflight_composite_inputs(
        registry,
        normalized["composite_config"],
        code_revision=CODE_REVISION,
    )
    frozen = _apply_health_flags(registry, frozen)
    config = frozen.config
    execution_context = _execution_context(
        document["execution_context"],
        config,
    )
    _verify_execution_binding(registry, execution_context, frozen)
    groups = _groups(frozen)
    coverage = [
        {
            "instrument_id": group.instrument_id,
            "trade_date": group.trade_date,
            "session_id": group.session_id,
            "start": group.scope_start.isoformat(),
            "end": group.scope_end.isoformat(),
            "replay_start": group.replay_start.isoformat(),
            "items": sorted(group.results),
        }
        for group in groups
    ]
    identity = composite_run_identity(frozen)
    request_hash = canonical_hash({
        "request": normalized,
        "code_revision": CODE_REVISION,
        "base_identity_hash": frozen.base_identity_hash,
        "artifact_identity_hash": frozen.artifact_identity_hash,
        "input_hashes": frozen.input_hashes,
    })
    source_refs = sorted({
        str(result.result.get("source_ref"))
        for result in frozen.raw_inputs.results
        if result.result.get("source_ref") is not None
    })
    return {
        "schema_version": "prepared_composite_run_v1",
        "request": {
            **normalized,
            "composite_config": config,
            "execution_context": execution_context,
        },
        "config": config,
        "frozen": frozen,
        "frozen_inputs": frozen.to_dict(),
        "identity": identity,
        "base_identity_hash": frozen.base_identity_hash,
        "artifact_identity_hash": frozen.artifact_identity_hash,
        "input_hashes": frozen.input_hashes,
        "code_revision": CODE_REVISION,
        "request_hash": request_hash,
        "run_id": identity["run_id"],
        "stage_run_id": identity["stage_run_id"],
        "coverage": coverage,
        "partition_count": len(coverage),
        "source_refs": source_refs,
        "selected_items": list(frozen.raw_inputs.selected_items),
        "base_detector_run_ids": [
            base.run_id for base in frozen.base_detectors
        ],
        "quality_flags": list(frozen.raw_inputs.quality_flags),
    }


def validate_composite_run(
    registry: Registry,
    document: Mapping[str, Any],
) -> dict[str, Any]:
    prepared = prepare_composite_run(registry, document)
    return {
        "schema_version": "composite_validation_v1",
        "valid": True,
        "task_kind": "composite",
        "run_id": prepared["run_id"],
        "stage_run_id": prepared["stage_run_id"],
        "request_hash": prepared["request_hash"],
        "config_hash": prepared["identity"]["config_hash"],
        "base_identity_hash": prepared["base_identity_hash"],
        "artifact_identity_hash": prepared["artifact_identity_hash"],
        "code_revision": prepared["code_revision"],
        "feature_set_ref": prepared["config"]["feature_set_ref"],
        "profile": prepared["config"]["profile"],
        "selected_items": prepared["selected_items"],
        "base_detector_run_ids": prepared["base_detector_run_ids"],
        "source_refs": prepared["source_refs"],
        "coverage": prepared["coverage"],
        "partition_count": prepared["partition_count"],
        "quality_flags": prepared["quality_flags"],
    }


def submit_composite_run(
    registry: Registry,
    document: Mapping[str, Any],
) -> dict[str, Any]:
    """Register one composite Run without executing or enqueueing it."""
    prepared = prepare_composite_run(registry, document)
    request = prepared["request"]
    namespace = (
        f"composite:{request['created_by']['kind']}:"
        f"{request['created_by']['id']}"
    )
    execution = {
        "schema_version": COMPOSITE_EXECUTION_SCHEMA,
        "task_kind": "composite",
        "request_namespace": namespace,
        "request_key": request["request_key"],
        "request_hash": prepared["request_hash"],
        "request": request,
        "runtime_options": request["runtime_options"],
        "config": prepared["config"],
        "frozen_inputs": prepared["frozen_inputs"],
        "identity": prepared["identity"],
        "base_identity_hash": prepared["base_identity_hash"],
        "artifact_identity_hash": prepared["artifact_identity_hash"],
        "input_hashes": prepared["input_hashes"],
        "code_revision": prepared["code_revision"],
        "coverage": prepared["coverage"],
        "partition_count": prepared["partition_count"],
        "source_refs": prepared["source_refs"],
        "selected_items": prepared["selected_items"],
        "base_detector_run_ids": prepared["base_detector_run_ids"],
        "quality_flags": prepared["quality_flags"],
    }
    registration = registry.register_detector_run(
        run_id=prepared["run_id"],
        task_kind="composite",
        request_namespace=namespace,
        request_key=request["request_key"],
        request_hash=prepared["request_hash"],
        config=prepared["config"],
        config_hash=prepared["identity"]["config_hash"],
        data_snapshot_id=canonical_hash(prepared["input_hashes"]),
        split_id=prepared["config"]["split_ref"]["split_id"],
        as_of_cutoff=prepared["config"]["scope"]["end"],
        code_revision=prepared["code_revision"],
        graph={
            "schema_version": "composite_engine_graph_v1",
            "task_kind": "composite",
            "stage": COMPOSITE_STAGE_NAME,
            "stage_version": "composite_engine_v1",
            "base_identity_hash": prepared["base_identity_hash"],
            "artifact_identity_hash": prepared["artifact_identity_hash"],
            "code_revision": prepared["code_revision"],
        },
        execution=execution,
    )
    if registration["outcome"] in {
        "idempotency_conflict",
        "identity_conflict",
        "task_kind_conflict",
    }:
        raise IdempotencyConflictError(
            "composite request key or deterministic identity conflicts with an "
            "existing Run",
            details={
                "outcome": registration["outcome"],
                "run_id": registration["run_id"],
            },
        )
    result = get_composite_run(registry, registration["run_id"])
    result["reused"] = registration["outcome"] in {
        "existing_request",
        "bound_existing",
    }
    result["request_key"] = request["request_key"]
    return result


def _status_for(
    run: Mapping[str, Any],
    stage: Mapping[str, Any] | None,
    dispatch: Mapping[str, Any] | None,
) -> str:
    if run.get("status") == "COMPLETE":
        return "COMPLETE"
    if stage and stage.get("status") in {
        StageStatus.SUCCEEDED.value,
        StageStatus.CACHED.value,
    }:
        return "COMPLETE"
    if dispatch and dispatch.get("status") == "QUEUED":
        return "QUEUED"
    if dispatch and dispatch.get("status") == "RUNNING":
        return "RUNNING"
    if stage and stage.get("status") == StageStatus.RUNNING.value:
        return "RUNNING"
    if run.get("status") == "FAILED":
        return "FAILED"
    if stage and stage.get("status") == StageStatus.FAILED.value:
        return "FAILED"
    if dispatch and dispatch.get("status") == "FAILED":
        return "FAILED"
    return "REGISTERED"


def get_composite_run(
    registry: Registry,
    run_id: str,
    *,
    verify_artifacts: bool = True,
) -> dict[str, Any]:
    run = registry.get_run(run_id)
    if run is None:
        raise UnknownReferenceError(
            f"unknown Run: {run_id}",
            details={"run_id": run_id},
        )
    if registry.get_run_task_kind(run_id) != "composite":
        raise ResearchValidationError(
            f"Run is not a composite task: {run_id}"
        )
    execution = run.get("execution") or {}
    prepared = execution.get("schema_version") == COMPOSITE_EXECUTION_SCHEMA
    stages = [
        stage
        for stage in registry.get_run_stages(run_id)
        if stage.get("stage_name") == COMPOSITE_STAGE_NAME
    ]
    stage = stages[-1] if stages else None
    dispatch = registry.get_research_dispatch(run_id)
    status = _status_for(run, stage, dispatch)
    store = _composite_store(registry)
    if status == "COMPLETE" and verify_artifacts:
        try:
            healthy = _existing_complete(
                registry,
                store,
                run_id=run_id,
                config_hash=str(run.get("config_hash")),
            )
        except Exception as exc:
            raise ArtifactInvalidError(
                "completed Composite Run artifacts failed health verification",
                details={"run_id": run_id, "reason": str(exc)},
            ) from exc
        if healthy is None:
            if verify_artifacts:
                raise ArtifactInvalidError(
                    "completed Composite Run has no healthy published stage",
                    details={"run_id": run_id},
                )
        else:
            run = registry.get_run(run_id) or run
    artifacts = stage.get("artifacts", {}) if stage else {}
    metrics = stage.get("metrics", {}) if stage else {}
    progress: dict[str, Any] = {}
    for key in (
        "decisions",
        "triggers",
        "episodes",
        "evidence",
        "grids",
        "partitions",
    ):
        if key in metrics:
            progress[key] = metrics[key]
    checkpoint_progress: dict[str, Any] = {}
    last_progress_at = None
    checkpoint_path = _checkpoint_path(store, run_id)
    if checkpoint_path.is_file() and not progress:
        try:
            checkpoint = json.loads(checkpoint_path.read_text(encoding="utf-8"))
        except (OSError, json.JSONDecodeError):
            checkpoint = {}
        checkpoint_progress = {
            key: checkpoint[key]
            for key in (
                "grids_processed",
                "groups_complete",
                "fragment_count",
                "last_progress_at",
                "complete",
            )
            if key in checkpoint
        }
        progress.update(checkpoint_progress)
        partition_count = execution.get("partition_count")
        if partition_count is not None:
            progress["partitions_total"] = partition_count
        last_progress_at = checkpoint.get("last_progress_at")
    return {
        "schema_version": COMPOSITE_RUN_STATUS_SCHEMA,
        "task_kind": "composite",
        "run_id": run_id,
        "stage_run_id": stage.get("stage_run_id") if stage else None,
        "status": status,
        "prepared": prepared,
        "run_status": run.get("status"),
        "stage_status": stage.get("status") if stage else None,
        "dispatch_status": dispatch.get("status") if dispatch else "NOT_QUEUED",
        "dispatch_attempt": dispatch.get("attempt", 0) if dispatch else 0,
        "stage_attempt": stage.get("attempt", 0) if stage else 0,
        "request_key": execution.get("request_key"),
        "request_hash": execution.get("request_hash"),
        "config_hash": run.get("config_hash"),
        "base_identity_hash": (
            execution.get("base_identity_hash")
            or run.get("graph", {}).get("base_identity_hash")
        ),
        "artifact_identity_hash": (
            execution.get("artifact_identity_hash")
            or run.get("graph", {}).get("artifact_identity_hash")
        ),
        "code_revision": run.get("code_revision"),
        "profile": run.get("config", {}).get("profile"),
        "feature_set_ref": run.get("config", {}).get("feature_set_ref"),
        "selected_items": execution.get("selected_items", []),
        "base_detector_run_ids": execution.get(
            "base_detector_run_ids", []
        ),
        "source_refs": execution.get("source_refs", []),
        "partition_count": execution.get("partition_count"),
        "quality_flags": execution.get("quality_flags", []),
        "progress": progress,
        "checkpoint_progress": checkpoint_progress,
        "checkpoint_ref": artifacts.get("checkpoint"),
        "artifacts": artifacts,
        "error": (
            dispatch.get("error")
            if dispatch and dispatch.get("error")
            else stage.get("error")
            if stage
            else None
        ),
        "registered_at": run.get("created_at"),
        "started_at": stage.get("started_at") if stage else None,
        "finished_at": stage.get("finished_at") if stage else None,
        "last_progress_at": last_progress_at or (
            dispatch.get("updated_at")
            if dispatch
            else stage.get("finished_at") or stage.get("started_at")
            if stage
            else run.get("updated_at")
        ),
    }


def list_composite_runs(
    registry: Registry,
    *,
    offset: int = 0,
    limit: int = 50,
) -> dict[str, Any]:
    run_ids, truncated = registry.list_task_runs(
        task_kind="composite",
        offset=offset,
        limit=limit,
    )
    return {
        "schema_version": COMPOSITE_RUN_LIST_SCHEMA,
        "items": [
            get_composite_run(
                registry,
                run_id,
                verify_artifacts=False,
            )
            for run_id in run_ids
        ],
        "offset": offset,
        "next_offset": offset + len(run_ids) if truncated else None,
        "truncated": truncated,
    }


def execute_composite_run(
    registry: Registry,
    run_id: str,
    *,
    fault_hook=None,
) -> dict[str, Any]:
    """Worker entrypoint for one registered and explicitly queued composite Run."""
    if _COMPOSITE_RUN_ID.fullmatch(run_id) is None:
        raise ResearchValidationError(
            "composite run_id does not match the frozen identity format"
        )
    run = registry.get_run(run_id)
    if run is None:
        raise UnknownReferenceError(f"unknown composite Run: {run_id}")
    if registry.get_run_task_kind(run_id) != "composite":
        raise ResearchValidationError(
            "typed dispatch routed a non-composite Run to the composite executor"
        )
    store = _composite_store(registry)
    try:
        try:
            existing = _existing_complete(
                registry,
                store,
                run_id=run_id,
                config_hash=str(run.get("config_hash")),
            )
        except Exception as exc:
            if run.get("status") == "COMPLETE":
                raise ArtifactInvalidError(
                    "completed Composite Run artifacts failed health verification",
                    details={"run_id": run_id, "reason": str(exc)},
                ) from exc
            raise
        if existing is not None:
            if run.get("status") != "COMPLETE":
                registry.finish_run(run_id, "COMPLETE")
            return existing
        if run.get("status") == "COMPLETE":
            raise ArtifactInvalidError(
                "completed Composite Run has no healthy published stage",
                details={"run_id": run_id},
            )
        execution = run.get("execution") or {}
        if execution.get("schema_version") != COMPOSITE_EXECUTION_SCHEMA:
            raise ResearchValidationError(
                "composite Run has no frozen execution context"
            )
        frozen_inputs = execution.get("frozen_inputs")
        if not isinstance(frozen_inputs, Mapping):
            raise ResearchValidationError(
                "composite Run has no frozen input bundle"
            )
        result_ids = [
            str(item.get("result", {}).get("result_id"))
            for item in frozen_inputs.get("raw_inputs", {}).get("results", [])
            if isinstance(item, Mapping)
            and isinstance(item.get("result"), Mapping)
        ]
        _latest_health(registry, result_ids)
        return run_composite_detector(
            registry,
            run["config"],
            prepared_inputs=frozen_inputs,
            expected_run_id=run_id,
            code_revision=run.get("code_revision")
            or execution.get("code_revision")
            or CODE_REVISION,
            fault_hook=fault_hook,
        )
    except Exception:
        current = registry.get_run(run_id)
        if current is not None and current.get("status") != "COMPLETE":
            registry.finish_run(run_id, "FAILED")
        raise
