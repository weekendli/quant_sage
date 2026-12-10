"""Prepared and typed background execution for phenomenon_discovery_v1 Runs."""

from __future__ import annotations

import json
import re
import time
from collections.abc import Mapping
from typing import Any

import yaml

from quantsage_discovery.core.artifacts import artifact_path, hash_path
from quantsage_discovery.core.registry import Registry
from quantsage_discovery.core.types import ArtifactRef, StageStatus

from .detectors.common import (
    canonical_hash,
    iso_time,
    local_file_path,
    normalize_scope,
    require_object,
    required_text,
)
from .errors import (
    ArtifactInvalidError,
    IdempotencyConflictError,
    ResearchValidationError,
    SourceScopeMissingError,
    UnknownReferenceError,
)
from .phenomena import (
    ObservableFact,
    ResolvedPhenomenonConfig,
    _runtime_code_revision,
    _store,
    load_observable_facts,
    resolve_phenomenon_config,
    write_phenomenon_bundle,
)
from .repository import ResearchRepository
from .schemas import parse_versioned_ref, source_access_policy

PHENOMENON_RUN_REQUEST_SCHEMA = "phenomenon_run_request_v1"
PHENOMENON_EXECUTION_SCHEMA = "phenomenon_execution_v1"
PHENOMENON_RUN_STATUS_SCHEMA = "phenomenon_run_status_v1"
PHENOMENON_RUN_LIST_SCHEMA = "phenomenon_run_list_v1"
PHENOMENON_STAGE_NAME = "phenomenon_discovery"
PHENOMENON_STAGE_VERSION = "phenomenon_discovery_v1"

_RUN_ID = re.compile(r"^run_phenomenon_[0-9a-f]{32}$")
_REQUEST_KEY = re.compile(r"^[A-Za-z0-9][A-Za-z0-9_.:-]{0,127}$")
_ACTOR_KINDS = {"human", "agent"}
_ARTIFACT_ALIASES = ("registry", "evidence", "quality", "manifest")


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
            "phenomenon_config.split_ref"
        )
    scope = normalize_scope(context["scope"], path="execution_context.scope")
    if scope != dict(config["scope"]):
        raise ResearchValidationError(
            "execution_context.scope must exactly match "
            "the normalized phenomenon_config.scope"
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


def _verify_execution_binding(
    registry: Registry,
    context: Mapping[str, Any],
) -> None:
    repository = ResearchRepository(registry)
    split_identity = {
        "uri": context["split_ref"]["uri"],
        "content_hash": context["split_ref"]["content_hash"],
    }
    declared_sources = set(context["source_refs"])
    for source_ref in sorted(declared_sources):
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
    unauthorized = declared_sources - set(study.get("source_refs", []))
    if unauthorized:
        raise ResearchValidationError(
            "execution_context sources are outside the Study authorization",
            details={"source_refs": sorted(unauthorized)},
        )
    scope = context["scope"]
    start = iso_time(scope["start"], "execution_context.scope.start")
    end = iso_time(scope["end"], "execution_context.scope.end")
    sessions = set(scope.get("session_filter", [])) or None
    allowed_scope = study.get("limits", {}).get("allowed_scope", [])
    for instrument in scope["instruments"]:
        if not _scope_is_authorized(
            allowed_scope,
            instrument,
            start,
            end,
            sessions,
        ):
            raise SourceScopeMissingError(
                "requested phenomenon scope exceeds Study allowed_scope",
                details={"instrument_id": instrument},
            )


def resolve_phenomenon_run_request(
    document: Mapping[str, Any],
) -> dict[str, Any]:
    request = require_object(
        document,
        required={"schema_version", "request_key", "created_by", "execution_context"},
        optional={"phenomenon_config", "config_ref", "runtime_options"},
        path="phenomenon_run_request",
    )
    if request["schema_version"] != PHENOMENON_RUN_REQUEST_SCHEMA:
        raise ResearchValidationError(
            "phenomenon_run_request.schema_version must be "
            f"{PHENOMENON_RUN_REQUEST_SCHEMA}"
        )
    has_inline = "phenomenon_config" in request
    has_ref = "config_ref" in request
    if has_inline == has_ref:
        raise ResearchValidationError(
            "phenomenon_run_request must contain exactly one of "
            "phenomenon_config or config_ref"
        )
    raw_config = (
        request["phenomenon_config"]
        if has_inline
        else _read_config_ref(request["config_ref"])
    )
    if not isinstance(raw_config, Mapping):
        raise ResearchValidationError("phenomenon_config must be an object")
    runtime = require_object(
        request.get("runtime_options", {}),
        required=set(),
        path="runtime_options",
    )
    normalized: dict[str, Any] = {
        "schema_version": PHENOMENON_RUN_REQUEST_SCHEMA,
        "phenomenon_config": dict(raw_config),
        "request_key": _strict_request_key(request["request_key"]),
        "created_by": _actor(request["created_by"]),
        "runtime_options": dict(runtime),
    }
    if "config_ref" in request:
        normalized["config_ref"] = dict(request["config_ref"])
    return normalized


def _input_hashes(resolved: ResolvedPhenomenonConfig) -> dict[str, str]:
    return {
        observable_id: item.artifact.content_hash
        for observable_id, item in sorted(resolved.inputs.items())
    }


def _fact_hash(facts: list[ObservableFact]) -> str:
    return canonical_hash(sorted(fact.fact_id for fact in facts))


def _run_identity(
    *,
    resolved: ResolvedPhenomenonConfig,
    facts: list[ObservableFact],
    input_hashes: Mapping[str, str],
    code_revision: str,
) -> dict[str, Any]:
    fact_hash = _fact_hash(facts)
    identity_hash = canonical_hash({
        "config_hash": resolved.config_hash,
        "input_hashes": dict(input_hashes),
        "fact_hash": fact_hash,
        "code_revision": code_revision,
    })
    run_seed = canonical_hash({
        "config_hash": resolved.config_hash,
        "input_hashes": dict(input_hashes),
        "fact_ids": fact_hash,
        "code_revision": code_revision,
    }).removeprefix("sha256:")
    return {
        "schema_version": "phenomenon_run_identity_v1",
        "run_id": f"run_phenomenon_{run_seed[:32]}",
        "stage_run_id": f"stage_phenomenon_{run_seed[:32]}",
        "identity_hash": identity_hash,
        "fact_hash": fact_hash,
        "input_hashes": dict(input_hashes),
    }


def _coverage(facts: list[ObservableFact]) -> list[dict[str, Any]]:
    grouped: dict[tuple[str, str, str], list[ObservableFact]] = {}
    for fact in facts:
        grouped.setdefault(fact.partition, []).append(fact)
    return [
        {
            "instrument_id": key[0],
            "trade_date": key[1],
            "session_id": key[2],
            "start": min(fact.event_time for fact in rows).isoformat(),
            "end": max(fact.event_time for fact in rows).isoformat(),
            "observables": sorted({fact.observable_id for fact in rows}),
        }
        for key, rows in sorted(grouped.items())
    ]


def prepare_phenomenon_run(
    registry: Registry,
    document: Mapping[str, Any],
) -> dict[str, Any]:
    """Resolve and freeze inputs without registering or executing."""
    normalized = resolve_phenomenon_run_request(document)
    resolved = resolve_phenomenon_config(normalized["phenomenon_config"])
    facts = load_observable_facts(resolved)
    input_hashes = _input_hashes(resolved)
    code_revision = _runtime_code_revision()
    identity = _run_identity(
        resolved=resolved,
        facts=facts,
        input_hashes=input_hashes,
        code_revision=code_revision,
    )
    context = _execution_context(
        document["execution_context"],
        resolved.config,
    )
    _verify_execution_binding(registry, context)
    quality_flags = sorted({
        flag for fact in facts for flag in fact.quality_flags
    })
    coverage = _coverage(facts)
    request_hash = canonical_hash({
        "request": normalized,
        "code_revision": code_revision,
        "identity_hash": identity["identity_hash"],
        "input_hashes": input_hashes,
        "fact_hash": identity["fact_hash"],
    })
    return {
        "schema_version": "prepared_phenomenon_run_v1",
        "request": {
            **normalized,
            "phenomenon_config": resolved.config,
            "execution_context": context,
        },
        "config": resolved.config,
        "resolved": resolved,
        "facts": facts,
        "input_hashes": input_hashes,
        "identity": identity,
        "request_hash": request_hash,
        "run_id": identity["run_id"],
        "stage_run_id": identity["stage_run_id"],
        "code_revision": code_revision,
        "coverage": coverage,
        "partition_count": len(coverage),
        "quality_flags": quality_flags,
        "source_refs": list(context["source_refs"]),
    }


def validate_phenomenon_run(
    registry: Registry,
    document: Mapping[str, Any],
) -> dict[str, Any]:
    prepared = prepare_phenomenon_run(registry, document)
    return {
        "schema_version": "phenomenon_validation_v1",
        "valid": True,
        "task_kind": "phenomenon",
        "run_id": prepared["run_id"],
        "stage_run_id": prepared["stage_run_id"],
        "request_hash": prepared["request_hash"],
        "config_hash": prepared["resolved"].config_hash,
        "identity_hash": prepared["identity"]["identity_hash"],
        "code_revision": prepared["code_revision"],
        "observables": sorted(prepared["resolved"].inputs),
        "detectors": [
            detector.detector_id for detector in prepared["resolved"].detectors
        ],
        "source_refs": prepared["source_refs"],
        "coverage": prepared["coverage"],
        "partition_count": prepared["partition_count"],
        "fact_count": len(prepared["facts"]),
        "quality_flags": prepared["quality_flags"],
    }


def submit_phenomenon_run(
    registry: Registry,
    document: Mapping[str, Any],
) -> dict[str, Any]:
    """Register one phenomenon Run without executing or enqueueing it."""
    prepared = prepare_phenomenon_run(registry, document)
    request = prepared["request"]
    namespace = (
        f"phenomenon:{request['created_by']['kind']}:"
        f"{request['created_by']['id']}"
    )
    execution = {
        "schema_version": PHENOMENON_EXECUTION_SCHEMA,
        "task_kind": "phenomenon",
        "request_namespace": namespace,
        "request_key": request["request_key"],
        "request_hash": prepared["request_hash"],
        "request": request,
        "runtime_options": request["runtime_options"],
        "config": prepared["config"],
        "input_hashes": prepared["input_hashes"],
        "identity": prepared["identity"],
        "code_revision": prepared["code_revision"],
        "coverage": prepared["coverage"],
        "partition_count": prepared["partition_count"],
        "source_refs": prepared["source_refs"],
        "quality_flags": prepared["quality_flags"],
        "fact_count": len(prepared["facts"]),
    }
    registration = registry.register_detector_run(
        run_id=prepared["run_id"],
        task_kind="phenomenon",
        request_namespace=namespace,
        request_key=request["request_key"],
        request_hash=prepared["request_hash"],
        config=prepared["config"],
        config_hash=prepared["resolved"].config_hash,
        data_snapshot_id=canonical_hash(prepared["input_hashes"]),
        split_id=prepared["config"]["split_ref"]["split_id"],
        as_of_cutoff=prepared["config"]["scope"]["end"],
        code_revision=prepared["code_revision"],
        graph={
            "schema_version": "phenomenon_engine_graph_v1",
            "task_kind": "phenomenon",
            "stage": PHENOMENON_STAGE_NAME,
            "stage_version": PHENOMENON_STAGE_VERSION,
            "identity_hash": prepared["identity"]["identity_hash"],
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
            "phenomenon request key or deterministic identity conflicts with "
            "an existing Run",
            details={
                "outcome": registration["outcome"],
                "run_id": registration["run_id"],
            },
        )
    result = get_phenomenon_run(registry, registration["run_id"])
    result["reused"] = registration["outcome"] in {
        "existing_request",
        "bound_existing",
    }
    result["request_key"] = request["request_key"]
    return result


def _partition(config: Mapping[str, Any]) -> dict[str, str]:
    scope = config["scope"]
    return {
        "instruments": ",".join(scope["instruments"]),
        "start": scope["start"],
        "end": scope["end"],
    }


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


def _verify_completed(
    registry: Registry,
    run: Mapping[str, Any],
    stage: Mapping[str, Any],
) -> dict[str, Any] | None:
    artifacts = {
        alias: stage.get("artifacts", {}).get(alias)
        for alias in _ARTIFACT_ALIASES
    }
    if any(value is None for value in artifacts.values()):
        return None
    store = _store(registry.path.parent / "artifacts")
    try:
        refs = {
            alias: ArtifactRef.from_dict(value)
            for alias, value in artifacts.items()
        }
        for ref in refs.values():
            store.verify(ref)
        manifest = json.loads(
            artifact_path(refs["manifest"].uri).read_text(encoding="utf-8")
        )
    except Exception as exc:
        raise ArtifactInvalidError(
            "completed phenomenon Run artifacts failed health verification",
            details={"run_id": run["run_id"], "reason": str(exc)},
        ) from exc
    if manifest.get("config_hash") != run.get("config_hash"):
        raise ArtifactInvalidError(
            "phenomenon manifest config hash disagrees with the frozen Run",
            details={"run_id": run["run_id"]},
        )
    if manifest.get("code_revision") != run.get("code_revision"):
        raise ArtifactInvalidError(
            "phenomenon manifest code revision disagrees with the frozen Run",
            details={"run_id": run["run_id"]},
        )
    registry_artifact = json.loads(
        artifact_path(refs["registry"].uri).read_text(encoding="utf-8")
    )
    quality = json.loads(
        artifact_path(refs["quality"].uri).read_text(encoding="utf-8")
    )
    return {
        "schema_version": "phenomenon_run_result_v1",
        "status": "COMPLETE",
        "cached": True,
        "run_id": run["run_id"],
        "stage_run_id": stage["stage_run_id"],
        "registry": registry_artifact,
        "quality": quality,
        "artifacts": {
            alias: ref.to_dict() for alias, ref in refs.items()
        },
    }


def get_phenomenon_run(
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
    if registry.get_run_task_kind(run_id) != "phenomenon":
        raise ResearchValidationError(f"Run is not a phenomenon task: {run_id}")
    execution = run.get("execution") or {}
    stages = [
        stage for stage in registry.get_run_stages(run_id)
        if stage.get("stage_name") == PHENOMENON_STAGE_NAME
    ]
    stage = stages[-1] if stages else None
    dispatch = registry.get_research_dispatch(run_id)
    status = _status_for(run, stage, dispatch)
    if stage is not None and status == "COMPLETE" and verify_artifacts:
        _verify_completed(registry, run, stage)
    artifacts = stage.get("artifacts", {}) if stage else {}
    metrics = stage.get("metrics", {}) if stage else {}
    progress = {
        key: metrics[key]
        for key in ("facts", "candidates", "phenomena", "evidence_rows")
        if key in metrics
    }
    return {
        "schema_version": PHENOMENON_RUN_STATUS_SCHEMA,
        "task_kind": "phenomenon",
        "run_id": run_id,
        "stage_run_id": stage.get("stage_run_id") if stage else None,
        "status": status,
        "prepared": execution.get("schema_version") == PHENOMENON_EXECUTION_SCHEMA,
        "run_status": run.get("status"),
        "stage_status": stage.get("status") if stage else None,
        "dispatch_status": dispatch.get("status") if dispatch else "NOT_QUEUED",
        "dispatch_attempt": dispatch.get("attempt", 0) if dispatch else 0,
        "stage_attempt": stage.get("attempt", 0) if stage else 0,
        "request_key": execution.get("request_key"),
        "request_hash": execution.get("request_hash"),
        "config_hash": run.get("config_hash"),
        "identity_hash": (
            execution.get("identity", {}).get("identity_hash")
            or run.get("graph", {}).get("identity_hash")
        ),
        "code_revision": run.get("code_revision"),
        "observables": sorted(
            item.get("observable_id", "")
            for item in run.get("config", {}).get("inputs", [])
            if isinstance(item, Mapping)
        ),
        "detectors": [
            item.get("detector_id")
            for item in run.get("config", {}).get("detectors", [])
            if isinstance(item, Mapping)
        ],
        "source_refs": execution.get("source_refs", []),
        "partition_count": execution.get("partition_count"),
        "fact_count": execution.get("fact_count"),
        "quality_flags": execution.get("quality_flags", []),
        "progress": progress,
        "artifacts": artifacts,
        "error": (
            dispatch.get("error") if dispatch and dispatch.get("error")
            else stage.get("error")
            if stage
            else None
        ),
        "registered_at": run.get("created_at"),
        "started_at": stage.get("started_at") if stage else None,
        "finished_at": stage.get("finished_at") if stage else None,
        "last_progress_at": (
            dispatch.get("updated_at") if dispatch
            else stage.get("finished_at") or stage.get("started_at")
            if stage else run.get("updated_at")
        ),
    }


def list_phenomenon_runs(
    registry: Registry,
    *,
    offset: int = 0,
    limit: int = 50,
) -> dict[str, Any]:
    run_ids, truncated = registry.list_task_runs(
        task_kind="phenomenon",
        offset=offset,
        limit=limit,
    )
    return {
        "schema_version": PHENOMENON_RUN_LIST_SCHEMA,
        "items": [
            get_phenomenon_run(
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


def execute_phenomenon_run(
    registry: Registry,
    run_id: str,
    *,
    fault_hook=None,
) -> dict[str, Any]:
    """Worker entrypoint for one registered and explicitly queued phenomenon Run."""
    if _RUN_ID.fullmatch(run_id) is None:
        raise ResearchValidationError(
            "phenomenon run_id does not match the frozen identity format"
        )
    run = registry.get_run(run_id)
    if run is None:
        raise UnknownReferenceError(f"unknown phenomenon Run: {run_id}")
    if registry.get_run_task_kind(run_id) != "phenomenon":
        raise ResearchValidationError(
            "typed dispatch routed a non-phenomenon Run to the phenomenon executor"
        )
    execution = run.get("execution") or {}
    if execution.get("schema_version") != PHENOMENON_EXECUTION_SCHEMA:
        raise ResearchValidationError(
            "phenomenon Run has no frozen execution context"
        )
    stages = [
        stage for stage in registry.get_run_stages(run_id)
        if stage.get("stage_name") == PHENOMENON_STAGE_NAME
    ]
    stage = stages[-1] if stages else None
    if stage is not None and stage.get("status") in {
        StageStatus.SUCCEEDED.value,
        StageStatus.CACHED.value,
    }:
        cached = _verify_completed(registry, run, stage)
        if cached is None:
            raise ArtifactInvalidError(
                "completed phenomenon Run has no healthy artifact bundle",
                details={"run_id": run_id},
            )
        if run.get("status") != "COMPLETE":
            registry.finish_run(run_id, "COMPLETE")
        return cached

    code_revision = (
        run.get("code_revision")
        or execution.get("code_revision")
        or _runtime_code_revision()
    )
    resolved = resolve_phenomenon_config(run["config"])
    facts = load_observable_facts(resolved)
    input_hashes = _input_hashes(resolved)
    identity = _run_identity(
        resolved=resolved,
        facts=facts,
        input_hashes=input_hashes,
        code_revision=code_revision,
    )
    if identity["run_id"] != run_id:
        raise ResearchValidationError(
            "frozen phenomenon input identity no longer matches the Run",
            details={
                "expected_run_id": run_id,
                "derived_run_id": identity["run_id"],
            },
        )
    if execution.get("input_hashes") != identity["input_hashes"]:
        raise ResearchValidationError(
            "frozen phenomenon input hashes changed"
        )
    store = _store(registry.path.parent / "artifacts")
    stage_run_id = str(execution["identity"]["stage_run_id"])
    stage = registry.ensure_stage_run(
        run_id=run_id,
        stage_name=PHENOMENON_STAGE_NAME,
        stage_version=PHENOMENON_STAGE_VERSION,
        partition=_partition(run["config"]),
        stage_run_id=stage_run_id,
        cache_key=identity["identity_hash"],
        config_hash=resolved.config_hash,
        code_revision=code_revision,
    )
    if stage["status"] in {
        StageStatus.SUCCEEDED.value,
        StageStatus.CACHED.value,
    }:
        cached = _verify_completed(registry, run, stage)
        if cached is None:
            raise ArtifactInvalidError(
                "completed phenomenon Stage has no healthy artifact bundle",
                details={"run_id": run_id},
            )
        registry.finish_run(run_id, "COMPLETE")
        return cached
    inputs = {
        observable_id: item.artifact
        for observable_id, item in resolved.inputs.items()
    }
    started = time.perf_counter()
    registry.set_stage_running(
        stage_run_id,
        cache_key=identity["identity_hash"],
        config_hash=resolved.config_hash,
        code_revision=code_revision,
        inputs=inputs,
    )
    try:
        result = write_phenomenon_bundle(
            run["config"],
            facts,
            root=store.root,
            code_revision=code_revision,
            fault_hook=fault_hook,
        )
        refs = {
            alias: ArtifactRef.from_dict(value)
            for alias, value in result["artifacts"].items()
        }
        for ref in refs.values():
            store.verify(ref)
        counts = result["quality"]["counts"]
        elapsed_ms = round((time.perf_counter() - started) * 1000, 3)
        registry.set_stage_complete(
            stage_run_id,
            StageStatus.SUCCEEDED,
            artifacts=refs,
            metrics={
                "facts": counts["facts"],
                "candidates": counts["candidates"],
                "phenomena": counts["phenomena"],
                "evidence_rows": counts["evidence_rows"],
                "elapsed_ms": elapsed_ms,
            },
            warnings=tuple(result["quality"]["quality_flags"]),
            duration_ms=elapsed_ms,
        )
        registry.finish_run(run_id, "COMPLETE")
        return {
            **result,
            "stage_run_id": stage_run_id,
            "status": "COMPLETE",
        }
    except Exception as exc:
        current = registry.get_stage_run_by_id(stage_run_id)
        if current is not None and current["status"] == StageStatus.RUNNING.value:
            registry.set_stage_failed(
                stage_run_id,
                error={
                    "code": getattr(exc, "code", "PHENOMENON_EXECUTION_FAILED"),
                    "type": type(exc).__name__,
                    "message": str(exc),
                },
                duration_ms=round((time.perf_counter() - started) * 1000, 3),
            )
        registry.finish_run(run_id, "FAILED")
        raise
