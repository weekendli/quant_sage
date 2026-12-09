"""Prepared and typed background execution for event_engine_v1 Runs."""

from __future__ import annotations

import json
import re
from collections import defaultdict
from collections.abc import Mapping
from dataclasses import replace
from typing import Any

import yaml

from quantsage_discovery.core.artifacts import hash_path
from quantsage_discovery.core.registry import Registry
from quantsage_discovery.core.types import StageStatus

from .detectors.common import (
    DetectorConfigError,
    DetectorInput,
    canonical_hash,
    freeze_detector_inputs,
    iso_time,
    load_registry_inputs,
    local_file_path,
    normalize_scope,
    require_object,
    required_text,
    strict_int,
)
from .detectors.events import (
    event_config_hash,
    resolve_event_config,
)
from .detectors.runtime import (
    _checkpoint_path,
    _detector_store,
    _existing_complete_run,
    _group_inputs,
    _validate_split_coverage,
    _verify_split_ref,
    event_execution_envelope,
    run_event_detector,
)
from .errors import (
    ArtifactInvalidError,
    CoverageInsufficientError,
    DependencyNotReadyError,
    IdempotencyConflictError,
    ResearchValidationError,
    SourceScopeMissingError,
    UnknownReferenceError,
)
from .planner import _runtime_snapshot
from .repository import ResearchRepository
from .schemas import parse_versioned_ref, source_access_policy

EVENT_RUN_REQUEST_SCHEMA = "event_run_request_v1"
EVENT_EXECUTION_SCHEMA = "event_execution_v1"
EVENT_RUN_STATUS_SCHEMA = "event_run_status_v1"
_EVENT_RUN_ID = re.compile(r"^run_event_[0-9a-f]{32}$")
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
        raise ResearchValidationError(f"config_ref is not valid YAML/JSON: {exc}") from exc
    if not isinstance(document, Mapping):
        raise ResearchValidationError("config_ref must resolve to an object")
    return dict(document)


def _execution_context(value: Any, config: Mapping[str, Any]) -> dict[str, Any]:
    context = require_object(
        value,
        required={"source_refs", "split_ref", "scope"},
        optional={"study_id", "study_revision", "authorization_note"},
        path="execution_context",
    )
    source_refs = context["source_refs"]
    if not isinstance(source_refs, list) or not source_refs:
        raise ResearchValidationError("execution_context.source_refs must be a non-empty array")
    source_refs = [
        required_text(ref, "execution_context.source_refs[]") for ref in source_refs
    ]
    if len(set(source_refs)) != len(source_refs):
        raise ResearchValidationError("execution_context.source_refs must be unique")
    split_ref = require_object(
        context["split_ref"],
        required={"uri", "content_hash", "split_id"},
        path="execution_context.split_ref",
    )
    if dict(split_ref) != dict(config["split_ref"]):
        raise ResearchValidationError(
            "execution_context.split_ref must exactly match event_config.split_ref"
        )
    scope = normalize_scope(context["scope"], path="execution_context.scope")
    if scope != dict(config["scope"]):
        raise ResearchValidationError(
            "execution_context.scope must exactly match the normalized event_config.scope"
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
        normalized["study_revision"] = strict_int(
            context["study_revision"],
            "execution_context.study_revision",
            minimum=1,
        )
    if "authorization_note" in context:
        normalized["authorization_note"] = required_text(
            context["authorization_note"], "execution_context.authorization_note"
        )
    return normalized


def resolve_event_run_request(document: Mapping[str, Any]) -> dict[str, Any]:
    request = require_object(
        document,
        required={
            "schema_version", "request_key", "created_by", "execution_context",
            "runtime_options",
        },
        optional={"event_config", "config_ref"},
        path="event_run_request",
    )
    if request["schema_version"] != EVENT_RUN_REQUEST_SCHEMA:
        raise ResearchValidationError(
            f"event_run_request.schema_version must be {EVENT_RUN_REQUEST_SCHEMA}"
        )
    has_inline = "event_config" in request
    has_ref = "config_ref" in request
    if has_inline == has_ref:
        raise ResearchValidationError(
            "event_run_request must contain exactly one of event_config or config_ref"
        )
    raw_config = request["event_config"] if has_inline else _read_config_ref(request["config_ref"])
    if not isinstance(raw_config, Mapping):
        raise ResearchValidationError("event_config must be an object")
    config = resolve_event_config(raw_config)
    runtime = require_object(
        request["runtime_options"],
        required={"score_batch_rows"},
        path="runtime_options",
    )
    score_batch_rows = strict_int(
        runtime["score_batch_rows"], "runtime_options.score_batch_rows", minimum=1
    )
    if score_batch_rows > 1_048_576:
        raise ResearchValidationError("runtime_options.score_batch_rows is too large")
    normalized = {
        "schema_version": EVENT_RUN_REQUEST_SCHEMA,
        "event_config": config,
        "request_key": _strict_request_key(request["request_key"]),
        "created_by": _actor(request["created_by"]),
        "execution_context": _execution_context(request["execution_context"], config),
        "runtime_options": {"score_batch_rows": score_batch_rows},
    }
    if "config_ref" in request:
        normalized["config_ref"] = dict(request["config_ref"])
    return normalized


def _verify_execution_binding(
    normalized: Mapping[str, Any],
    inputs: DetectorInput,
    registry: Registry,
) -> None:
    context = normalized["execution_context"]
    selected_sources = {
        str(item.result.get("source_ref")) for item in inputs.results
        if item.result.get("source_ref") is not None
    }
    declared_sources = set(context["source_refs"])
    missing_sources = selected_sources - declared_sources
    if missing_sources:
        raise ResearchValidationError(
            "execution_context.source_refs does not authorize all selected results",
            details={"missing_source_refs": sorted(missing_sources)},
        )
    repository = ResearchRepository(registry)
    for source_ref in context["source_refs"]:
        source_id, version = parse_versioned_ref(
            source_ref, "execution_context.source_refs[]",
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
        split_identity = {
            "uri": context["split_ref"]["uri"],
            "content_hash": context["split_ref"]["content_hash"],
        }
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
    if "study_id" in context:
        study = repository.get_study(context["study_id"], context["study_revision"])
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
        if normalized["event_config"]["feature_set_ref"] not in study.get(
            "feature_set_refs", []
        ):
            raise ResearchValidationError(
                "execution_context Study does not authorize the FeatureSet",
                details={"feature_set_ref": normalized["event_config"]["feature_set_ref"]},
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
                allowed_scope, instrument, start, end, sessions,
            ):
                raise SourceScopeMissingError(
                    "requested event scope exceeds Study allowed_scope",
                    details={"instrument_id": instrument},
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


def _validate_input_health(inputs: DetectorInput) -> DetectorInput:
    flags = set(inputs.quality_flags)
    for selected in inputs.results:
        checks = selected.result.get("health_checks") or []
        latest = checks[-1].get("status") if checks and isinstance(checks[-1], Mapping) else None
        if latest in {"missing", "invalid"}:
            raise DependencyNotReadyError(
                "selected FeatureResult is not healthy",
                details={
                    "result_id": selected.result["result_id"],
                    "item_id": selected.item_id,
                    "health_status": latest,
                },
            )
        if latest in {None, "unverified"}:
            flags.add("input_health_unverified")
    return replace(inputs, quality_flags=tuple(sorted(flags)))


def _scope_window(result: Mapping[str, Any]) -> tuple[str, str, Any, Any]:
    scope = result.get("scope")
    if not isinstance(scope, Mapping):
        raise CoverageInsufficientError(
            "selected FeatureResult has no partition scope",
            details={"result_id": result.get("result_id")},
        )
    instrument = str(scope.get("instrument_id", ""))
    session = str(scope.get("session_id", ""))
    return (
        instrument,
        session,
        iso_time(scope["start"], "result.scope.start"),
        iso_time(scope["end"], "result.scope.end"),
    )


def _validate_complete_coverage(
    config: Mapping[str, Any],
    inputs: DetectorInput,
) -> None:
    """Require every configured instrument/session/item to be represented.

    Publication scope is never silently reduced to whatever results happen to
    exist.  With an explicit session filter, every requested session must have
    every selected item.  Without one, each selected item must span the full
    requested start/end envelope.
    """
    item_ids = list(inputs.selected_items)
    by_key: dict[tuple[str, str], list[Any]] = defaultdict(list)
    for selected in inputs.results:
        instrument, session, _, _ = _scope_window(selected.result)
        by_key[(instrument, session)].append(selected)

    scope = config["scope"]
    configured_start = iso_time(scope["start"], "event_config.scope.start")
    configured_end = iso_time(scope["end"], "event_config.scope.end")
    sessions = scope.get("session_filter")
    for instrument in scope["instruments"]:
        instrument_keys = sorted(key for key in by_key if key[0] == instrument)
        if not instrument_keys:
            raise CoverageInsufficientError(
                "selected scope is missing persisted FeatureResults for instrument",
                details={"instrument_id": instrument},
            )
        if sessions is not None:
            for session in sessions:
                matching = [key for key in instrument_keys if key[1] == session]
                if not matching:
                    raise CoverageInsufficientError(
                        "selected scope is missing a configured session",
                        details={"instrument_id": instrument, "session_id": session},
                    )
                for key in matching:
                    selected_items = {item.item_id for item in by_key[key]}
                    missing = set(item_ids) - selected_items
                    if missing:
                        raise CoverageInsufficientError(
                            "configured session is missing selected items",
                            details={
                                "instrument_id": key[0],
                                "session_id": key[1],
                                "item_ids": sorted(missing),
                            },
                        )
                    windows = [_scope_window(item.result)[2:] for item in by_key[key]]
                    common_start = max(window[0] for window in windows)
                    common_end = min(window[1] for window in windows)
                    if common_start >= common_end:
                        raise CoverageInsufficientError(
                            "selected items have no common temporal coverage",
                            details={"instrument_id": key[0], "session_id": key[1]},
                        )
                    session_start = scope.get("session_starts", {}).get(key[1])
                    if session_start is not None:
                        parsed_session_start = iso_time(
                            session_start,
                            f"event_config.scope.session_starts.{key[1]}",
                        )
                        if not common_start <= parsed_session_start < common_end:
                            raise CoverageInsufficientError(
                                "selected session does not cover its declared start",
                                details={"instrument_id": key[0], "session_id": key[1]},
                            )
                    if (
                        len(scope["instruments"]) == 1
                        and len(sessions) == 1
                        and (
                            configured_start < common_start
                            or configured_end > common_end
                        )
                    ):
                        raise CoverageInsufficientError(
                            "selected scope is only partially covered",
                            details={
                                "instrument_id": key[0],
                                "session_id": key[1],
                                "configured_start": scope["start"],
                                "configured_end": scope["end"],
                                "covered_start": common_start.isoformat(),
                                "covered_end": common_end.isoformat(),
                            },
                        )
        else:
            for key in instrument_keys:
                selected_items = {item.item_id for item in by_key[key]}
                missing = set(item_ids) - selected_items
                if missing:
                    raise CoverageInsufficientError(
                        "selected partition is missing configured items",
                        details={
                            "instrument_id": key[0],
                            "session_id": key[1],
                            "item_ids": sorted(missing),
                        },
                    )
            for item_id in item_ids:
                windows = [
                    _scope_window(item.result)[2:]
                    for selected in inputs.results
                    if selected.item_id == item_id
                    for item in [selected]
                    if _scope_window(item.result)[0] == instrument
                ]
                if not windows:
                    raise CoverageInsufficientError(
                        "selected instrument is missing an item",
                        details={"instrument_id": instrument, "item_id": item_id},
                    )
                covered_start = min(window[0] for window in windows)
                covered_end = max(window[1] for window in windows)
                if covered_start > configured_start or covered_end < configured_end:
                    raise CoverageInsufficientError(
                        "requested event scope is not fully covered",
                        details={
                            "instrument_id": instrument,
                            "item_id": item_id,
                            "configured_start": scope["start"],
                            "configured_end": scope["end"],
                            "covered_start": covered_start.isoformat(),
                            "covered_end": covered_end.isoformat(),
                        },
                    )


def prepare_event_run(registry: Registry, document: Mapping[str, Any]) -> dict[str, Any]:
    """Perform full preflight and freeze exact inputs without registering or executing."""
    normalized = resolve_event_run_request(document)
    config = normalized["event_config"]
    _verify_split_ref(config["split_ref"])
    try:
        inputs = load_registry_inputs(
            registry,
            feature_set_ref=config["feature_set_ref"],
            input_run_refs=config["input_run_refs"],
            items=config["items"],
            split_ref=config["split_ref"],
            scope=config["scope"],
        )
    except DetectorConfigError as exc:
        if "selected FeatureResult is missing" in str(exc):
            raise CoverageInsufficientError(
                "selected scope is missing persisted FeatureResults for a configured "
                "instrument/session partition",
            ) from exc
        raise
    inputs = _validate_input_health(inputs)
    _validate_complete_coverage(config, inputs)
    groups = _group_inputs(config, inputs)
    _validate_split_coverage(config, groups)
    _verify_execution_binding(normalized, inputs, registry)
    code_revision, _, _ = _runtime_snapshot()
    envelope = event_execution_envelope(
        config, inputs, code_revision=code_revision,
    )
    request_hash = canonical_hash({
        "request": normalized,
        "code_revision": code_revision,
    })
    source_refs = sorted({str(item.result.get("source_ref")) for item in inputs.results})
    coverage = [
        {
            "instrument_id": group["instrument_id"],
            "trade_date": group["trade_date"],
            "session_id": group["session_id"],
            "start": group["start"].isoformat(),
            "end": group["end"].isoformat(),
            "items": [item.item_id for item in group["results"]],
        }
        for group in groups
    ]
    return {
        "schema_version": "prepared_event_run_v1",
        "request": normalized,
        "config": config,
        "inputs": inputs,
        "frozen_inputs": freeze_detector_inputs(inputs),
        "identity": envelope["logical_identity"],
        "identity_hash": envelope["logical_identity_hash"],
        "execution_identity": envelope["execution_identity"],
        "execution_identity_hash": envelope["execution_identity_hash"],
        "config_hash": event_config_hash(config),
        "request_hash": request_hash,
        "input_hashes": envelope["input_hashes"],
        "code_revision": code_revision,
        "run_id": envelope["run_id"],
        "stage_run_id": envelope["stage_run_id"],
        "source_refs": source_refs,
        "coverage": coverage,
    }


def validate_event_run(registry: Registry, document: Mapping[str, Any]) -> dict[str, Any]:
    prepared = prepare_event_run(registry, document)
    return {
        "schema_version": "event_validation_v1",
        "valid": True,
        "run_id": prepared["run_id"],
        "stage_run_id": prepared["stage_run_id"],
        "task_kind": "event",
        "config_hash": prepared["config_hash"],
        "identity_hash": prepared["identity_hash"],
        "execution_identity_hash": prepared["execution_identity_hash"],
        "code_revision": prepared["code_revision"],
        "request_hash": prepared["request_hash"],
        "feature_set_ref": prepared["inputs"].feature_set_ref,
        "selected_items": list(prepared["inputs"].selected_items),
        "unselected_items": list(prepared["inputs"].unselected_items),
        "source_refs": prepared["source_refs"],
        "coverage": prepared["coverage"],
        "partition_count": len(prepared["coverage"]),
        "input_result_count": len(prepared["inputs"].results),
        "quality_flags": list(prepared["inputs"].quality_flags),
        "runtime_options": prepared["request"]["runtime_options"],
    }


def submit_event_run(registry: Registry, document: Mapping[str, Any]) -> dict[str, Any]:
    """Register one prepared event Run without executing or enqueueing it."""
    prepared = prepare_event_run(registry, document)
    request = prepared["request"]
    namespace = f"event:{request['created_by']['kind']}:{request['created_by']['id']}"
    execution = {
        "schema_version": EVENT_EXECUTION_SCHEMA,
        "task_kind": "event",
        "request_namespace": namespace,
        "request_key": request["request_key"],
        "request_hash": prepared["request_hash"],
        "request": request,
        "runtime_options": request["runtime_options"],
        "frozen_inputs": prepared["frozen_inputs"],
        "identity": prepared["identity"],
        "identity_hash": prepared["identity_hash"],
        "execution_identity": prepared["execution_identity"],
        "execution_identity_hash": prepared["execution_identity_hash"],
        "code_revision": prepared["code_revision"],
        "config_hash": prepared["config_hash"],
        "source_refs": prepared["source_refs"],
    }
    registration = registry.register_detector_run(
        run_id=prepared["run_id"],
        task_kind="event",
        request_namespace=namespace,
        request_key=request["request_key"],
        request_hash=prepared["request_hash"],
        config=prepared["config"],
        config_hash=prepared["config_hash"],
        data_snapshot_id=canonical_hash(prepared["input_hashes"]),
        split_id=prepared["config"]["split_ref"]["split_id"],
        as_of_cutoff=prepared["config"]["scope"]["end"],
        code_revision=prepared["code_revision"],
        graph={
            "schema_version": "event_engine_graph_v1",
            "task_kind": "event",
            "stage": "research_step_6",
            "stage_version": "event_engine_v1",
            "identity_hash": prepared["identity_hash"],
            "execution_identity_hash": prepared["execution_identity_hash"],
        },
        execution=execution,
    )
    if registration["outcome"] in {"idempotency_conflict", "identity_conflict", "task_kind_conflict"}:
        raise IdempotencyConflictError(
            "event request key or deterministic identity conflicts with an existing Run",
            details={
                "outcome": registration["outcome"],
                "run_id": registration["run_id"],
            },
        )
    result = get_event_run(registry, registration["run_id"])
    result["reused"] = registration["outcome"] in {
        "existing_request", "bound_existing",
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
        StageStatus.SUCCEEDED.value, StageStatus.CACHED.value,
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


def get_event_run(
    registry: Registry,
    run_id: str,
    *,
    verify_artifacts: bool = True,
) -> dict[str, Any]:
    run = registry.get_run(run_id)
    if run is None:
        raise UnknownReferenceError(f"unknown Run: {run_id}", details={"run_id": run_id})
    if registry.get_run_task_kind(run_id) != "event":
        raise ResearchValidationError(f"Run is not an event task: {run_id}")
    execution = run.get("execution") or {}
    prepared = execution.get("schema_version") == EVENT_EXECUTION_SCHEMA
    graph = run.get("graph") or {}
    configured_items = run.get("config", {}).get("items", [])
    configured_item_ids = [
        str(item["item_id"]) for item in configured_items
        if isinstance(item, Mapping) and "item_id" in item
    ]
    stages = [
        stage for stage in registry.get_run_stages(run_id)
        if stage.get("stage_name") == "research_step_6"
    ]
    stage = stages[-1] if stages else None
    dispatch = registry.get_research_dispatch(run_id)
    status = _status_for(run, stage, dispatch)
    if status == "COMPLETE" and verify_artifacts:
        try:
            healthy = _existing_complete_run(
                registry,
                _detector_store(registry),
                run_id,
                str(run.get("config_hash")),
                code_revision=run.get("code_revision"),
            )
        except Exception as exc:
            raise ArtifactInvalidError(
                "completed Event Run artifacts failed health verification",
                details={"run_id": run_id, "reason": str(exc)},
            ) from exc
        if healthy is None:
            raise ArtifactInvalidError(
                "completed Event Run has no healthy published stage",
                details={"run_id": run_id},
            )
        if run.get("status") != "COMPLETE":
            registry.finish_run(run_id, "COMPLETE")
            run = registry.get_run(run_id) or run
    artifacts = stage.get("artifacts", {}) if stage else {}
    metrics = stage.get("metrics", {}) if stage else {}
    progress = {}
    for key in ("scores", "triggers", "episodes", "groups"):
        if key in metrics:
            progress[key] = metrics[key]
    checkpoint_progress = {}
    checkpoint_last_progress = None
    checkpoint_path = _checkpoint_path(_detector_store(registry), run_id)
    if checkpoint_path.is_file() and not progress:
        try:
            checkpoint = json.loads(checkpoint_path.read_text(encoding="utf-8"))
        except (OSError, json.JSONDecodeError):
            checkpoint = {}
        candidate = checkpoint.get("progress")
        if isinstance(candidate, Mapping):
            checkpoint_progress = dict(candidate)
            checkpoint_last_progress = candidate.get("updated_at")
            for key in ("scores", "triggers", "episodes"):
                if key in candidate:
                    progress[key] = candidate[key]
            if candidate.get("total_groups"):
                progress["groups"] = candidate.get("completed_groups", 0)
                progress["total_groups"] = candidate["total_groups"]
    return {
        "schema_version": EVENT_RUN_STATUS_SCHEMA,
        "task_kind": "event",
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
        "config_hash": execution.get("config_hash") or run.get("config_hash"),
        "identity_hash": execution.get("identity_hash") or graph.get("identity_hash"),
        "execution_identity_hash": (
            execution.get("execution_identity_hash")
            or graph.get("execution_identity_hash")
        ),
        "code_revision": run.get("code_revision"),
        "feature_set_ref": (
            execution.get("request", {}).get("event_config", {}).get("feature_set_ref")
            or run.get("config", {}).get("feature_set_ref")
        ),
        "selected_items": execution.get("frozen_inputs", {}).get(
            "selected_items", configured_item_ids
        ),
        "source_refs": execution.get("source_refs", []),
        "progress": progress,
        "checkpoint_progress": checkpoint_progress,
        "checkpoint_ref": artifacts.get("checkpoint"),
        "artifacts": artifacts,
        "error": (
            dispatch.get("error") if dispatch and dispatch.get("error")
            else stage.get("error") if stage else None
        ),
        "registered_at": run.get("created_at"),
        "started_at": stage.get("started_at") if stage else None,
        "finished_at": stage.get("finished_at") if stage else None,
        "last_progress_at": checkpoint_last_progress or (
            dispatch.get("updated_at") if dispatch
            else stage.get("finished_at") or stage.get("started_at")
            if stage else run.get("updated_at")
        ),
    }


def list_event_runs(
    registry: Registry,
    *,
    offset: int = 0,
    limit: int = 50,
) -> dict[str, Any]:
    run_ids, truncated = registry.list_task_runs(
        task_kind="event", offset=offset, limit=limit,
    )
    return {
        "schema_version": "event_run_list_v1",
        "items": [
            get_event_run(registry, run_id, verify_artifacts=False)
            for run_id in run_ids
        ],
        "offset": offset,
        "next_offset": offset + len(run_ids) if truncated else None,
        "truncated": truncated,
    }


def execute_event_run(
    registry: Registry,
    run_id: str,
    *,
    fault_hook=None,
) -> dict[str, Any]:
    """Worker entrypoint for one already registered and explicitly queued event Run."""
    if _EVENT_RUN_ID.fullmatch(run_id) is None:
        raise ResearchValidationError("event run_id does not match the frozen identity format")
    run = registry.get_run(run_id)
    if run is None:
        raise UnknownReferenceError(f"unknown event Run: {run_id}")
    if registry.get_run_task_kind(run_id) != "event":
        raise ResearchValidationError("typed dispatch routed a non-event Run to the event executor")
    try:
        existing = _existing_complete_run(
            registry,
            _detector_store(registry),
            run_id,
            str(run.get("config_hash")),
            code_revision=run.get("code_revision"),
        )
        if existing is not None:
            if run.get("status") != "COMPLETE":
                registry.finish_run(run_id, "COMPLETE")
            return existing
        execution = run.get("execution") or {}
        if execution.get("schema_version") != EVENT_EXECUTION_SCHEMA:
            raise ResearchValidationError("event Run has no frozen execution context")
        options = execution.get("runtime_options") or {}
        return run_event_detector(
            registry,
            run["config"],
            prepared_inputs=execution["frozen_inputs"],
            expected_run_id=run_id,
            score_batch_rows=options["score_batch_rows"],
            code_revision=run.get("code_revision") or execution.get("code_revision")
            or "event_engine_v1",
            fault_hook=fault_hook,
        )
    except Exception:
        current = registry.get_run(run_id)
        if current is not None and current.get("status") != "FAILED":
            registry.finish_run(run_id, "FAILED")
        raise
