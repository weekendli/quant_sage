"""Prepared and typed owner execution for falsification_validation_v1 Runs."""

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
    local_file_path,
    require_object,
    required_text,
)
from .errors import (
    ArtifactInvalidError,
    IdempotencyConflictError,
    ResearchValidationError,
    UnknownReferenceError,
)
from .falsification import (
    STAGE_NAME,
    STAGE_VERSION,
    FalsificationHoldoutError,
    FalsificationInputBindings,
    _runtime_code_revision,
    _store,
    prepare_falsification_inputs,
    write_falsification_bundle,
)

FALSIFICATION_RUN_REQUEST_SCHEMA = "falsification_run_request_v1"
FALSIFICATION_EXECUTION_SCHEMA = "falsification_execution_v1"
FALSIFICATION_RUN_STATUS_SCHEMA = "falsification_run_status_v1"
FALSIFICATION_RUN_LIST_SCHEMA = "falsification_run_list_v1"

_RUN_ID = re.compile(r"^run_falsification_[0-9a-f]{32}$")
_REQUEST_KEY = re.compile(r"^[A-Za-z0-9][A-Za-z0-9_.:-]{0,127}$")
_ACTOR_KINDS = {"human", "agent"}
_ARTIFACT_ALIASES = (
    "registry",
    "reports",
    "tests",
    "evidence",
    "holdout_ledger",
    "quality",
    "manifest",
)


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


def resolve_falsification_run_request(
    document: Mapping[str, Any],
) -> dict[str, Any]:
    request = require_object(
        document,
        required={"schema_version", "request_key", "created_by"},
        optional={"falsification_config", "config_ref"},
        path="falsification_run_request",
    )
    if request["schema_version"] != FALSIFICATION_RUN_REQUEST_SCHEMA:
        raise ResearchValidationError(
            "falsification_run_request.schema_version must be "
            f"{FALSIFICATION_RUN_REQUEST_SCHEMA}"
        )
    has_inline = "falsification_config" in request
    has_ref = "config_ref" in request
    if has_inline == has_ref:
        raise ResearchValidationError(
            "falsification_run_request must contain exactly one of "
            "falsification_config or config_ref"
        )
    raw_config = (
        request["falsification_config"]
        if has_inline
        else _read_config_ref(request["config_ref"])
    )
    if not isinstance(raw_config, Mapping):
        raise ResearchValidationError("falsification_config must be an object")
    normalized: dict[str, Any] = {
        "schema_version": FALSIFICATION_RUN_REQUEST_SCHEMA,
        "falsification_config": dict(raw_config),
        "request_key": _strict_request_key(request["request_key"]),
        "created_by": _actor(request["created_by"]),
    }
    if has_ref:
        normalized["config_ref"] = dict(request["config_ref"])
    return normalized


def _identity(
    *,
    config_hash: str,
    input_hashes: Mapping[str, str],
    code_revision: str,
) -> dict[str, Any]:
    identity_hash = canonical_hash({
        "config_hash": config_hash,
        "input_hashes": dict(input_hashes),
        "code_revision": code_revision,
    })
    suffix = identity_hash.removeprefix("sha256:")[:32]
    return {
        "schema_version": "falsification_run_identity_v1",
        "run_id": f"run_falsification_{suffix}",
        "stage_run_id": f"stage_falsification_{suffix}",
        "identity_hash": identity_hash,
        "input_hashes": dict(input_hashes),
    }


def _partition(config: Mapping[str, Any]) -> dict[str, str]:
    return {
        "search_family_id": str(config["search_family_id"]),
        "split_id": str(config["split_ref"]["split_id"]),
    }


def prepare_falsification_run(
    registry: Registry,
    document: Mapping[str, Any],
) -> dict[str, Any]:
    """Resolve and freeze all inputs without registering or executing a Run."""
    del registry
    normalized = resolve_falsification_run_request(document)
    bindings = prepare_falsification_inputs(
        normalized["falsification_config"]
    )
    resolved = bindings.resolved
    normalized["falsification_config"] = resolved.config
    code_revision = _runtime_code_revision()
    identity = _identity(
        config_hash=resolved.config_hash,
        input_hashes=bindings.input_hashes,
        code_revision=code_revision,
    )
    request_hash = canonical_hash({
        "request": normalized,
        "code_revision": code_revision,
        "identity_hash": identity["identity_hash"],
    })
    return {
        "schema_version": "prepared_falsification_run_v1",
        "request": normalized,
        "resolved": resolved,
        "bindings": bindings,
        "request_hash": request_hash,
        "identity": identity,
        "run_id": identity["run_id"],
        "stage_run_id": identity["stage_run_id"],
        "code_revision": code_revision,
    }


def _validation_document(
    prepared: Mapping[str, Any],
) -> dict[str, Any]:
    resolved = prepared["resolved"]
    config = resolved.config
    bindings: FalsificationInputBindings = prepared["bindings"]
    return {
        "schema_version": "falsification_validation_v1",
        "valid": True,
        "task_kind": "falsification",
        "run_id": prepared["run_id"],
        "stage_run_id": prepared["stage_run_id"],
        "request_hash": prepared["request_hash"],
        "config_hash": resolved.config_hash,
        "identity_hash": prepared["identity"]["identity_hash"],
        "code_revision": prepared["code_revision"],
        "split_id": config["split_ref"]["split_id"],
        "evaluation_mode": config["evaluation_mode"],
        "search_family_id": config["search_family_id"],
        "hypothesis_ids": [
            item.hypothesis_id for item in resolved.experiments
        ],
        "cube_run_id": bindings.cube_run_id,
        "input_artifact_ids": sorted(bindings.input_hashes),
        "holdout_used": config["evaluation_mode"] == "full",
    }


def validate_falsification_run(
    registry: Registry,
    document: Mapping[str, Any],
) -> dict[str, Any]:
    return _validation_document(
        prepare_falsification_run(registry, document)
    )


def submit_falsification_run(
    registry: Registry,
    document: Mapping[str, Any],
) -> dict[str, Any]:
    """Register one falsification Run without executing or enqueueing it."""
    prepared = prepare_falsification_run(registry, document)
    request = prepared["request"]
    resolved = prepared["resolved"]
    bindings = prepared["bindings"]
    config = resolved.config
    namespace = (
        f"falsification:{request['created_by']['kind']}:"
        f"{request['created_by']['id']}"
    )
    execution = {
        "schema_version": FALSIFICATION_EXECUTION_SCHEMA,
        "task_kind": "falsification",
        "request_namespace": namespace,
        "request_key": request["request_key"],
        "request_hash": prepared["request_hash"],
        "request": request,
        "config": config,
        "input_hashes": bindings.input_hashes,
        "input_refs": [ref.to_dict() for ref in bindings.refs],
        "identity": prepared["identity"],
        "code_revision": prepared["code_revision"],
        "cube_run_id": bindings.cube_run_id,
        "evaluation_mode": config["evaluation_mode"],
        "split_id": config["split_ref"]["split_id"],
        "search_family_id": config["search_family_id"],
        "hypothesis_ids": [
            item.hypothesis_id for item in resolved.experiments
        ],
    }
    registration = registry.register_detector_run(
        run_id=prepared["run_id"],
        task_kind="falsification",
        request_namespace=namespace,
        request_key=request["request_key"],
        request_hash=prepared["request_hash"],
        config=config,
        config_hash=resolved.config_hash,
        data_snapshot_id=canonical_hash(bindings.input_hashes),
        split_id=config["split_ref"]["split_id"],
        as_of_cutoff=config["split_policy"]["final_holdout"]["end"],
        code_revision=prepared["code_revision"],
        graph={
            "schema_version": "falsification_engine_graph_v1",
            "task_kind": "falsification",
            "stage": STAGE_NAME,
            "stage_version": STAGE_VERSION,
            "identity_hash": prepared["identity"]["identity_hash"],
            "cube_run_id": bindings.cube_run_id,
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
            "falsification request key or deterministic identity conflicts "
            "with an existing Run",
            details={
                "outcome": registration["outcome"],
                "run_id": registration["run_id"],
            },
        )
    result = get_falsification_run(registry, registration["run_id"])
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


def _verify_completed(
    registry: Registry,
    run: Mapping[str, Any],
    stage: Mapping[str, Any],
) -> dict[str, Any]:
    artifacts = {
        alias: stage.get("artifacts", {}).get(alias)
        for alias in _ARTIFACT_ALIASES
    }
    if any(value is None for value in artifacts.values()):
        raise ArtifactInvalidError(
            "completed falsification Run has an incomplete artifact bundle",
            details={"run_id": run["run_id"]},
        )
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
        result_registry = json.loads(
            artifact_path(refs["registry"].uri).read_text(encoding="utf-8")
        )
        quality = json.loads(
            artifact_path(refs["quality"].uri).read_text(encoding="utf-8")
        )
    except Exception as exc:
        raise ArtifactInvalidError(
            "completed falsification Run artifacts failed health verification",
            details={"run_id": run["run_id"], "reason": str(exc)},
        ) from exc
    if manifest.get("run_id") != run.get("run_id"):
        raise ArtifactInvalidError(
            "falsification manifest run_id disagrees with the frozen Run",
            details={"run_id": run["run_id"]},
        )
    if manifest.get("config_hash") != run.get("config_hash"):
        raise ArtifactInvalidError(
            "falsification manifest config hash disagrees with the frozen Run",
            details={"run_id": run["run_id"]},
        )
    if manifest.get("code_revision") != run.get("code_revision"):
        raise ArtifactInvalidError(
            "falsification manifest code revision disagrees with the frozen Run",
            details={"run_id": run["run_id"]},
        )
    execution = run.get("execution") or {}
    if manifest.get("input_hashes") != execution.get("input_hashes"):
        raise ArtifactInvalidError(
            "falsification manifest input hashes disagree with the frozen Run",
            details={"run_id": run["run_id"]},
        )
    if manifest.get("run_identity_hash") != (
        execution.get("identity", {}).get("identity_hash")
    ):
        raise ArtifactInvalidError(
            "falsification manifest identity disagrees with the frozen Run",
            details={"run_id": run["run_id"]},
        )
    for alias, ref in refs.items():
        if alias == "manifest":
            continue
        if manifest.get("artifacts", {}).get(alias) != ref.to_dict():
            raise ArtifactInvalidError(
                "falsification Stage artifact ref disagrees with its manifest",
                details={"run_id": run["run_id"], "artifact": alias},
            )
    if result_registry.get("config_hash") != run.get("config_hash"):
        raise ArtifactInvalidError(
            "falsification registry config hash disagrees with the frozen Run",
            details={"run_id": run["run_id"]},
        )
    return {
        "manifest": manifest,
        "registry": result_registry,
        "quality": quality,
        "artifacts": {
            alias: ref.to_dict() for alias, ref in refs.items()
        },
    }


def get_falsification_run(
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
    if registry.get_run_task_kind(run_id) != "falsification":
        raise ResearchValidationError(f"Run is not a falsification task: {run_id}")
    execution = run.get("execution") or {}
    stages = [
        stage for stage in registry.get_run_stages(run_id)
        if stage.get("stage_name") == STAGE_NAME
    ]
    stage = stages[-1] if stages else None
    dispatch = registry.get_research_dispatch(run_id)
    status = _status_for(run, stage, dispatch)
    completed = None
    if stage is not None and status == "COMPLETE" and verify_artifacts:
        completed = _verify_completed(registry, run, stage)
    config = run.get("config", {})
    metrics = stage.get("metrics", {}) if stage else {}
    progress = {
        key: metrics[key]
        for key in ("reports", "tests", "evidence", "holdout_used")
        if key in metrics
    }
    if completed is not None:
        progress = {
            "reports": completed["quality"].get("report_count", 0),
            "tests": metrics.get("tests", 0),
            "evidence": metrics.get("evidence", 0),
            "holdout_used": completed["quality"].get("holdout_used", False),
        }
    return {
        "schema_version": FALSIFICATION_RUN_STATUS_SCHEMA,
        "task_kind": "falsification",
        "run_id": run_id,
        "stage_run_id": stage.get("stage_run_id") if stage else None,
        "status": status,
        "prepared": execution.get("schema_version") == FALSIFICATION_EXECUTION_SCHEMA,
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
        "split_id": config.get("split_ref", {}).get("split_id"),
        "evaluation_mode": config.get("evaluation_mode"),
        "search_family_id": config.get("search_family_id"),
        "hypothesis_ids": [
            item.get("hypothesis_id")
            for item in config.get("experiments", [])
            if isinstance(item, Mapping)
        ],
        "cube_run_id": execution.get("cube_run_id"),
        "input_artifact_ids": sorted(execution.get("input_hashes", {})),
        "progress": progress,
        "status_counts": (
            completed["quality"].get("status_counts", {})
            if completed is not None
            else metrics.get("status_counts", {})
        ),
        "holdout_used": (
            completed["quality"].get("holdout_used")
            if completed is not None
            else execution.get("evaluation_mode") == "full"
            if status in {"RUNNING", "COMPLETE"}
            else False
        ),
        "holdout_claim": execution.get("holdout_claim"),
        "artifacts": stage.get("artifacts", {}) if stage else {},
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


def list_falsification_runs(
    registry: Registry,
    *,
    offset: int = 0,
    limit: int = 50,
) -> dict[str, Any]:
    run_ids, truncated = registry.list_task_runs(
        task_kind="falsification",
        offset=offset,
        limit=limit,
    )
    return {
        "schema_version": FALSIFICATION_RUN_LIST_SCHEMA,
        "items": [
            get_falsification_run(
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


def _frozen_identity(
    *,
    bindings: FalsificationInputBindings,
    code_revision: str,
) -> dict[str, Any]:
    return _identity(
        config_hash=bindings.resolved.config_hash,
        input_hashes=bindings.input_hashes,
        code_revision=code_revision,
    )


def execute_falsification_run(
    registry: Registry,
    run_id: str,
    *,
    fault_hook=None,
) -> dict[str, Any]:
    """Worker entrypoint for one registered and explicitly queued Run."""
    if _RUN_ID.fullmatch(run_id) is None:
        raise ResearchValidationError(
            "falsification run_id does not match the frozen identity format"
        )
    run = registry.get_run(run_id)
    if run is None:
        raise UnknownReferenceError(f"unknown falsification Run: {run_id}")
    if registry.get_run_task_kind(run_id) != "falsification":
        raise ResearchValidationError(
            "typed dispatch routed a non-falsification Run to the "
            "falsification executor"
        )
    execution = run.get("execution") or {}
    if execution.get("schema_version") != FALSIFICATION_EXECUTION_SCHEMA:
        raise ResearchValidationError(
            "falsification Run has no frozen execution context"
        )
    stages = [
        stage for stage in registry.get_run_stages(run_id)
        if stage.get("stage_name") == STAGE_NAME
    ]
    stage = stages[-1] if stages else None
    if stage is not None and stage.get("status") in {
        StageStatus.SUCCEEDED.value,
        StageStatus.CACHED.value,
    }:
        cached = _verify_completed(registry, run, stage)
        if run.get("status") != "COMPLETE":
            registry.finish_run(run_id, "COMPLETE")
        return {
            "schema_version": "falsification_run_result_v1",
            "status": "COMPLETE",
            "cached": True,
            "run_id": run_id,
            "stage_run_id": stage["stage_run_id"],
            "registry": cached["registry"],
            "quality": cached["quality"],
            "artifacts": cached["artifacts"],
        }

    code_revision = (
        run.get("code_revision")
        or execution.get("code_revision")
        or _runtime_code_revision()
    )
    if execution.get("evaluation_mode") == "full":
        claim = registry.claim_falsification_holdout(
            run_id,
            split_id=required_text(
                execution.get("split_id"),
                "execution.split_id",
            ),
            hypothesis_ids=execution.get("hypothesis_ids", []),
        )
        if claim["outcome"] == "already_used":
            raise FalsificationHoldoutError(
                "final holdout was already claimed by another candidate Run",
                details={"conflicts": claim["conflicts"]},
            )
    bindings = prepare_falsification_inputs(run["config"])
    if bindings.resolved.config_hash != run.get("config_hash"):
        raise ResearchValidationError(
            "frozen falsification configuration hash changed"
        )
    identity = _frozen_identity(
        bindings=bindings,
        code_revision=code_revision,
    )
    if identity["run_id"] != run_id:
        raise ResearchValidationError(
            "frozen falsification input identity no longer matches the Run",
            details={
                "expected_run_id": run_id,
                "derived_run_id": identity["run_id"],
            },
        )
    if execution.get("input_hashes") != identity["input_hashes"]:
        raise ResearchValidationError(
            "frozen falsification input hashes changed"
        )
    if execution.get("config", {}).get("split_ref") != (
        bindings.resolved.config.get("split_ref")
    ):
        raise ResearchValidationError(
            "frozen falsification split identity changed"
        )

    store = _store(registry.path.parent / "artifacts")
    partition = _partition(run["config"])
    stage = registry.ensure_stage_run(
        run_id=run_id,
        stage_name=STAGE_NAME,
        stage_version=STAGE_VERSION,
        partition=partition,
        stage_run_id=str(execution["identity"]["stage_run_id"]),
        cache_key=identity["identity_hash"],
        config_hash=bindings.resolved.config_hash,
        code_revision=code_revision,
    )
    if stage["status"] in {
        StageStatus.SUCCEEDED.value,
        StageStatus.CACHED.value,
    }:
        cached = _verify_completed(registry, run, stage)
        registry.finish_run(run_id, "COMPLETE")
        return {
            "schema_version": "falsification_run_result_v1",
            "status": "COMPLETE",
            "cached": True,
            "run_id": run_id,
            "stage_run_id": stage["stage_run_id"],
            "registry": cached["registry"],
            "quality": cached["quality"],
            "artifacts": cached["artifacts"],
        }

    inputs = {
        ref.artifact_id: ref for ref in bindings.refs
    }
    started = time.perf_counter()
    registry.set_stage_running(
        stage["stage_run_id"],
        cache_key=identity["identity_hash"],
        config_hash=bindings.resolved.config_hash,
        code_revision=code_revision,
        inputs=inputs,
    )
    try:
        result = write_falsification_bundle(
            run["config"],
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
        quality = result["quality"]
        elapsed_ms = round((time.perf_counter() - started) * 1000, 3)
        registry.set_stage_complete(
            stage["stage_run_id"],
            StageStatus.SUCCEEDED,
            artifacts=refs,
            metrics={
                "reports": quality["report_count"],
                "tests": refs["tests"].row_count or 0,
                "evidence": refs["evidence"].row_count or 0,
                "holdout_used": quality["holdout_used"],
                "status_counts": quality["status_counts"],
                "elapsed_ms": elapsed_ms,
            },
            warnings=tuple(quality["quality_flags"]),
            duration_ms=elapsed_ms,
        )
        registry.finish_run(run_id, "COMPLETE")
        return {
            **result,
            "stage_run_id": stage["stage_run_id"],
            "status": "COMPLETE",
        }
    except Exception as exc:
        current = registry.get_stage_run_by_id(stage["stage_run_id"])
        if current is not None and current["status"] == StageStatus.RUNNING.value:
            registry.set_stage_failed(
                stage["stage_run_id"],
                error={
                    "code": getattr(
                        exc, "code", "FALSIFICATION_EXECUTION_FAILED"
                    ),
                    "type": type(exc).__name__,
                    "message": str(exc),
                },
                duration_ms=round(
                    (time.perf_counter() - started) * 1000,
                    3,
                ),
            )
        registry.finish_run(run_id, "FAILED")
        raise
