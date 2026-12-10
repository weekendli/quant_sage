"""Causal, recoverable runtime for the confirmed composite-event engine."""

from __future__ import annotations

import fcntl
import hashlib
import json
import os
import time
from collections import Counter, defaultdict
from collections.abc import Callable, Iterable, Iterator, Mapping, Sequence
from contextlib import contextmanager
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from pathlib import Path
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
    ArtifactRef,
    ResourceBudget,
    RunContext,
    StageResult,
    StageStatus,
)
from quantsage_discovery.core.utils import canonical_json
from quantsage_discovery.research.catalog import FeatureCatalog

from .common import (
    DetectorInput,
    SelectedResult,
    canonical_hash,
    freeze_detector_inputs,
    iso_time,
    iter_audit_quality_events,
    normalize_duration,
    required_text,
    restore_detector_inputs,
    time_text,
    validate_result_artifacts,
)
from .composite_schemas import (
    COMPOSITE_CHECKPOINT_SCHEMA_VERSION,
    COMPOSITE_DECISION_SCHEMA,
    COMPOSITE_DECISION_SCHEMA_VERSION,
    COMPOSITE_EPISODE_SCHEMA,
    COMPOSITE_EPISODE_SCHEMA_VERSION,
    COMPOSITE_EVIDENCE_SCHEMA,
    COMPOSITE_EVIDENCE_SCHEMA_VERSION,
    COMPOSITE_MANIFEST_SCHEMA_VERSION,
    COMPOSITE_QUALITY_SCHEMA_VERSION,
    COMPOSITE_TABLE_SCHEMAS,
    COMPOSITE_TRIGGER_SCHEMA,
    COMPOSITE_TRIGGER_SCHEMA_VERSION,
)
from .composites import (
    BaseEventEvidence,
    BaseEvidenceSnapshot,
    CompositeCheckpointError,
    CompositeConfigError,
    CompositeObservation,
    CompositeProcessor,
    InputSignal,
    ResolvedCompositeConfig,
    Step7Asof,
    resolve_composite_config_and_rules,
)
from .composites import (
    canonical_hash as composite_hash,
)
from .events import _AuditFeed, _ValueFeed
from .runtime import _detector_store

STAGE_NAME = "research_step_6_composite"
STAGE_VERSION = "composite_engine_v1"


def _source_code_revision() -> str:
    root = Path(__file__).resolve().parent
    digest = hashlib.sha256()
    for name in ("common.py", "events.py", "composites.py", "composite_schemas.py",
                 "composite_runtime.py"):
        path = root / name
        digest.update(name.encode())
        digest.update(b"\0")
        digest.update(path.read_bytes())
        digest.update(b"\0")
    return f"composite_engine_v1+source:{digest.hexdigest()[:16]}"


CODE_REVISION = _source_code_revision()
COMPOSITE_RUN_REQUEST_SCHEMA = "composite_frozen_inputs_v1"
COMPOSITE_RUN_RESULT_SCHEMA = "composite_run_result_v1"


class CompositeDependencyError(CompositeConfigError):
    code = "COMPOSITE_DEPENDENCY_NOT_READY"


class CompositeResourceError(CompositeConfigError):
    code = "COMPOSITE_RESOURCE_BUDGET_EXCEEDED"


def _json_validator(expected: str):
    def validate(path: Path) -> None:
        try:
            document = json.loads(path.read_text(encoding="utf-8"))
        except (OSError, json.JSONDecodeError) as exc:
            raise ArtifactValidationError(f"invalid composite JSON artifact: {exc}") from exc
        if not isinstance(document, dict) or document.get("schema_version") != expected:
            raise ArtifactValidationError(f"composite JSON artifact must be {expected}")

    return validate


def _parquet_validator(schema: pa.Schema):
    def validate(path: Path) -> None:
        try:
            actual = pq.read_schema(path)
        except Exception as exc:
            raise ArtifactValidationError(f"cannot read composite Parquet: {exc}") from exc
        if not actual.equals(schema, check_metadata=False):
            raise ArtifactValidationError("composite Parquet schema does not match its contract")

    return validate


def _composite_store(registry: Registry) -> ArtifactStore:
    store = ArtifactStore(registry.path.parent / "artifacts")
    for alias, schema_version, schema in (
        ("composite_decision_table", COMPOSITE_DECISION_SCHEMA_VERSION,
         COMPOSITE_DECISION_SCHEMA),
        ("composite_trigger_table", COMPOSITE_TRIGGER_SCHEMA_VERSION,
         COMPOSITE_TRIGGER_SCHEMA),
        ("composite_episode_table", COMPOSITE_EPISODE_SCHEMA_VERSION,
         COMPOSITE_EPISODE_SCHEMA),
        ("composite_evidence_table", COMPOSITE_EVIDENCE_SCHEMA_VERSION,
         COMPOSITE_EVIDENCE_SCHEMA),
    ):
        store.register_validator(alias, schema_version, _parquet_validator(schema))
    for artifact_type, schema_version in (
        ("composite_manifest", COMPOSITE_MANIFEST_SCHEMA_VERSION),
        ("composite_quality_report", COMPOSITE_QUALITY_SCHEMA_VERSION),
        ("composite_checkpoint", COMPOSITE_CHECKPOINT_SCHEMA_VERSION),
    ):
        store.register_validator(
            artifact_type, schema_version, _json_validator(schema_version),
        )
    return store


@dataclass(frozen=True)
class FrozenBaseDetector:
    run_id: str
    stage_run_id: str
    manifest_ref: ArtifactRef
    score_ref: ArtifactRef
    trigger_ref: ArtifactRef
    episode_ref: ArtifactRef
    config_hash: str
    identity_hash: str
    config: dict[str, Any]
    input_result_ids: tuple[str, ...]

    @property
    def item_ids(self) -> tuple[str, ...]:
        return tuple(
            str(item["item_id"])
            for item in self.config.get("items", [])
            if isinstance(item, Mapping) and isinstance(item.get("item_id"), str)
        )

    def to_dict(self) -> dict[str, Any]:
        return {
            "run_id": self.run_id,
            "stage_run_id": self.stage_run_id,
            "manifest_ref": self.manifest_ref.to_dict(),
            "score_ref": self.score_ref.to_dict(),
            "trigger_ref": self.trigger_ref.to_dict(),
            "episode_ref": self.episode_ref.to_dict(),
            "config_hash": self.config_hash,
            "identity_hash": self.identity_hash,
            "config": self.config,
            "input_result_ids": list(self.input_result_ids),
        }


@dataclass(frozen=True)
class FrozenStep7:
    run_id: str
    stage_run_id: str
    manifest_ref: ArtifactRef
    state_ref: ArtifactRef
    identity_hash: str

    def to_dict(self) -> dict[str, Any]:
        return {
            "run_id": self.run_id,
            "stage_run_id": self.stage_run_id,
            "manifest_ref": self.manifest_ref.to_dict(),
            "state_ref": self.state_ref.to_dict(),
            "identity_hash": self.identity_hash,
        }


@dataclass(frozen=True)
class FrozenCompositeInputs:
    resolved: ResolvedCompositeConfig
    compiled: Any
    raw_inputs: DetectorInput
    base_detectors: tuple[FrozenBaseDetector, ...]
    step7_inputs: tuple[FrozenStep7, ...]
    base_identity_hash: str
    artifact_identity_hash: str
    input_hashes: dict[str, str]

    @property
    def config(self) -> dict[str, Any]:
        return self.resolved.config

    def to_dict(self) -> dict[str, Any]:
        return {
            "schema_version": COMPOSITE_RUN_REQUEST_SCHEMA,
            "config": self.config,
            "raw_inputs": freeze_detector_inputs(self.raw_inputs),
            "base_detectors": [item.to_dict() for item in self.base_detectors],
            "step7_inputs": [item.to_dict() for item in self.step7_inputs],
            "base_identity_hash": self.base_identity_hash,
            "artifact_identity_hash": self.artifact_identity_hash,
            "input_hashes": self.input_hashes,
        }


def _load_raw_inputs(
    registry: Registry,
    resolved: ResolvedCompositeConfig,
    compiled: Any,
) -> DetectorInput:
    config = resolved.config
    catalog = FeatureCatalog(registry)
    feature_set = catalog.get_feature_set(config["feature_set_ref"])
    if feature_set.get("status") != "frozen":
        raise CompositeDependencyError("feature_set_ref must identify a frozen FeatureSet")
    resolved_items = {
        item["item_id"]: item
        for item in feature_set.get("resolved_items", [])
        if isinstance(item, Mapping) and isinstance(item.get("item_id"), str)
    }
    required = list(compiled.required_inputs)
    unknown = sorted(set(required) - set(resolved_items))
    if unknown:
        raise CompositeDependencyError(
            f"required raw items are absent from the FeatureSet: {unknown}"
        )
    linked_results = []
    for run_id in config["feature_run_refs"]:
        if registry.get_run(run_id) is None:
            raise CompositeDependencyError(f"Feature Run is missing: {run_id}")
        for link in registry.list_run_result_links(run_id):
            result = link.get("result")
            if isinstance(result, Mapping):
                linked_results.append(dict(result))
    scope = config["scope"]
    configured_start = iso_time(scope["start"], "scope.start")
    configured_end = iso_time(scope["end"], "scope.end")

    def selected(item_id: str) -> list[SelectedResult]:
        item = resolved_items[item_id]
        outputs = item.get("outputs")
        if not isinstance(outputs, list) or not outputs:
            raise CompositeDependencyError(f"selected item {item_id} has no outputs")
        output_name = config["item_outputs"].get(item_id)
        if len(outputs) == 1:
            output = dict(outputs[0])
            if output_name is not None and output_name not in {
                output.get("output_id"), output.get("output_name"),
            }:
                raise CompositeDependencyError(
                    f"configured output does not exist for item {item_id}"
                )
        else:
            if output_name is None:
                raise CompositeDependencyError(
                    f"multi-output item {item_id} requires item_outputs"
                )
            matches = [
                dict(candidate) for candidate in outputs
                if output_name in {
                    candidate.get("output_id"), candidate.get("output_name"),
                }
            ]
            if len(matches) != 1:
                raise CompositeDependencyError(
                    f"output must identify exactly one output for item {item_id}"
                )
            output = matches[0]
        feature_ref = required_text(output.get("feature_ref"), f"{item_id}.feature_ref")
        definition_hash = required_text(
            output.get("definition_hash"), f"{item_id}.definition_hash",
        )
        feature = catalog.get_feature(feature_ref)
        if (
            feature.get("definition_hash") != definition_hash
            or feature.get("status") != "ready"
            or feature.get("step") not in {3, 4, 5}
        ):
            raise CompositeDependencyError(f"selected Feature is not executable: {feature_ref}")
        matches = []
        scope_keys = {}
        for result in linked_results:
            if result.get("feature_ref") != feature_ref:
                continue
            result_scope = result.get("scope")
            if not isinstance(result_scope, Mapping):
                continue
            instrument_id = str(result_scope.get("instrument_id"))
            if instrument_id not in scope["instruments"]:
                continue
            session_id = str(result_scope.get("session_id"))
            if scope.get("session_filter") is not None and session_id not in scope["session_filter"]:
                continue
            start = iso_time(result_scope["start"], "result.scope.start")
            end = iso_time(result_scope["end"], "result.scope.end")
            if max(start, configured_start) >= min(end, configured_end):
                continue
            scope_key = canonical_json(result_scope)
            previous = scope_keys.get(scope_key)
            if previous is not None and previous["result_id"] != result["result_id"]:
                raise CompositeDependencyError(
                    f"conflicting persisted results exist for item {item_id}"
                )
            scope_keys[scope_key] = result
        for result in scope_keys.values():
            health = result.get("health_checks") or []
            latest = health[-1].get("status") if health else None
            if latest in {"missing", "invalid"}:
                raise CompositeDependencyError(
                    f"selected FeatureResult is unhealthy for item {item_id}: {latest}"
                )
            (
                value_ref,
                audit_ref,
                value_hash,
                audit_hash,
                audit_known,
                n_total,
                n_valid,
                flags,
            ) = validate_result_artifacts(result)
            matches.append(SelectedResult(
                item_id=item_id,
                output_name=str(
                    output_name or output.get("output_name") or output.get("output_id")
                ),
                feature_ref=feature_ref,
                definition_hash=definition_hash,
                feature=dict(feature),
                result=dict(result),
                value_ref=value_ref,
                audit_ref=audit_ref,
                value_hash=value_hash,
                audit_hash=audit_hash,
                audit_schema=audit_ref.schema_version,
                audit_has_available_time=audit_known,
                n_total=n_total,
                n_valid=n_valid,
                quality_flags=flags,
            ))
        return matches

    results: list[SelectedResult] = []
    for item_id in required:
        matches = selected(item_id)
        if not matches:
            raise CompositeDependencyError(
                f"selected FeatureResult is missing for required item {item_id}"
            )
        results.extend(matches)
    available_optional = []
    for item_id in compiled.optional_context:
        if item_id in required:
            continue
        matches = selected(item_id) if item_id in resolved_items else []
        if matches:
            results.extend(matches)
            available_optional.append(item_id)
    selected_items = tuple(sorted((*required, *available_optional)))
    chosen = tuple(results)
    audit_known = all(item.audit_has_available_time for item in chosen)
    flags = {flag for item in chosen for flag in item.quality_flags}
    if not audit_known:
        flags.update({
            "research_only", "availability_unverified", "event_time_assumed_replay",
        })
    return DetectorInput(
        feature_set_ref=config["feature_set_ref"],
        feature_set_hash=required_text(feature_set.get("config_hash"), "FeatureSet.config_hash"),
        split_ref=dict(config["split_ref"]),
        results=chosen,
        selected_items=selected_items,
        unselected_items=tuple(sorted(set(resolved_items) - set(selected_items))),
        audit_availability_known=audit_known,
        quality_flags=tuple(sorted(flags)),
    )


def _verified_base_detector(
    registry: Registry,
    *,
    run_id: str,
    expected_feature_set_ref: str,
    expected_feature_set_hash: str,
) -> FrozenBaseDetector:
    run = registry.get_run(run_id)
    if run is None:
        raise CompositeDependencyError(f"base detector Run is missing: {run_id}")
    stages = [
        stage for stage in registry.get_run_stages(run_id)
        if stage.get("stage_name") == "research_step_6"
        and stage.get("status") in {
            StageStatus.SUCCEEDED.value, StageStatus.CACHED.value,
        }
    ]
    if len(stages) != 1:
        raise CompositeDependencyError(
            f"base detector Run must have exactly one successful Step06 stage: {run_id}"
        )
    stage = stages[0]
    artifacts = stage.get("artifacts", {})
    aliases = {"manifest", "scores", "triggers", "episodes"}
    if set(artifacts) & aliases != aliases:
        raise CompositeDependencyError(
            f"base detector Run is missing required artifacts: {run_id}"
        )
    refs = {
        alias: ArtifactRef.from_dict(artifacts[alias]) for alias in aliases
    }
    detector_store = _detector_store(registry)
    for alias, ref in refs.items():
        try:
            detector_store.verify(ref)
        except Exception as exc:
            raise CompositeDependencyError(
                f"base detector {alias} artifact is unhealthy for {run_id}: {exc}"
            ) from exc
    try:
        manifest = json.loads(
            artifact_path(refs["manifest"].uri).read_text(encoding="utf-8")
        )
    except (OSError, json.JSONDecodeError) as exc:
        raise CompositeDependencyError(f"base detector manifest is invalid: {exc}") from exc
    if manifest.get("schema_version") != "detector_manifest_v1":
        raise CompositeDependencyError("base detector manifest schema is unsupported")
    if manifest.get("feature_set_ref") != expected_feature_set_ref:
        raise CompositeDependencyError("base detector feature_set_ref disagrees with composite")
    if manifest.get("feature_set_hash") != expected_feature_set_hash:
        raise CompositeDependencyError("base detector feature_set_hash disagrees with composite")
    config = manifest.get("config")
    if not isinstance(config, Mapping) or not isinstance(config.get("items"), list):
        raise CompositeDependencyError("base detector manifest has no resolved item configuration")
    identity_hash = required_text(manifest.get("identity_hash"), "base manifest.identity_hash")
    config_hash = required_text(manifest.get("config_hash"), "base manifest.config_hash")
    if run.get("config_hash") != config_hash:
        raise CompositeDependencyError("base detector Run/config manifest hash mismatch")
    return FrozenBaseDetector(
        run_id=run_id,
        stage_run_id=str(stage["stage_run_id"]),
        manifest_ref=refs["manifest"],
        score_ref=refs["scores"],
        trigger_ref=refs["triggers"],
        episode_ref=refs["episodes"],
        config_hash=config_hash,
        identity_hash=identity_hash,
        config=dict(config),
        input_result_ids=tuple(sorted(
            str(item["result_id"])
            for item in manifest.get("input_results", [])
            if isinstance(item, Mapping) and isinstance(item.get("result_id"), str)
        )),
    )


def _resolve_base_detectors(
    registry: Registry,
    resolved: ResolvedCompositeConfig,
    compiled: Any,
    raw_inputs: DetectorInput,
) -> tuple[FrozenBaseDetector, ...]:
    bundles = tuple(
        _verified_base_detector(
            registry,
            run_id=run_id,
            expected_feature_set_ref=resolved.config["feature_set_ref"],
            expected_feature_set_hash=raw_inputs.feature_set_hash,
        )
        for run_id in resolved.config["base_detector_run_refs"]
    )
    owners: dict[str, set[str]] = defaultdict(set)
    for bundle in bundles:
        for item_id in bundle.item_ids:
            owners[item_id].add(bundle.identity_hash)
    conflicts = {
        item_id: sorted(identities)
        for item_id, identities in owners.items()
        if len(identities) > 1
    }
    if conflicts:
        raise CompositeDependencyError(
            "multiple conflicting base detector baselines were selected",
            details={"conflicts": conflicts},
        )
    missing = sorted(set(compiled.base_inputs) - set(owners))
    if missing:
        raise CompositeDependencyError(
            f"base detector inputs are missing required items: {missing}",
            details={"missing_items": missing},
        )
    return bundles


def _resolve_step7(
    registry: Registry,
    resolved: ResolvedCompositeConfig,
) -> tuple[FrozenStep7, ...]:
    step7 = resolved.config["step7_annotation"]
    if not step7["enabled"]:
        return ()
    bundles = []
    for run_id in step7["regime_run_refs"]:
        run = registry.get_run(run_id)
        if run is None:
            raise CompositeDependencyError(f"Step7 Run is missing: {run_id}")
        stages = [
            stage for stage in registry.get_run_stages(run_id)
            if stage.get("stage_name") == "research_step_7"
            and stage.get("status") in {
                StageStatus.SUCCEEDED.value, StageStatus.CACHED.value,
            }
        ]
        if len(stages) != 1:
            raise CompositeDependencyError(
                f"Step7 Run must have exactly one successful state stage: {run_id}"
            )
        artifacts = stages[0].get("artifacts", {})
        if "states" not in artifacts or "manifest" not in artifacts:
            raise CompositeDependencyError(f"Step7 Run has no state artifact: {run_id}")
        state_ref = ArtifactRef.from_dict(artifacts["states"])
        manifest_ref = ArtifactRef.from_dict(artifacts["manifest"])
        for ref in (state_ref, manifest_ref):
            if not artifact_path(ref.uri).is_file():
                raise CompositeDependencyError(f"Step7 artifact is missing: {ref.uri}")
            if hash_path(artifact_path(ref.uri)) != ref.content_hash:
                raise CompositeDependencyError(f"Step7 artifact hash changed: {ref.uri}")
        manifest = json.loads(artifact_path(manifest_ref.uri).read_text(encoding="utf-8"))
        bundles.append(FrozenStep7(
            run_id=run_id,
            stage_run_id=str(stages[0]["stage_run_id"]),
            manifest_ref=manifest_ref,
            state_ref=state_ref,
            identity_hash=required_text(
                manifest.get("identity_hash"), "Step7 manifest.identity_hash",
            ),
        ))
    identities = {item.identity_hash for item in bundles}
    if len(identities) > 1:
        raise CompositeDependencyError("Step7 refs contain conflicting model identities")
    return tuple(bundles)


def _input_hashes(
    raw_inputs: DetectorInput,
    bases: Sequence[FrozenBaseDetector],
    step7: Sequence[FrozenStep7],
) -> dict[str, str]:
    values: dict[str, str] = {}
    for result in raw_inputs.results:
        values[f"feature:{result.result['result_id']}"] = canonical_hash({
            "value": result.value_hash,
            "audit": result.audit_hash,
            "definition": result.definition_hash,
        })
    for base in bases:
        values[f"base:{base.run_id}"] = canonical_hash({
            "identity_hash": base.identity_hash,
            "manifest": base.manifest_ref.content_hash,
            "scores": base.score_ref.content_hash,
            "triggers": base.trigger_ref.content_hash,
            "episodes": base.episode_ref.content_hash,
        })
    for annotation in step7:
        values[f"step7:{annotation.run_id}"] = canonical_hash({
            "identity_hash": annotation.identity_hash,
            "manifest": annotation.manifest_ref.content_hash,
            "states": annotation.state_ref.content_hash,
        })
    return values


def _base_identity(
    resolved: ResolvedCompositeConfig,
    raw_inputs: DetectorInput,
    bases: Sequence[FrozenBaseDetector],
) -> str:
    config = resolved.config
    return composite_hash({
        "schema_version": "composite_base_identity_v1",
        "rule_version": resolved.rules_document["rule_version"],
        "rules_hash": resolved.rules_hash,
        "confirmation_hash": resolved.confirmation_hash,
        "profile": config["profile"],
        "feature_set_ref": raw_inputs.feature_set_ref,
        "feature_set_hash": raw_inputs.feature_set_hash,
        "split_id": config["split_ref"]["split_id"],
        "inputs": sorted((
            str(result.result["result_id"]),
            result.value_hash,
            result.audit_hash,
            result.definition_hash,
        ) for result in raw_inputs.results),
        "base_detectors": sorted((
            base.identity_hash,
            base.score_ref.content_hash,
            base.trigger_ref.content_hash,
        ) for base in bases),
    })


def _artifact_identity(
    resolved: ResolvedCompositeConfig,
    base_identity_hash: str,
    step7: Sequence[FrozenStep7],
    *,
    code_revision: str,
) -> str:
    return composite_hash({
        "schema_version": "composite_artifact_identity_v1",
        "base_identity_hash": base_identity_hash,
        "config_hash": resolved.config_hash,
        "scope": resolved.config["scope"],
        "resource_budget": resolved.config["resource_budget"],
        "step7": sorted((
            item.identity_hash, item.state_ref.content_hash,
        ) for item in step7),
        "code_compatibility": code_revision,
    })


def preflight_composite_inputs(
    registry: Registry,
    raw_config: Mapping[str, Any],
    *,
    code_revision: str = CODE_REVISION,
) -> FrozenCompositeInputs:
    """Resolve every frozen dependency without writing or executing a Run."""
    resolved, compiled = resolve_composite_config_and_rules(raw_config)
    raw_inputs = _load_raw_inputs(registry, resolved, compiled)
    bases = _resolve_base_detectors(registry, resolved, compiled, raw_inputs)
    step7 = _resolve_step7(registry, resolved)
    base_identity_hash = _base_identity(resolved, raw_inputs, bases)
    artifact_identity_hash = _artifact_identity(
        resolved, base_identity_hash, step7, code_revision=code_revision,
    )
    frozen = FrozenCompositeInputs(
        resolved=resolved,
        compiled=compiled,
        raw_inputs=raw_inputs,
        base_detectors=bases,
        step7_inputs=step7,
        base_identity_hash=base_identity_hash,
        artifact_identity_hash=artifact_identity_hash,
        input_hashes=_input_hashes(raw_inputs, bases, step7),
    )
    _groups(frozen)
    return frozen


def restore_composite_inputs(
    registry: Registry,
    frozen: Mapping[str, Any],
    *,
    code_revision: str = CODE_REVISION,
) -> FrozenCompositeInputs:
    """Revalidate and restore a worker's exact prepared input bundle."""
    if frozen.get("schema_version") != COMPOSITE_RUN_REQUEST_SCHEMA:
        raise CompositeConfigError("frozen composite input schema is unsupported")
    config = frozen.get("config")
    if not isinstance(config, Mapping):
        raise CompositeConfigError("frozen composite input has no config")
    resolved, compiled = resolve_composite_config_and_rules(config)
    raw_inputs = restore_detector_inputs(frozen.get("raw_inputs"), registry=registry)
    bases = tuple(
        _verified_base_detector(
            registry,
            run_id=required_text(item.get("run_id"), "frozen base.run_id"),
            expected_feature_set_ref=config["feature_set_ref"],
            expected_feature_set_hash=raw_inputs.feature_set_hash,
        )
        for item in frozen.get("base_detectors", [])
        if isinstance(item, Mapping)
    )
    expected_base = frozen.get("base_detectors", [])
    if len(bases) != len(expected_base):
        raise CompositeDependencyError("frozen base detector bundle is incomplete")
    for actual, expected in zip(bases, expected_base, strict=True):
        if not isinstance(expected, Mapping):
            raise CompositeDependencyError("frozen base detector entry is invalid")
        for key in (
            "run_id", "stage_run_id", "config_hash", "identity_hash",
        ):
            if getattr(actual, key) != expected.get(key):
                raise CompositeDependencyError(
                    f"frozen base detector {key} changed"
                )
        for ref_name in ("manifest_ref", "score_ref", "trigger_ref", "episode_ref"):
            expected_ref = expected.get(ref_name)
            actual_ref = getattr(actual, ref_name).to_dict()
            if not isinstance(expected_ref, Mapping) or dict(expected_ref) != actual_ref:
                raise CompositeDependencyError(
                    f"frozen base detector {ref_name} changed"
                )
    owners: dict[str, set[str]] = defaultdict(set)
    for base in bases:
        for item_id in base.item_ids:
            owners[item_id].add(base.identity_hash)
    if any(len(identities) > 1 for identities in owners.values()):
        raise CompositeDependencyError("frozen base detectors contain conflicting baselines")
    missing = sorted(set(compiled.base_inputs) - set(owners))
    if missing:
        raise CompositeDependencyError(
            f"frozen base detector inputs are incomplete: {missing}"
        )
    step7 = _resolve_step7(registry, resolved)
    expected_step7 = frozen.get("step7_inputs", [])
    if [item.to_dict() for item in step7] != expected_step7:
        raise CompositeDependencyError("frozen Step7 inputs changed")
    base_identity_hash = _base_identity(resolved, raw_inputs, bases)
    artifact_identity_hash = _artifact_identity(
        resolved, base_identity_hash, step7, code_revision=code_revision,
    )
    hashes = _input_hashes(raw_inputs, bases, step7)
    if base_identity_hash != frozen.get("base_identity_hash"):
        raise CompositeDependencyError("frozen composite base identity changed")
    if artifact_identity_hash != frozen.get("artifact_identity_hash"):
        raise CompositeDependencyError("frozen composite artifact identity changed")
    if hashes != frozen.get("input_hashes"):
        raise CompositeDependencyError("frozen composite input hashes changed")
    return FrozenCompositeInputs(
        resolved=resolved,
        compiled=compiled,
        raw_inputs=raw_inputs,
        base_detectors=bases,
        step7_inputs=step7,
        base_identity_hash=base_identity_hash,
        artifact_identity_hash=artifact_identity_hash,
        input_hashes=hashes,
    )


def composite_run_identity(
    frozen: FrozenCompositeInputs,
    *,
    config_hash: str | None = None,
) -> dict[str, str]:
    """Return the deterministic Run/stage identity consumed by typed dispatch."""
    effective_config_hash = config_hash or frozen.resolved.config_hash
    seed = composite_hash({
        "artifact_identity_hash": frozen.artifact_identity_hash,
        "config_hash": effective_config_hash,
    }).removeprefix("sha256:")
    return {
        "schema_version": "composite_run_identity_v1",
        "task_kind": "composite",
        "run_id": f"run_composite_{seed[:32]}",
        "stage_run_id": f"stage_composite_{seed[:32]}",
        "config_hash": effective_config_hash,
        "base_identity_hash": frozen.base_identity_hash,
        "artifact_identity_hash": frozen.artifact_identity_hash,
    }


@dataclass(frozen=True)
class _PartitionGroup:
    instrument_id: str
    trade_date: str
    session_id: str
    authorized_start: datetime
    authorized_end: datetime
    replay_start: datetime
    scope_start: datetime
    scope_end: datetime
    results: Mapping[str, SelectedResult]


def _groups(inputs: FrozenCompositeInputs) -> tuple[_PartitionGroup, ...]:
    config = inputs.config
    scope = config["scope"]
    configured_start = iso_time(scope["start"], "scope.start")
    configured_end = iso_time(scope["end"], "scope.end")
    grouped: dict[tuple[str, str, str], dict[str, SelectedResult]] = defaultdict(dict)
    bounds: dict[tuple[str, str, str], tuple[datetime, datetime]] = {}
    conflicts = []
    for item in inputs.raw_inputs.results:
        item_scope = item.result.get("scope")
        if not isinstance(item_scope, Mapping):
            raise CompositeDependencyError("selected FeatureResult has no partition scope")
        instrument_id = str(item_scope.get("instrument_id"))
        if instrument_id not in scope["instruments"]:
            continue
        session_id = str(item_scope.get("session_id"))
        if scope.get("session_filter") is not None and session_id not in scope["session_filter"]:
            continue
        trade_date = str(item_scope.get("trade_date"))
        key = instrument_id, trade_date, session_id
        previous = grouped[key].get(item.item_id)
        if previous is not None and previous.result["result_id"] != item.result["result_id"]:
            conflicts.append((key, item.item_id))
            continue
        grouped[key][item.item_id] = item
        start = iso_time(item_scope["start"], "FeatureResult.scope.start")
        end = iso_time(item_scope["end"], "FeatureResult.scope.end")
        old = bounds.get(key)
        bounds[key] = (
            max(start, old[0]) if old else start,
            min(end, old[1]) if old else end,
        )
    if conflicts:
        raise CompositeDependencyError(
            "conflicting FeatureResults exist for the same partition/item",
            details={"conflicts": conflicts},
        )
    required = set(inputs.compiled.required_inputs)
    if scope.get("session_filter") is not None:
        observed = {key[2] for key in grouped}
        missing_sessions = sorted(set(scope["session_filter"]) - observed)
        if missing_sessions:
            raise CompositeDependencyError(
                "the selected scope has sessions without persisted inputs",
                details={"missing_sessions": missing_sessions},
            )
    observed_instruments = {key[0] for key in grouped}
    missing_instruments = sorted(set(scope["instruments"]) - observed_instruments)
    if missing_instruments:
        raise CompositeDependencyError(
            "the selected scope has instruments without persisted inputs",
            details={"missing_instruments": missing_instruments},
        )
    result = []
    for key in sorted(grouped):
        items = grouped[key]
        missing = sorted(required - set(items))
        if missing:
            raise CompositeDependencyError(
                f"partition {key} is missing selected items: {missing}",
                details={"partition": list(key), "missing_items": missing},
            )
        authorized_start, authorized_end = bounds[key]
        replay_start = iso_time(
            scope.get("session_starts", {}).get(key[2], authorized_start.isoformat()),
            f"scope.session_starts.{key[2]}",
        )
        replay_start = max(authorized_start, replay_start)
        scope_start = max(configured_start, authorized_start)
        scope_end = min(configured_end, authorized_end)
        if replay_start >= scope_end or scope_start >= scope_end:
            raise CompositeDependencyError(
                f"partition {key} does not cover a non-empty requested scope"
            )
        for item_id, item in items.items():
            item_scope = item.result["scope"]
            item_start = iso_time(item_scope["start"], "FeatureResult.scope.start")
            item_end = iso_time(item_scope["end"], "FeatureResult.scope.end")
            if item_start > replay_start or item_end < scope_end:
                raise CompositeDependencyError(
                    f"partition {key} item {item_id} does not cover the complete scope"
                )
        result.append(_PartitionGroup(
            instrument_id=key[0],
            trade_date=key[1],
            session_id=key[2],
            authorized_start=authorized_start,
            authorized_end=authorized_end,
            replay_start=replay_start,
            scope_start=scope_start,
            scope_end=scope_end,
            results=dict(items),
        ))
    if not result:
        raise CompositeDependencyError("the configured composite scope has no persisted inputs")
    split_document = json.loads(
        artifact_path(config["split_ref"]["uri"]).read_text(encoding="utf-8")
    )
    read_ranges = split_document.get("read_ranges")
    if not isinstance(read_ranges, list) or not read_ranges:
        raise CompositeDependencyError(
            "frozen split_ref must declare read_ranges authorization"
        )
    for group in result:
        authorized = False
        for read_range in read_ranges:
            if not isinstance(read_range, Mapping):
                continue
            if group.instrument_id not in read_range.get("instruments", []):
                continue
            sessions = read_range.get("session_filter")
            if sessions is not None and group.session_id not in sessions:
                continue
            start = iso_time(read_range["start"], "split.read_ranges.start")
            end = iso_time(read_range["end"], "split.read_ranges.end")
            if start <= group.replay_start and end >= group.scope_end:
                authorized = True
                break
        if not authorized:
            raise CompositeDependencyError(
                f"partition {group.instrument_id}/{group.session_id} is outside split authorization"
            )
    return tuple(result)


def _iter_rows(
    ref: ArtifactRef,
    *,
    columns: Sequence[str] | None = None,
    batch_rows: int = 65_536,
) -> Iterator[dict[str, Any]]:
    parquet = pq.ParquetFile(artifact_path(ref.uri))
    selected = [
        name for name in columns or parquet.schema_arrow.names
        if name in parquet.schema_arrow.names
    ]
    for batch in parquet.iter_batches(batch_size=batch_rows, columns=selected):
        yield from batch.to_pylist()


def _partition_match(
    row: Mapping[str, Any],
    group: _PartitionGroup,
) -> bool:
    return (
        row.get("instrument_id") == group.instrument_id
        and row.get("trade_date") == group.trade_date
        and row.get("session_id") == group.session_id
    )


class _RawFeeds:
    def __init__(
        self,
        group: _PartitionGroup,
        *,
        age_overrides: Mapping[str, timedelta],
        unknown_availability: bool,
    ):
        self.group = group
        self.feeds: dict[str, tuple[SelectedResult, _ValueFeed, _AuditFeed]] = {}
        self.rows_consumed = 0
        for item_id, result in group.results.items():
            value_feed = _ValueFeed(
                self._counted(_iter_rows(result.value_ref, columns=(
                    "event_time", "available_time", "instrument_id", "trade_date",
                    "session_id", "value", "record_id",
                ))),
                replay_unknown=True,
            )
            audit_feed = _AuditFeed(iter_audit_quality_events(result.audit_ref))
            self.feeds[item_id] = (result, value_feed, audit_feed)
        self.max_age = {
            item_id: age_overrides.get(item_id, timedelta(seconds=5))
            for item_id in self.feeds
        }
        self.unknown_availability = unknown_availability
        self.last: dict[str, InputSignal] = {}

    def _counted(self, rows: Iterable[dict[str, Any]]) -> Iterator[dict[str, Any]]:
        for row in rows:
            self.rows_consumed += 1
            yield row

    def observe(
        self,
        grid_time: datetime,
        *,
        baselines: Mapping[str, tuple[float | None, float | None]],
    ) -> dict[str, InputSignal]:
        output = {}
        for item_id, (selection, value_feed, audit_feed) in self.feeds.items():
            value_feed.advance(grid_time)
            latest = value_feed.latest
            matched = (
                latest.get("event_time").astimezone(UTC)
                if latest is not None and isinstance(latest.get("event_time"), datetime)
                else None
            )
            audit_feed.advance(grid_time, matched)
            audit_known = selection.audit_has_available_time and audit_feed.known
            gaps = audit_feed.gaps(
                grid_time, matched, audit_known=audit_known,
            )
            flags = set(selection.quality_flags)
            status = "VALID"
            value = None
            observed = None
            available = None
            row_ref = None
            if latest is None:
                status = "UNAVAILABLE"
                flags.add("NO_INPUT")
            else:
                observed = matched
                age = grid_time - matched if matched is not None else None
                raw_value = latest.get("value")
                value = float(raw_value) if raw_value is not None else None
                raw_available = latest.get("available_time")
                available = (
                    raw_available.astimezone(UTC)
                    if isinstance(raw_available, datetime) else None
                )
                if self.unknown_availability:
                    available = None
                row_ref = (
                    str(latest["record_id"])
                    if latest.get("record_id") is not None
                    else f"{selection.result['result_id']}:{time_text(matched)}"
                    if matched is not None else None
                )
                if matched is None or age is None or age > self.max_age[item_id]:
                    status = "UNAVAILABLE"
                    flags.add("STALE_DATA")
                elif gaps:
                    status = "UNAVAILABLE"
                    flags.add("KNOWN_SOURCE_GAP")
                    flags.update(
                        warning for gap in gaps for warning in gap.warning_flags
                    )
                elif value is None:
                    status = "UNAVAILABLE"
                    flags.add("INVALID_INPUT")
                elif available is None:
                    flags.update({
                        "availability_unverified", "event_time_assumed_replay",
                    })
            median, mad = baselines.get(item_id, (None, None))
            signal = InputSignal(
                value=value,
                status=status,
                observed_time=observed,
                available_time=available,
                baseline_median=median,
                baseline_mad=mad,
                row_ref=row_ref,
                feature_ref=selection.feature_ref,
                value_hash=selection.value_hash,
                audit_hash=selection.audit_hash,
                quality_flags=tuple(sorted(flags)),
            )
            output[item_id] = signal
            self.last[item_id] = signal
        return output


class _BaseFeed:
    def __init__(
        self,
        group: _PartitionGroup,
        item_id: str,
        bundle: FrozenBaseDetector,
    ):
        item_config = next(
            item for item in bundle.config.get("items", [])
            if item.get("item_id") == item_id
        )
        self.group = group
        self.item_id = item_id
        self.bundle = bundle
        self.direction = str(item_config["direction"])
        self.score_rows = iter(
            row for row in _iter_rows(bundle.score_ref)
            if _partition_match(row, group) and row.get("item_id") == item_id
        )
        self.trigger_rows = iter(
            row for row in _iter_rows(bundle.trigger_ref)
            if _partition_match(row, group) and row.get("item_id") == item_id
        )
        self.next_score = self._next(self.score_rows)
        self.next_trigger = self._next(self.trigger_rows)
        self.rows_consumed = 0
        self.last_score = None
        self.new_events: list[BaseEventEvidence] = []
        self.point_episode_id = None
        self.cusum_episode_id = None
        self.discrete_episode_id = None

    @staticmethod
    def _next(iterator: Iterator[dict[str, Any]]) -> dict[str, Any] | None:
        try:
            return next(iterator)
        except StopIteration:
            return None

    def advance(self, grid_time: datetime) -> None:
        while self.next_score is not None and self.next_score["event_time"] <= grid_time:
            score = self.next_score
            self.last_score = score
            self.rows_consumed += 1
            state = score.get("event_state")
            status = score.get("status")
            if status == "NORMAL" and state == "NORMAL":
                self.point_episode_id = None
                self.cusum_episode_id = None
                self.discrete_episode_id = None
            elif state == "PERSISTENT_SHIFT":
                self.point_episode_id = None
                self.discrete_episode_id = None
            elif state == "POINT_SHOCK":
                self.cusum_episode_id = None
                self.discrete_episode_id = None
            elif status != "DISCRETE_CHANGE" and status not in {
                "POINT_SHOCK", "PERSISTENT_SHIFT", "STRONG_STRUCTURAL_EVENT",
            }:
                self.point_episode_id = None
                self.cusum_episode_id = None
                self.discrete_episode_id = None
            self.next_score = self._next(self.score_rows)
        while self.next_trigger is not None and self.next_trigger["trigger_time"] <= grid_time:
            trigger = self.next_trigger
            self.rows_consumed += 1
            event_type = str(trigger["event_type"])
            episode_id = str(trigger["episode_id"])
            if event_type in {"POINT_SHOCK", "STRONG_STRUCTURAL_EVENT"}:
                self.point_episode_id = episode_id
            if event_type == "PERSISTENT_SHIFT":
                self.cusum_episode_id = episode_id
            if event_type == "DISCRETE_CHANGE":
                self.discrete_episode_id = episode_id
            self.new_events.append(BaseEventEvidence(
                event_id=episode_id,
                event_type=event_type,
                direction=str(trigger["direction"]),
                trigger_time=trigger["trigger_time"].astimezone(UTC),
                available_time=(
                    trigger["available_time"].astimezone(UTC)
                    if isinstance(trigger.get("available_time"), datetime) else None
                ),
                detector_id=str(trigger.get("detector_id") or ""),
                trigger_id=str(trigger.get("trigger_id") or ""),
                episode_id=episode_id,
                score_time=trigger["trigger_time"].astimezone(UTC),
                robust_z=trigger.get("robust_z"),
                cusum_positive=trigger.get("cusum_positive"),
                cusum_negative=trigger.get("cusum_negative"),
                value_hash=self.bundle.score_ref.content_hash,
                quality_flags=tuple(trigger.get("quality_flags") or ()),
            ))
            self.next_trigger = self._next(self.trigger_rows)

    def snapshot(self) -> BaseEvidenceSnapshot:
        events = tuple(self.new_events)
        self.new_events.clear()
        score = self.last_score
        if score is None:
            return BaseEvidenceSnapshot(
                status="UNAVAILABLE",
                new_events=events,
                detector_id=self.bundle.identity_hash,
            )
        status = str(score.get("status"))
        valid = status in {
            "NORMAL", "POINT_SHOCK", "PERSISTENT_SHIFT",
            "STRONG_STRUCTURAL_EVENT", "DISCRETE_CHANGE",
        }
        event_state = score.get("event_state")
        point_active = event_state in {"POINT_SHOCK", "STRONG_STRUCTURAL_EVENT"}
        cusum_active = event_state in {"PERSISTENT_SHIFT", "STRONG_STRUCTURAL_EVENT"}
        discrete_active = status == "DISCRETE_CHANGE" and bool(score.get("discrete_flag"))
        direction = None
        if point_active:
            z = score.get("robust_z")
            direction = (
                "upper" if z is not None and float(z) > 0
                else "lower" if z is not None and float(z) < 0
                else None
            )
        if direction is None and cusum_active:
            positive = float(score.get("cusum_positive") or 0.0)
            negative = float(score.get("cusum_negative") or 0.0)
            direction = "upper" if abs(positive) >= abs(negative) and positive > 0 else "lower"
        if direction is None and discrete_active:
            value = score.get("value")
            median = score.get("baseline_median")
            if value is not None and median is not None:
                direction = "upper" if float(value) > float(median) else "lower"
            else:
                direction = str(score.get("trigger_direction") or "") or None
        active_ids = tuple(dict.fromkeys(
            item for item in (
                self.point_episode_id,
                self.cusum_episode_id,
                self.discrete_episode_id,
            ) if item is not None
        ))
        if not valid:
            active_ids = ()
        available = score.get("available_time")
        return BaseEvidenceSnapshot(
            status="VALID" if valid else "UNAVAILABLE",
            direction=direction,
            point_active=point_active,
            discrete_active=discrete_active,
            cusum_active=cusum_active and not discrete_active,
            active_episode_ids=active_ids,
            new_events=events,
            score_time=score["event_time"].astimezone(UTC),
            available_time=(
                available.astimezone(UTC) if isinstance(available, datetime) else None
            ),
            baseline_median=score.get("baseline_median"),
            baseline_mad=score.get("baseline_mad"),
            detector_id=str(score.get("detector_id") or self.bundle.identity_hash),
            row_ref=(
                f"{score.get('input_result_id')}:{time_text(score['event_time'])}"
            ),
            artifact_hash=self.bundle.score_ref.content_hash,
            quality_flags=tuple(sorted(set(
                list(score.get("quality_flags") or ())
                + [flag for event in events for flag in event.quality_flags]
            ))),
        )


def _base_feeds(
    group: _PartitionGroup,
    frozen: FrozenCompositeInputs,
) -> dict[str, _BaseFeed]:
    owners: dict[str, FrozenBaseDetector] = {}
    for bundle in frozen.base_detectors:
        for item_id in bundle.item_ids:
            owners.setdefault(item_id, bundle)
    return {
        item_id: _BaseFeed(group, item_id, bundle)
        for item_id, bundle in owners.items()
    }


class _Step7Feed:
    def __init__(
        self,
        group: _PartitionGroup,
        bundles: Sequence[FrozenStep7],
        *,
        max_age: timedelta,
        state_mapping: Mapping[str, str] | None,
    ):
        self.rows: list[dict[str, Any]] = []
        for bundle in bundles:
            for row in _iter_rows(bundle.state_ref):
                if _partition_match(row, group):
                    item = dict(row)
                    item["_run_id"] = bundle.run_id
                    item["_artifact_hash"] = bundle.state_ref.content_hash
                    self.rows.append(item)
        self.rows.sort(key=lambda item: (item["event_time"], item["_run_id"]))
        self.max_age = max_age
        self.state_mapping = state_mapping or {}

    def at(self, grid_time: datetime) -> Step7Asof | None:
        candidates = [
            row for row in self.rows
            if row["event_time"] <= grid_time
            and row.get("confirmed_state") is not None
            and row.get("status") == "VALID"
            and (
                row.get("available_time") is None
                or row["available_time"] <= grid_time
            )
        ]
        if not candidates:
            return None
        row = candidates[-1]
        if grid_time - row["event_time"] > self.max_age:
            return None
        confirmed = str(row["confirmed_state"])
        try:
            state_number = int(confirmed)
        except ValueError:
            state_number = None
        return Step7Asof(
            regime_run_id=str(row["_run_id"]),
            model_version=row.get("model_ref"),
            state_id=(
                int(row["raw_state"]) if str(row.get("raw_state", "")).isdigit() else None
            ),
            confirmed_state_id=state_number,
            state_name=self.state_mapping.get(confirmed),
            filtered_probabilities=tuple(
                float(value) for value in row.get("filtered_probabilities") or ()
            ),
            event_time=row["event_time"].astimezone(UTC),
            available_time=(
                row["available_time"].astimezone(UTC)
                if isinstance(row.get("available_time"), datetime) else None
            ),
            asof_ref=str(row["_artifact_hash"]),
            observed_duration_ms=(
                int(float(row["observed_duration_seconds"]) * 1000)
                if row.get("observed_duration_seconds") is not None else None
            ),
            quality_flags=tuple(row.get("quality_flags") or ()),
        )


def _age_overrides(resolved: ResolvedCompositeConfig) -> dict[str, timedelta]:
    binding = resolved.rules_document.get("input_binding", {})
    overrides = binding.get("optional_context_age_overrides", {})
    return {
        str(item): normalize_duration(value, f"optional_context_age_overrides.{item}")
        for item, value in overrides.items()
    }


def _grid_times(group: _PartitionGroup, interval: timedelta) -> Iterator[datetime]:
    current = max(group.replay_start, group.authorized_start)
    while current < group.scope_end:
        yield current
        current += interval


def _scope_end_observation(
    processor: CompositeProcessor,
    group: _PartitionGroup,
    reason: str,
) -> CompositeObservation:
    return CompositeObservation(
        instrument_id=group.instrument_id,
        trade_date=group.trade_date,
        session_id=group.session_id,
        split_id=processor.split_id,
        grid_time=group.scope_end,
        raw={},
        base={},
        boundary_reason=reason,
        last_valid_time=processor.last_grid_time,
    )


def _json_safe(value: Any) -> Any:
    if isinstance(value, datetime):
        return time_text(value)
    if isinstance(value, timedelta):
        return int(value.total_seconds() * 1_000_000)
    if isinstance(value, Mapping):
        return {str(key): _json_safe(item) for key, item in value.items()}
    if isinstance(value, (list, tuple, set)):
        return [_json_safe(item) for item in value]
    return value


def _append_rows(path: Path, rows: Sequence[Mapping[str, Any]]) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    with path.open("w", encoding="utf-8") as stream:
        for row in rows:
            stream.write(canonical_json(_json_safe(row)) + "\n")


def _read_json_rows(paths: Iterable[str]) -> Iterator[dict[str, Any]]:
    for raw_path in paths:
        path = Path(raw_path)
        if not path.is_file():
            raise CompositeCheckpointError(f"checkpoint fragment is missing: {path}")
        with path.open("r", encoding="utf-8") as stream:
            for line in stream:
                if line.strip():
                    yield json.loads(line)


def _checkpoint_root(store: ArtifactStore, run_id: str) -> Path:
    return store.root / ".checkpoints" / "composite_engine" / run_id


def _checkpoint_path(store: ArtifactStore, run_id: str) -> Path:
    return _checkpoint_root(store, run_id) / "checkpoint.json"


def _new_checkpoint(
    *,
    run_id: str,
    base_identity_hash: str,
    artifact_identity_hash: str,
    config_hash: str,
    input_hashes: Mapping[str, str],
    code_revision: str,
) -> dict[str, Any]:
    return {
        "schema_version": COMPOSITE_CHECKPOINT_SCHEMA_VERSION,
        "run_id": run_id,
        "base_identity_hash": base_identity_hash,
        "artifact_identity_hash": artifact_identity_hash,
        "config_hash": config_hash,
        "input_hashes": dict(input_hashes),
        "code_revision": code_revision,
        "group_index": 0,
        "next_grid_time": None,
        "processor_state": None,
        "fragments": {alias: [] for alias in (*COMPOSITE_TABLE_SCHEMAS, "episode_events")},
        "grids_processed": 0,
        "fragment_count": 0,
        "groups_complete": 0,
        "last_progress_at": time_text(datetime.now(UTC)),
        "complete": False,
    }


def _validate_checkpoint(
    checkpoint: Mapping[str, Any],
    *,
    run_id: str,
    base_identity_hash: str,
    artifact_identity_hash: str,
    config_hash: str,
    input_hashes: Mapping[str, str],
    code_revision: str,
) -> None:
    expected = {
        "schema_version": COMPOSITE_CHECKPOINT_SCHEMA_VERSION,
        "run_id": run_id,
        "base_identity_hash": base_identity_hash,
        "artifact_identity_hash": artifact_identity_hash,
        "config_hash": config_hash,
        "input_hashes": dict(input_hashes),
        "code_revision": code_revision,
    }
    for key, value in expected.items():
        if checkpoint.get(key) != value:
            raise CompositeCheckpointError(
                f"composite checkpoint {key} does not match the frozen identity"
            )


def _flush_fragments(
    checkpoint: dict[str, Any],
    root: Path,
    pending: Mapping[str, list[dict[str, Any]]],
    *,
    max_temporary_bytes: int,
) -> None:
    index = int(checkpoint["fragment_count"])
    for alias, rows in pending.items():
        if not rows:
            continue
        path = root / "fragments" / f"{index:08d}-{alias}.jsonl"
        _append_rows(path, rows)
        checkpoint["fragments"][alias].append(str(path))
    temporary_bytes = sum(
        Path(path).stat().st_size
        for paths in checkpoint["fragments"].values()
        for path in paths
    )
    if temporary_bytes > max_temporary_bytes:
        raise CompositeResourceError("temporary output exceeds max_temporary_bytes")
    checkpoint["fragment_count"] = index + 1
    checkpoint["last_progress_at"] = time_text(datetime.now(UTC))
    durable_write_json(root / "checkpoint.json", _json_safe(checkpoint))


def _collect_delta(
    deltas: Any,
    *,
    publish_decisions: bool,
    pending: dict[str, list[dict[str, Any]]],
) -> None:
    if publish_decisions:
        pending["decisions"].extend(deltas.decisions)
        pending["triggers"].extend(deltas.triggers)
        pending["evidence"].extend(deltas.evidence)
    pending["episode_events"].extend(deltas.opened_episodes)
    pending["episode_events"].extend(deltas.closed_episodes)


def _normalise_rows(rows: Iterable[Mapping[str, Any]], schema: pa.Schema) -> Iterator[dict[str, Any]]:
    timestamp_fields = {
        field.name for field in schema if pa.types.is_timestamp(field.type)
    }
    for row in rows:
        item = dict(row)
        for name in timestamp_fields:
            value = item.get(name)
            if isinstance(value, str):
                item[name] = iso_time(value, name)
        yield item


def _write_rows(
    path: Path,
    rows: Iterable[Mapping[str, Any]],
    schema: pa.Schema,
    *,
    batch_rows: int = 65_536,
) -> tuple[int, datetime | None, datetime | None]:
    writer = pq.ParquetWriter(path, schema, compression="zstd")
    batch: list[dict[str, Any]] = []
    count = 0
    minimum = maximum = None
    try:
        for row in _normalise_rows(rows, schema):
            batch.append(row)
            for key in ("event_time", "trigger_time", "confirmed_time", "evidence_time"):
                value = row.get(key)
                if isinstance(value, datetime):
                    minimum = value if minimum is None else min(minimum, value)
                    maximum = value if maximum is None else max(maximum, value)
                    break
            if len(batch) >= batch_rows:
                writer.write_table(pa.Table.from_pylist(batch, schema=schema))
                count += len(batch)
                batch.clear()
        if batch:
            writer.write_table(pa.Table.from_pylist(batch, schema=schema))
            count += len(batch)
    finally:
        writer.close()
    return count, minimum, maximum


def _episode_rows(
    checkpoint: Mapping[str, Any],
    *,
    scope_start: datetime,
) -> list[dict[str, Any]]:
    merged: dict[str, dict[str, Any]] = {}
    for row in _read_json_rows(checkpoint["fragments"]["episode_events"]):
        event_id = str(row["event_id"])
        previous = merged.get(event_id)
        if previous is None:
            merged[event_id] = row
            continue
        combined = {**previous, **row}
        combined["left_truncated"] = bool(
            previous.get("left_truncated") or row.get("left_truncated")
        )
        combined["right_censored"] = bool(
            previous.get("right_censored") or row.get("right_censored")
        )
        merged[event_id] = combined
    rows = []
    for row in merged.values():
        confirmed = iso_time(row["confirmed_time"], "episode.confirmed_time")
        if confirmed < scope_start:
            row["left_truncated"] = True
        rows.append(row)
    rows.sort(key=lambda item: (item["confirmed_time"], item["event_id"]))
    return rows


def _quality_report(
    checkpoint: Mapping[str, Any],
    episodes: Sequence[Mapping[str, Any]],
    *,
    group_count: int,
) -> dict[str, Any]:
    decisions = list(_read_json_rows(checkpoint["fragments"]["decisions"]))
    triggers = list(_read_json_rows(checkpoint["fragments"]["triggers"]))
    by_rule: dict[str, dict[str, int]] = {}
    for decision in decisions:
        rule = str(decision["rule_type"])
        counter = Counter(by_rule.setdefault(rule, {}))
        counter[f"predicate_{decision['predicate']}"] += 1
        counter[f"status_{decision['status']}"] += 1
        by_rule[rule] = dict(counter)
    return {
        "schema_version": COMPOSITE_QUALITY_SCHEMA_VERSION,
        "partition_count": group_count,
        "grids_processed": checkpoint["grids_processed"],
        "decisions": len(decisions),
        "triggers": len(triggers),
        "episodes": len(episodes),
        "new_episodes": sum(bool(row["new_start_in_scope"]) for row in episodes),
        "left_truncated_episodes": sum(bool(row["left_truncated"]) for row in episodes),
        "right_censored_episodes": sum(bool(row["right_censored"]) for row in episodes),
        "by_rule": {key: by_rule[key] for key in sorted(by_rule)},
        "end_reasons": dict(sorted(Counter(
            str(row["end_reason"]) for row in episodes if row.get("end_reason")
        ).items())),
        "definitions": {
            "confidence": "null; evidence counts are not probabilities",
            "episode_count": "published logical composite episodes after scope merge",
            "unavailable": "three-valued UNAVAILABLE, never coerced to false",
        },
    }


def _final_refs(
    store: ArtifactStore,
    *,
    run_id: str,
    stage_run_id: str,
) -> dict[str, ArtifactRef]:
    root = store.root / "runs" / run_id / "stages" / stage_run_id
    aliases = ("decisions", "triggers", "episodes", "evidence", "quality", "manifest", "checkpoint")
    refs = {}
    for alias in aliases:
        manifest_path = root / "artifacts" / alias / "manifest.json"
        if not manifest_path.is_file():
            raise CompositeDependencyError(f"published composite artifact is missing: {alias}")
        ref = ArtifactRef.from_dict(json.loads(manifest_path.read_text(encoding="utf-8")))
        store.verify(ref)
        refs[alias] = ref
    return refs


def _existing_complete(
    registry: Registry,
    store: ArtifactStore,
    *,
    run_id: str,
    config_hash: str,
) -> dict[str, Any] | None:
    run = registry.get_run(run_id)
    if run is None:
        return None
    if run.get("config_hash") != config_hash:
        raise CompositeConfigError("composite run identity collides with a different config")
    stages = [
        stage for stage in registry.get_run_stages(run_id)
        if stage.get("stage_name") == STAGE_NAME
    ]
    if len(stages) != 1 or stages[0]["status"] not in {
        StageStatus.SUCCEEDED.value, StageStatus.CACHED.value,
    }:
        return None
    refs = {
        alias: ArtifactRef.from_dict(raw)
        for alias, raw in stages[0].get("artifacts", {}).items()
    }
    for ref in refs.values():
        store.verify(ref)
    if run.get("status") != "COMPLETE":
        registry.finish_run(run_id, "COMPLETE")
    return {
        "schema_version": COMPOSITE_RUN_RESULT_SCHEMA,
        "status": "COMPLETE",
        "cached": True,
        "run_id": run_id,
        "stage_run_id": stages[0]["stage_run_id"],
        "artifacts": {alias: ref.to_dict() for alias, ref in refs.items()},
        "manifest": json.loads(artifact_path(refs["manifest"].uri).read_text(encoding="utf-8")),
    }


def _recover_published(
    registry: Registry,
    store: ArtifactStore,
    *,
    run_id: str,
    stage_run_id: str,
) -> dict[str, Any] | None:
    root = store.root / "runs" / run_id / "stages" / stage_run_id
    if not root.is_dir():
        return None
    stage = registry.get_stage_run_by_id(stage_run_id)
    if stage is None:
        raise CompositeDependencyError("published composite bundle has no stage")
    refs = _final_refs(store, run_id=run_id, stage_run_id=stage_run_id)
    if stage["status"] == StageStatus.PENDING.value:
        registry.set_stage_running(
            stage_run_id,
            cache_key=refs["manifest"].content_hash,
            config_hash=refs["manifest"].cache_key or refs["manifest"].content_hash,
            code_revision=CODE_REVISION,
            inputs={},
        )
    if stage["status"] == StageStatus.RUNNING.value:
        registry.set_stage_complete(
            stage_run_id, StageStatus.SUCCEEDED, artifacts=refs,
            metrics={"recovered_published_bundle": 1},
        )
    registry.finish_run(run_id, "COMPLETE")
    return {
        "schema_version": COMPOSITE_RUN_RESULT_SCHEMA,
        "status": "COMPLETE",
        "recovered": True,
        "run_id": run_id,
        "stage_run_id": stage_run_id,
        "artifacts": {alias: ref.to_dict() for alias, ref in refs.items()},
        "manifest": json.loads(artifact_path(refs["manifest"].uri).read_text(encoding="utf-8")),
    }


@contextmanager
def _run_lock(store: ArtifactStore, run_id: str):
    root = store.root / ".execution-locks"
    root.mkdir(parents=True, exist_ok=True)
    path = root / f"{run_id}.lock"
    descriptor = os.open(path, os.O_CREAT | os.O_RDWR | os.O_CLOEXEC, 0o600)
    try:
        fcntl.flock(descriptor, fcntl.LOCK_EX)
        yield
    finally:
        fcntl.flock(descriptor, fcntl.LOCK_UN)
        os.close(descriptor)


def _restore_feed_position(
    processor: CompositeProcessor,
    raw: _RawFeeds,
    base: Mapping[str, _BaseFeed],
) -> None:
    last = processor.last_grid_time
    if last is None:
        return
    for _, value_feed, audit_feed in raw.feeds.values():
        value_feed.advance(last)
        matched = (
            value_feed.latest.get("event_time").astimezone(UTC)
            if value_feed.latest is not None else None
        )
        audit_feed.advance(last, matched)
    for feed in base.values():
        feed.advance(last)
        feed.snapshot()


def run_composite_detector(
    registry: Registry,
    raw_config: Mapping[str, Any],
    *,
    code_revision: str = CODE_REVISION,
    fault_hook: Callable[[str, Mapping[str, Any]], None] | None = None,
    prepared_inputs: Mapping[str, Any] | None = None,
    expected_run_id: str | None = None,
) -> dict[str, Any]:
    """Execute one confirmed composite Run from an exact frozen input bundle."""
    if fault_hook is not None and not callable(fault_hook):
        raise CompositeConfigError("fault_hook must be callable or None")
    started = time.perf_counter()
    frozen = (
        restore_composite_inputs(registry, prepared_inputs, code_revision=code_revision)
        if prepared_inputs is not None
        else preflight_composite_inputs(registry, raw_config, code_revision=code_revision)
    )
    identity = composite_run_identity(frozen)
    run_id = identity["run_id"]
    stage_run_id = identity["stage_run_id"]
    if expected_run_id is not None and expected_run_id != run_id:
        raise CompositeConfigError(
            "frozen composite inputs do not match the registered Run identity"
        )
    store = _composite_store(registry)
    with _run_lock(store, run_id):
        existing = _existing_complete(
            registry, store, run_id=run_id, config_hash=frozen.resolved.config_hash,
        )
        if existing is not None:
            return existing
        recovered = _recover_published(
            registry, store, run_id=run_id, stage_run_id=stage_run_id,
        )
        if recovered is not None:
            return recovered
        return _run_locked(
            registry,
            store,
            frozen,
            run_id=run_id,
            stage_run_id=stage_run_id,
            code_revision=code_revision,
            fault_hook=fault_hook,
            started=started,
        )


def _run_locked(
    registry: Registry,
    store: ArtifactStore,
    frozen: FrozenCompositeInputs,
    *,
    run_id: str,
    stage_run_id: str,
    code_revision: str,
    fault_hook: Callable[[str, Mapping[str, Any]], None] | None,
    started: float,
) -> dict[str, Any]:
    config = frozen.config
    groups = _groups(frozen)
    if len(groups) > int(config["resource_budget"]["max_grids_per_partition"]):
        raise CompositeResourceError("partition count exceeds the configured resource budget")
    run = registry.get_run(run_id)
    if run is None:
        registry.create_run(
            run_id=run_id,
            config=config,
            config_hash=frozen.resolved.config_hash,
            data_snapshot_id=canonical_hash(frozen.input_hashes),
            split_id=config["split_ref"]["split_id"],
            as_of_cutoff=config["scope"]["end"],
            code_revision=code_revision,
            graph={
                "schema_version": "composite_engine_graph_v1",
                "task_kind": "composite",
                "stage": STAGE_NAME,
                "stage_version": STAGE_VERSION,
                "base_identity_hash": frozen.base_identity_hash,
                "artifact_identity_hash": frozen.artifact_identity_hash,
            },
        )
    elif run.get("config_hash") != frozen.resolved.config_hash:
        raise CompositeConfigError("composite Run/config hash changed")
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
            cache_key=frozen.artifact_identity_hash,
            config_hash=frozen.resolved.config_hash,
            code_revision=code_revision,
        )
    if stage["status"] == StageStatus.RUNNING.value:
        registry.set_research_work_pending(
            stage_run_id, reason="Previous composite process stopped before publication",
        )
        stage = registry.get_stage_run_by_id(stage_run_id)
    if stage["status"] == StageStatus.PENDING.value:
        registry.set_stage_running(
            stage_run_id,
            cache_key=frozen.artifact_identity_hash,
            config_hash=frozen.resolved.config_hash,
            code_revision=code_revision,
            inputs={
                base.run_id: base.score_ref for base in frozen.base_detectors
            },
        )
    root = _checkpoint_root(store, run_id)
    root.mkdir(parents=True, exist_ok=True)
    checkpoint_path = _checkpoint_path(store, run_id)
    if checkpoint_path.is_file():
        checkpoint = json.loads(checkpoint_path.read_text(encoding="utf-8"))
        _validate_checkpoint(
            checkpoint,
            run_id=run_id,
            base_identity_hash=frozen.base_identity_hash,
            artifact_identity_hash=frozen.artifact_identity_hash,
            config_hash=frozen.resolved.config_hash,
            input_hashes=frozen.input_hashes,
            code_revision=code_revision,
        )
        if stage["status"] == StageStatus.FAILED.value:
            registry.set_stage_running(
                stage_run_id,
                cache_key=frozen.artifact_identity_hash,
                config_hash=frozen.resolved.config_hash,
                code_revision=code_revision,
                inputs={
                    base.run_id: base.score_ref for base in frozen.base_detectors
                },
            )
    else:
        checkpoint = _new_checkpoint(
            run_id=run_id,
            base_identity_hash=frozen.base_identity_hash,
            artifact_identity_hash=frozen.artifact_identity_hash,
            config_hash=frozen.resolved.config_hash,
            input_hashes=frozen.input_hashes,
            code_revision=code_revision,
        )
        durable_write_json(checkpoint_path, checkpoint)
    interval = frozen.compiled.grid
    step7 = config["step7_annotation"]
    step7_feed = None
    max_state_age = (
        timedelta(microseconds=step7["max_state_age_us"])
        if step7["max_state_age_us"] is not None else None
    )
    pending = {alias: [] for alias in (*COMPOSITE_TABLE_SCHEMAS, "episode_events")}
    max_batch = int(config["resource_budget"]["max_batch_rows"])
    max_grids = int(config["resource_budget"]["max_grids_per_partition"])
    published = None
    try:
        for group_index, group in enumerate(groups):
            if group_index < int(checkpoint["group_index"]):
                continue
            raw_feeds = _RawFeeds(
                group,
                age_overrides=_age_overrides(frozen.resolved),
                unknown_availability=not frozen.raw_inputs.audit_availability_known,
            )
            base_feeds = _base_feeds(group, frozen)
            if step7["enabled"]:
                step7_feed = _Step7Feed(
                    group,
                    frozen.step7_inputs,
                    max_age=max_state_age or timedelta(0),
                    state_mapping=step7["state_mapping"],
                )
            same_group = checkpoint.get("processor_state") is not None
            if same_group:
                processor = CompositeProcessor.restore(
                    checkpoint["processor_state"],
                    resolved=frozen.resolved,
                    compiled=frozen.compiled,
                )
                _restore_feed_position(processor, raw_feeds, base_feeds)
                current = iso_time(
                    checkpoint["next_grid_time"], "checkpoint.next_grid_time",
                )
            else:
                processor = CompositeProcessor(
                    resolved=frozen.resolved,
                    compiled=frozen.compiled,
                    run_identity_hash=frozen.base_identity_hash,
                    instrument_id=group.instrument_id,
                    trade_date=group.trade_date,
                    session_id=group.session_id,
                    split_id=config["split_ref"]["split_id"],
                    scope_start=iso_time(config["scope"]["start"], "scope.start"),
                    scope_end=group.scope_end,
                    pre_scope_replay_start=group.replay_start,
                )
                current = group.replay_start
            group_grids = 0
            for grid_time in _grid_times(group, interval):
                if grid_time < current:
                    continue
                group_grids += 1
                if group_grids > max_grids:
                    raise CompositeResourceError(
                        f"partition grids exceed max_grids_per_partition={max_grids}"
                    )
                for feed in base_feeds.values():
                    feed.advance(grid_time)
                input_rows = raw_feeds.rows_consumed + sum(
                    feed.rows_consumed for feed in base_feeds.values()
                )
                if input_rows > int(
                    config["resource_budget"]["max_input_rows_per_partition"]
                ):
                    raise CompositeResourceError(
                        "input rows exceed max_input_rows_per_partition"
                    )
                first = {
                    item_id: feed.snapshot() for item_id, feed in base_feeds.items()
                }
                baselines = {
                    item_id: (snapshot.baseline_median, snapshot.baseline_mad)
                    for item_id, snapshot in first.items()
                }
                raw = raw_feeds.observe(grid_time, baselines=baselines)
                # Snapshot creation consumes new base events, so build the final
                # snapshot after the raw observations have assigned baselines.
                base = {
                    item_id: BaseEvidenceSnapshot(
                        **{
                            **snapshot.__dict__,
                            "baseline_median": baselines[item_id][0],
                            "baseline_mad": baselines[item_id][1],
                        }
                    )
                    for item_id, snapshot in first.items()
                }
                observation = CompositeObservation(
                    instrument_id=group.instrument_id,
                    trade_date=group.trade_date,
                    session_id=group.session_id,
                    split_id=config["split_ref"]["split_id"],
                    grid_time=grid_time,
                    raw=raw,
                    base=base,
                    audit_valid=not any(
                        "KNOWN_SOURCE_GAP" in signal.quality_flags
                        for signal in raw.values()
                    ),
                    quality_flags=frozen.raw_inputs.quality_flags,
                    step7=step7_feed.at(grid_time) if step7_feed is not None else None,
                )
                delta = processor.update(observation)
                max_evidence = int(
                    config["resource_budget"]["max_evidence_members"]
                )
                for row in (*delta.triggers, *delta.opened_episodes, *delta.closed_episodes):
                    if len(row.get("member_evidence_refs", ())) > max_evidence:
                        raise CompositeResourceError(
                            "event evidence members exceed max_evidence_members"
                        )
                _collect_delta(
                    delta,
                    publish_decisions=grid_time >= group.scope_start,
                    pending=pending,
                )
                checkpoint["grids_processed"] = int(checkpoint["grids_processed"]) + 1
                checkpoint["group_index"] = group_index
                checkpoint["next_grid_time"] = time_text(grid_time + interval)
                checkpoint["processor_state"] = processor.snapshot()
                if sum(len(rows) for rows in pending.values()) >= max_batch:
                    _flush_fragments(
                        checkpoint,
                        root,
                        pending,
                        max_temporary_bytes=int(
                            config["resource_budget"]["max_temporary_bytes"]
                        ),
                    )
                    pending = {
                        alias: [] for alias in (*COMPOSITE_TABLE_SCHEMAS, "episode_events")
                    }
                    if fault_hook is not None:
                        fault_hook(
                            "after_fragment_checkpoint",
                            {
                                "run_id": run_id,
                                "stage_run_id": stage_run_id,
                                "checkpoint": str(checkpoint_path),
                            },
                        )
            reason = (
                "scope_end" if group.scope_end >= iso_time(config["scope"]["end"], "scope.end")
                else "session_boundary"
            )
            boundary = _scope_end_observation(processor, group, reason)
            delta = processor.update(boundary)
            _collect_delta(delta, publish_decisions=False, pending=pending)
            _flush_fragments(
                checkpoint,
                root,
                pending,
                max_temporary_bytes=int(
                    config["resource_budget"]["max_temporary_bytes"]
                ),
            )
            pending = {
                alias: [] for alias in (*COMPOSITE_TABLE_SCHEMAS, "episode_events")
            }
            checkpoint["groups_complete"] = group_index + 1
            checkpoint["group_index"] = group_index + 1
            checkpoint["next_grid_time"] = None
            checkpoint["processor_state"] = None
            durable_write_json(checkpoint_path, _json_safe(checkpoint))
            if fault_hook is not None:
                fault_hook(
                    "after_group_checkpoint",
                    {
                        "run_id": run_id,
                        "stage_run_id": stage_run_id,
                        "group_index": group_index,
                        "checkpoint": str(checkpoint_path),
                    },
                )
        episodes = _episode_rows(
            checkpoint,
            scope_start=iso_time(config["scope"]["start"], "scope.start"),
        )
        quality = _quality_report(
            checkpoint, episodes, group_count=len(groups),
        )
        checkpoint["complete"] = True
        checkpoint["last_progress_at"] = time_text(datetime.now(UTC))
        durable_write_json(checkpoint_path, _json_safe(checkpoint))
        context = RunContext(
            run_id=run_id,
            config_hash=frozen.resolved.config_hash,
            split_id=config["split_ref"]["split_id"],
            data_snapshot_id=canonical_hash(frozen.input_hashes),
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
            context,
            STAGE_NAME,
            STAGE_VERSION,
            frozen.artifact_identity_hash,
            inputs={
                base.run_id: base.score_ref for base in frozen.base_detectors
            },
            publication_id=stage_run_id,
        )
        try:
            aliases = {
                "decisions": ("composite_decision_table",
                              COMPOSITE_DECISION_SCHEMA_VERSION,
                              COMPOSITE_DECISION_SCHEMA),
                "triggers": ("composite_trigger_table",
                             COMPOSITE_TRIGGER_SCHEMA_VERSION,
                             COMPOSITE_TRIGGER_SCHEMA),
                "evidence": ("composite_evidence_table",
                             COMPOSITE_EVIDENCE_SCHEMA_VERSION,
                             COMPOSITE_EVIDENCE_SCHEMA),
            }
            refs = {}
            counts = {}
            for alias, (artifact_type, schema_version, schema) in aliases.items():
                path = transaction.reserve_output(
                    alias,
                    artifact_type=artifact_type,
                    schema_version=schema_version,
                    partition_keys=context.partition_keys,
                    quality_flags=frozen.raw_inputs.quality_flags,
                )
                count, minimum, maximum = _write_rows(
                    path,
                    _read_json_rows(checkpoint["fragments"][alias]),
                    schema,
                    batch_rows=max_batch,
                )
                # Reserve metadata was created before the streaming count was known.
                pending_item = transaction._pending[alias]
                pending_item.metadata["row_count"] = count
                pending_item.metadata["time_min"] = time_text(minimum) if minimum else None
                pending_item.metadata["time_max"] = time_text(maximum) if maximum else None
                refs[alias] = transaction.register_output(alias)
                counts[alias] = count
            episode_path = transaction.reserve_output(
                "episodes",
                artifact_type="composite_episode_table",
                schema_version=COMPOSITE_EPISODE_SCHEMA_VERSION,
                partition_keys=context.partition_keys,
                quality_flags=frozen.raw_inputs.quality_flags,
            )
            episode_count, episode_min, episode_max = _write_rows(
                episode_path, episodes, COMPOSITE_EPISODE_SCHEMA, batch_rows=max_batch,
            )
            pending_item = transaction._pending["episodes"]
            pending_item.metadata["row_count"] = episode_count
            pending_item.metadata["time_min"] = (
                time_text(episode_min) if episode_min else None
            )
            pending_item.metadata["time_max"] = (
                time_text(episode_max) if episode_max else None
            )
            refs["episodes"] = transaction.register_output("episodes")
            counts["episodes"] = episode_count
            quality_ref = transaction.write_json(
                "quality",
                quality,
                artifact_type="composite_quality_report",
                schema_version=COMPOSITE_QUALITY_SCHEMA_VERSION,
                partition_keys=context.partition_keys,
                row_count=1,
                quality_flags=frozen.raw_inputs.quality_flags,
            )
            checkpoint_ref = transaction.write_json(
                "checkpoint",
                _json_safe(checkpoint),
                artifact_type="composite_checkpoint",
                schema_version=COMPOSITE_CHECKPOINT_SCHEMA_VERSION,
                partition_keys=context.partition_keys,
                row_count=1,
                quality_flags=frozen.raw_inputs.quality_flags,
            )
            final_refs = {
                alias: transaction.final_ref(ref) for alias, ref in refs.items()
            }
            final_refs["quality"] = transaction.final_ref(quality_ref)
            final_refs["checkpoint"] = transaction.final_ref(checkpoint_ref)
            manifest_path = transaction.reserve_output(
                "manifest",
                artifact_type="composite_manifest",
                schema_version=COMPOSITE_MANIFEST_SCHEMA_VERSION,
                relative_path="payload.json",
                partition_keys=context.partition_keys,
                row_count=1,
                quality_flags=frozen.raw_inputs.quality_flags,
            )
            manifest = {
                "schema_version": COMPOSITE_MANIFEST_SCHEMA_VERSION,
                "engine": STAGE_NAME,
                "engine_version": STAGE_VERSION,
                "run_id": run_id,
                "stage_run_id": stage_run_id,
                "config": config,
                "config_hash": frozen.resolved.config_hash,
                "base_identity_hash": frozen.base_identity_hash,
                "artifact_identity_hash": frozen.artifact_identity_hash,
                "rules_hash": frozen.resolved.rules_hash,
                "confirmation_hash": frozen.resolved.confirmation_hash,
                "feature_set_ref": frozen.raw_inputs.feature_set_ref,
                "feature_set_hash": frozen.raw_inputs.feature_set_hash,
                "scope": config["scope"],
                "base_detectors": [item.to_dict() for item in frozen.base_detectors],
                "step7_inputs": [item.to_dict() for item in frozen.step7_inputs],
                "input_hashes": frozen.input_hashes,
                "quality_flags": list(frozen.raw_inputs.quality_flags),
                "pre_scope_replay": [
                    {
                        "instrument_id": group.instrument_id,
                        "trade_date": group.trade_date,
                        "session_id": group.session_id,
                        "replay_start": time_text(group.replay_start),
                        "scope_start": time_text(group.scope_start),
                        "scope_end": time_text(group.scope_end),
                    }
                    for group in groups
                ],
                "artifacts": {
                    alias: ref.to_dict() for alias, ref in final_refs.items()
                },
                "counts": counts,
                "resource": {
                    "max_batch_rows": max_batch,
                    "max_grids_per_partition": max_grids,
                    "grids_processed": checkpoint["grids_processed"],
                    "partition_count": len(groups),
                    "elapsed_ms": round((time.perf_counter() - started) * 1000, 3),
                },
                "numerical_tolerance": {
                    "policy": "exact_comparison",
                    "value": 0.0,
                },
            }
            manifest_path.write_text(canonical_json(manifest) + "\n", encoding="utf-8")
            manifest_ref = transaction.register_output("manifest")
            transaction.prepare(
                StageResult(
                    artifacts={
                        **refs,
                        "quality": quality_ref,
                        "checkpoint": checkpoint_ref,
                        "manifest": manifest_ref,
                    },
                    metrics={
                        **counts,
                        "grids": checkpoint["grids_processed"],
                        "partitions": len(groups),
                    },
                    warnings=frozen.raw_inputs.quality_flags,
                ),
                code_revision,
            )
            published = transaction.publish(preserve_invalid=True)
            if fault_hook is not None:
                fault_hook(
                    "after_publish_before_db_commit",
                    {
                        "run_id": run_id,
                        "stage_run_id": stage_run_id,
                        "artifacts": {
                            alias: ref.to_dict() for alias, ref in published.items()
                        },
                    },
                )
            registry.set_stage_complete(
                stage_run_id,
                StageStatus.SUCCEEDED,
                artifacts=published,
                metrics={
                    **counts,
                    "grids": checkpoint["grids_processed"],
                    "partitions": len(groups),
                    "elapsed_ms": round((time.perf_counter() - started) * 1000, 3),
                },
                warnings=frozen.raw_inputs.quality_flags,
                duration_ms=round((time.perf_counter() - started) * 1000, 3),
            )
            registry.finish_run(run_id, "COMPLETE")
            return {
                "schema_version": COMPOSITE_RUN_RESULT_SCHEMA,
                "status": "COMPLETE",
                "run_id": run_id,
                "stage_run_id": stage_run_id,
                "artifacts": {
                    alias: ref.to_dict() for alias, ref in published.items()
                },
                "manifest": manifest,
                "elapsed_ms": round((time.perf_counter() - started) * 1000, 3),
            }
        except Exception:
            if published is None:
                transaction.abort()
            if published is None:
                current = registry.get_stage_run_by_id(stage_run_id)
                if current is not None and current["status"] == StageStatus.RUNNING.value:
                    registry.set_stage_failed(
                        stage_run_id,
                        error={"code": "COMPOSITE_EXECUTION_FAILED", "message": "composite execution failed"},
                        duration_ms=round((time.perf_counter() - started) * 1000, 3),
                    )
                    registry.finish_run(run_id, "FAILED")
            raise
    except Exception:
        if published is None:
            current = registry.get_stage_run_by_id(stage_run_id)
            if current is not None and current["status"] == StageStatus.RUNNING.value:
                registry.set_stage_failed(
                    stage_run_id,
                    error={
                        "code": "COMPOSITE_EXECUTION_FAILED",
                        "message": "composite execution failed",
                    },
                    duration_ms=round((time.perf_counter() - started) * 1000, 3),
                )
                registry.finish_run(run_id, "FAILED")
        raise
