"""Frozen falsification tests over Step10 discovery-cube artifacts."""

from __future__ import annotations

import argparse
import hashlib
import json
import math
import random
import time
from collections import defaultdict
from collections.abc import Mapping, Sequence
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from pathlib import Path
from statistics import mean
from types import SimpleNamespace
from typing import Any

import pyarrow as pa
import pyarrow.parquet as pq

from quantsage_discovery.core.artifacts import (
    ArtifactStore,
    artifact_path,
    hash_path,
)
from quantsage_discovery.core.errors import ArtifactValidationError
from quantsage_discovery.core.types import (
    ArtifactManifest,
    ArtifactRef,
    ResourceBudget,
    RunContext,
    StageResult,
)
from quantsage_discovery.core.utils import canonical_json
from quantsage_discovery.research.detectors.common import (
    DetectorConfigError,
    canonical_hash,
    iso_time,
    normalize_duration,
    require_object,
    required_text,
    strict_bool,
    strict_int,
    strict_number,
    time_text,
)

from .discovery_cube_schemas import (
    CUBE_CELL_SCHEMA,
    CUBE_CELL_SCHEMA_VERSION,
    CUBE_EVIDENCE_SCHEMA,
    CUBE_EVIDENCE_SCHEMA_VERSION,
    CUBE_RESULT_SCHEMA,
    CUBE_RESULT_SCHEMA_VERSION,
    CUBE_TRIAL_SCHEMA,
    CUBE_TRIAL_SCHEMA_VERSION,
)
from .falsification_schemas import (
    FALSIFICATION_EVIDENCE_SCHEMA,
    FALSIFICATION_EVIDENCE_SCHEMA_VERSION,
    FALSIFICATION_HOLDOUT_LEDGER_SCHEMA_VERSION,
    FALSIFICATION_MANIFEST_SCHEMA_VERSION,
    FALSIFICATION_QUALITY_SCHEMA_VERSION,
    FALSIFICATION_REGISTRY_SCHEMA_VERSION,
    FALSIFICATION_REPORT_SCHEMA,
    FALSIFICATION_REPORT_SCHEMA_VERSION,
    FALSIFICATION_TEST_SCHEMA,
    FALSIFICATION_TEST_SCHEMA_VERSION,
)

SCHEMA_VERSION = "falsification_validation_v1"
STAGE_NAME = "falsification_validation"
STAGE_VERSION = SCHEMA_VERSION

STATUSES = {
    "SUPPORTED_IN_SCOPE",
    "INCONCLUSIVE",
    "FALSIFIED_BY_TEST",
    "FAILED_REPLICATION",
    "INVALID_DATA",
    "NOT_TESTABLE",
}
SPLIT_ROLES = ("discovery", "development", "final_holdout")
_TABLE_SCHEMAS = {
    CUBE_TRIAL_SCHEMA_VERSION: CUBE_TRIAL_SCHEMA,
    CUBE_CELL_SCHEMA_VERSION: CUBE_CELL_SCHEMA,
    CUBE_RESULT_SCHEMA_VERSION: CUBE_RESULT_SCHEMA,
    CUBE_EVIDENCE_SCHEMA_VERSION: CUBE_EVIDENCE_SCHEMA,
}


class FalsificationConfigError(DetectorConfigError):
    """Invalid falsification configuration."""


class FalsificationDependencyError(DetectorConfigError):
    """Missing, mismatched or tampered upstream artifact."""


class FalsificationHoldoutError(FalsificationConfigError):
    """A final holdout was already consumed for the same hypothesis."""

    code = "HOLDOUT_ALREADY_USED"


class FalsificationResourceError(FalsificationConfigError):
    """Configured resource budget was exceeded."""


@dataclass(frozen=True)
class SplitWindow:
    role: str
    start: datetime
    end: datetime


@dataclass(frozen=True)
class SplitPolicy:
    windows: Mapping[str, SplitWindow]
    purge: timedelta
    embargo: timedelta


@dataclass(frozen=True)
class ExperimentSpec:
    hypothesis_id: str
    hypothesis_version: str
    cube_cell_ids: tuple[str, ...]
    search_family_id: str
    expected_effect: str
    alpha: float
    minimum_blocks: int


@dataclass(frozen=True)
class ResolvedFalsificationConfig:
    config: dict[str, Any]
    config_hash: str
    split_ref: dict[str, str]
    split_policy: SplitPolicy
    experiments: tuple[ExperimentSpec, ...]


@dataclass(frozen=True)
class FalsificationInputBindings:
    resolved: ResolvedFalsificationConfig
    refs: tuple[ArtifactRef, ...]
    input_hashes: dict[str, str]
    cube_run_id: str


@dataclass(frozen=True)
class Evidence:
    row: dict[str, Any]
    split_role: str
    date_key: str | None
    decision_time: datetime | None
    target_time: datetime | None
    value: float | None
    role: str


@dataclass(frozen=True)
class BlockEstimate:
    status: str
    reason_code: str | None
    reason: str | None
    effect: float | None
    ci_low: float | None
    ci_high: float | None
    p_value: float | None
    n_rows: int
    n_events: int
    n_controls: int
    n_unique_days: int
    n_blocks: int
    day_effects: tuple[float, ...]
    quality_flags: tuple[str, ...]


@dataclass(frozen=True)
class FalsificationExecution:
    registry: dict[str, Any]
    reports: tuple[dict[str, Any], ...]
    tests: tuple[dict[str, Any], ...]
    evidence: tuple[dict[str, Any], ...]
    quality: dict[str, Any]
    holdout_ledger: dict[str, Any]
    input_hashes: dict[str, str]
    input_refs: tuple[ArtifactRef, ...]
    time_min: str | None
    time_max: str | None


def _strict_hash(value: Any, path: str) -> str:
    text = required_text(value, path)
    if (
        not text.startswith("sha256:")
        or len(text) != 71
        or any(character not in "0123456789abcdef" for character in text[7:])
    ):
        raise FalsificationConfigError(f"{path} must be sha256:<64 lowercase hex>")
    return text


def _artifact_ref(value: Any, path: str) -> ArtifactRef:
    if not isinstance(value, Mapping):
        raise FalsificationConfigError(f"{path} must be an artifact ref object")
    try:
        ref = ArtifactRef.from_dict(value)
    except (TypeError, ValueError) as exc:
        raise FalsificationConfigError(f"{path} is an invalid artifact ref: {exc}") from exc
    if not ref.artifact_type or not ref.schema_version:
        raise FalsificationConfigError(
            f"{path} must include artifact_type and schema_version"
        )
    return ref


def _optional_artifact_ref(value: Any, path: str) -> ArtifactRef | None:
    return None if value is None else _artifact_ref(value, path)


def _normalize_ref(value: Any, path: str) -> dict[str, str]:
    row = require_object(
        value,
        required={"uri", "content_hash", "split_id"},
        optional=set(),
        path=path,
    )
    return {
        "uri": required_text(row["uri"], f"{path}.uri"),
        "content_hash": _strict_hash(row["content_hash"], f"{path}.content_hash"),
        "split_id": required_text(row["split_id"], f"{path}.split_id"),
    }


def _zero_or_positive_duration(value: Any, path: str) -> timedelta:
    if value in {"0s", "0m", "0h", "0ns", "0ms"}:
        return timedelta(0)
    return normalize_duration(value, path)


def _duration_text(value: timedelta) -> str:
    microseconds = (
        value.days * 86_400_000_000
        + value.seconds * 1_000_000
        + value.microseconds
    )
    return f"{microseconds * 1000}ns"


def _split_window(value: Any, role: str) -> SplitWindow:
    row = require_object(
        value,
        required={"start", "end"},
        optional=set(),
        path=f"split_policy.{role}",
    )
    start = iso_time(row["start"], f"split_policy.{role}.start")
    end = iso_time(row["end"], f"split_policy.{role}.end")
    if start >= end:
        raise FalsificationConfigError(
            f"split_policy.{role}.start must be earlier than end"
        )
    return SplitWindow(role, start, end)


def _resolve_split_policy(value: Any) -> SplitPolicy:
    row = require_object(
        value,
        required={"discovery", "development", "final_holdout"},
        optional={"purge", "embargo"},
        path="split_policy",
    )
    windows = {
        role: _split_window(row[role], role)
        for role in SPLIT_ROLES
    }
    purge = _zero_or_positive_duration(row.get("purge", "0s"), "split_policy.purge")
    embargo = _zero_or_positive_duration(
        row.get("embargo", "0s"), "split_policy.embargo"
    )
    discovery = windows["discovery"]
    development = windows["development"]
    holdout = windows["final_holdout"]
    if discovery.end + purge + embargo > development.start:
        raise FalsificationConfigError(
            "split policy leaves no purge/embargo gap between discovery and development"
        )
    if development.end + purge + embargo > holdout.start:
        raise FalsificationConfigError(
            "split policy leaves no purge/embargo gap between development and holdout"
        )
    return SplitPolicy(windows=windows, purge=purge, embargo=embargo)


def _verify_split_ref(split_ref: Mapping[str, Any], expected_id: str) -> dict[str, Any]:
    path = artifact_path(split_ref["uri"])
    if not path.is_file():
        raise FalsificationDependencyError(f"frozen split artifact is missing: {path}")
    if hash_path(path) != split_ref["content_hash"]:
        raise FalsificationDependencyError("frozen split artifact hash changed")
    try:
        document = json.loads(path.read_text(encoding="utf-8"))
    except (OSError, json.JSONDecodeError) as exc:
        raise FalsificationDependencyError(f"frozen split artifact is invalid: {exc}") from exc
    if document.get("split_id") != split_ref["split_id"]:
        raise FalsificationDependencyError(
            "split_ref.split_id disagrees with frozen split artifact"
        )
    if not isinstance(document.get("read_ranges"), list) or not document["read_ranges"]:
        raise FalsificationDependencyError(
            "frozen split artifact must contain non-empty read_ranges"
        )
    return document


def _experiment_spec(
    value: Any,
    index: int,
    *,
    default_family: str,
) -> ExperimentSpec:
    row = require_object(
        value,
        required={
            "hypothesis_id",
            "hypothesis_version",
            "cube_cell_ids",
            "expected_effect",
        },
        optional={"search_family_id", "alpha", "minimum_blocks"},
        path=f"experiments[{index}]",
    )
    cell_ids = row["cube_cell_ids"]
    if not isinstance(cell_ids, list) or not cell_ids:
        raise FalsificationConfigError(
            f"experiments[{index}].cube_cell_ids must be a non-empty array"
        )
    cell_ids = [
        required_text(item, f"experiments[{index}].cube_cell_ids[]")
        for item in cell_ids
    ]
    if len(set(cell_ids)) != len(cell_ids):
        raise FalsificationConfigError(
            f"experiments[{index}].cube_cell_ids must be unique"
        )
    expected = required_text(
        row["expected_effect"], f"experiments[{index}].expected_effect"
    )
    if expected not in {"positive", "negative", "nonzero"}:
        raise FalsificationConfigError(
            f"experiments[{index}].expected_effect must be positive, negative, or nonzero"
        )
    alpha = strict_number(
        row.get("alpha", 0.05),
        f"experiments[{index}].alpha",
        minimum=0.0,
        exclusive_minimum=True,
        maximum=1.0,
    )
    minimum_blocks = strict_int(
        row.get("minimum_blocks", 3),
        f"experiments[{index}].minimum_blocks",
        minimum=2,
    )
    family = required_text(
        row.get("search_family_id", default_family),
        f"experiments[{index}].search_family_id",
    )
    return ExperimentSpec(
        hypothesis_id=required_text(
            row["hypothesis_id"], f"experiments[{index}].hypothesis_id"
        ),
        hypothesis_version=required_text(
            row["hypothesis_version"],
            f"experiments[{index}].hypothesis_version",
        ),
        cube_cell_ids=tuple(cell_ids),
        search_family_id=family,
        expected_effect=expected,
        alpha=alpha,
        minimum_blocks=minimum_blocks,
    )


def _resolve_falsification_config_impl(
    document: Mapping[str, Any],
) -> ResolvedFalsificationConfig:
    """Resolve strict ``falsification_validation_v1`` configuration."""
    if not isinstance(document, Mapping):
        raise FalsificationConfigError("falsification config must be an object")
    if (
        "falsification_validation" in document
        and set(document) != {"falsification_validation"}
    ):
        raise FalsificationConfigError(
            "falsification_validation must be the only root config field"
        )
    raw = document.get("falsification_validation", document)
    raw = require_object(
        raw,
        required={
            "schema_version",
            "enabled",
            "evaluation_mode",
            "cube_manifest_ref",
            "cube_trials_ref",
            "cube_cells_ref",
            "cube_results_ref",
            "discovery_evidence_ref",
            "split_ref",
            "split_policy",
            "search_family_id",
            "experiments",
            "multiple_testing",
            "availability_mode",
            "missing_dependencies",
        },
        optional={
            "development_evidence_ref",
            "holdout_evidence_ref",
            "placebo_evidence_ref",
            "prior_holdout_ledger_ref",
            "resource_budget",
            "seed",
        },
        path="falsification_validation",
    )
    if raw["schema_version"] != SCHEMA_VERSION:
        raise FalsificationConfigError(f"schema_version must be {SCHEMA_VERSION}")
    if not strict_bool(raw["enabled"], "enabled"):
        raise FalsificationConfigError("enabled must be true for execution")
    mode = required_text(raw["evaluation_mode"], "evaluation_mode")
    if mode not in {"report_only", "full"}:
        raise FalsificationConfigError("evaluation_mode must be report_only or full")
    if raw["availability_mode"] != "research_only":
        raise FalsificationConfigError("availability_mode must be research_only")
    if raw["missing_dependencies"] != "error":
        raise FalsificationConfigError("missing_dependencies must be error")

    split_ref = _normalize_ref(raw["split_ref"], "split_ref")
    _verify_split_ref(split_ref, split_ref["split_id"])
    split_policy = _resolve_split_policy(raw["split_policy"])

    search_family_id = required_text(
        raw["search_family_id"], "search_family_id"
    )
    experiments_raw = raw["experiments"]
    if not isinstance(experiments_raw, list) or not experiments_raw:
        raise FalsificationConfigError("experiments must be a non-empty array")
    experiments = tuple(
        _experiment_spec(
            item,
            index,
            default_family=search_family_id,
        )
        for index, item in enumerate(experiments_raw)
    )
    if len({item.hypothesis_id for item in experiments}) != len(experiments):
        raise FalsificationConfigError("hypothesis_id values must be unique")
    all_cells = [
        cell_id
        for experiment in experiments
        for cell_id in experiment.cube_cell_ids
    ]
    if len(set(all_cells)) != len(all_cells):
        raise FalsificationConfigError(
            "cube cells cannot be assigned to more than one experiment"
        )

    multiple = require_object(
        raw["multiple_testing"],
        required={"method", "family_alpha"},
        optional=set(),
        path="multiple_testing",
    )
    method = required_text(multiple["method"], "multiple_testing.method")
    if method != "benjamini_hochberg":
        raise FalsificationConfigError(
            "multiple_testing.method must be benjamini_hochberg"
        )
    family_alpha = strict_number(
        multiple["family_alpha"],
        "multiple_testing.family_alpha",
        minimum=0.0,
        exclusive_minimum=True,
        maximum=1.0,
    )
    budget_raw = require_object(
        raw.get("resource_budget", {}),
        required=set(),
        optional={
            "max_hypotheses",
            "max_rows",
            "max_bootstrap_iterations",
        },
        path="resource_budget",
    )
    budget = {
        "max_hypotheses": strict_int(
            budget_raw.get("max_hypotheses", 256),
            "resource_budget.max_hypotheses",
            minimum=1,
        ),
        "max_rows": strict_int(
            budget_raw.get("max_rows", 5_000_000),
            "resource_budget.max_rows",
            minimum=1,
        ),
        "max_bootstrap_iterations": strict_int(
            budget_raw.get("max_bootstrap_iterations", 1_000),
            "resource_budget.max_bootstrap_iterations",
            minimum=100,
        ),
    }
    if len(experiments) > budget["max_hypotheses"]:
        raise FalsificationResourceError(
            "experiment count exceeds max_hypotheses"
        )

    cube_manifest_ref = _artifact_ref(
        raw["cube_manifest_ref"], "cube_manifest_ref"
    )
    cube_trials_ref = _artifact_ref(raw["cube_trials_ref"], "cube_trials_ref")
    cube_cells_ref = _artifact_ref(raw["cube_cells_ref"], "cube_cells_ref")
    cube_results_ref = _artifact_ref(raw["cube_results_ref"], "cube_results_ref")
    discovery_ref = _artifact_ref(
        raw["discovery_evidence_ref"], "discovery_evidence_ref"
    )
    development_ref = _optional_artifact_ref(
        raw.get("development_evidence_ref"), "development_evidence_ref"
    )
    holdout_ref = _optional_artifact_ref(
        raw.get("holdout_evidence_ref"), "holdout_evidence_ref"
    )
    placebo_ref = _optional_artifact_ref(
        raw.get("placebo_evidence_ref"), "placebo_evidence_ref"
    )
    prior_ledger_ref = _optional_artifact_ref(
        raw.get("prior_holdout_ledger_ref"), "prior_holdout_ledger_ref"
    )
    if mode == "full" and development_ref is None:
        raise FalsificationConfigError(
            "development_evidence_ref is required for full evaluation"
        )
    if mode == "full" and holdout_ref is None:
        raise FalsificationConfigError(
            "holdout_evidence_ref is required for full evaluation"
        )
    if mode == "full" and placebo_ref is None:
        raise FalsificationConfigError(
            "placebo_evidence_ref is required for full evaluation"
        )
    if mode == "report_only" and any(
        ref is not None
        for ref in (development_ref, holdout_ref, placebo_ref, prior_ledger_ref)
    ):
        raise FalsificationConfigError(
            "report_only cannot consume development, holdout, placebo, or holdout ledger inputs"
        )

    normalized = {
        "schema_version": SCHEMA_VERSION,
        "enabled": True,
        "evaluation_mode": mode,
        "cube_manifest_ref": cube_manifest_ref.to_dict(),
        "cube_trials_ref": cube_trials_ref.to_dict(),
        "cube_cells_ref": cube_cells_ref.to_dict(),
        "cube_results_ref": cube_results_ref.to_dict(),
        "discovery_evidence_ref": discovery_ref.to_dict(),
        **(
            {"development_evidence_ref": development_ref.to_dict()}
            if development_ref is not None
            else {}
        ),
        **(
            {"holdout_evidence_ref": holdout_ref.to_dict()}
            if holdout_ref is not None
            else {}
        ),
        **(
            {"placebo_evidence_ref": placebo_ref.to_dict()}
            if placebo_ref is not None
            else {}
        ),
        **(
            {"prior_holdout_ledger_ref": prior_ledger_ref.to_dict()}
            if prior_ledger_ref is not None
            else {}
        ),
        "split_ref": split_ref,
        "split_policy": {
            **{
                role: {
                    "start": time_text(split_policy.windows[role].start),
                    "end": time_text(split_policy.windows[role].end),
                }
                for role in SPLIT_ROLES
            },
            "purge": _duration_text(split_policy.purge),
            "embargo": _duration_text(split_policy.embargo),
        },
        "search_family_id": search_family_id,
        "experiments": [
            {
                "hypothesis_id": item.hypothesis_id,
                "hypothesis_version": item.hypothesis_version,
                "cube_cell_ids": list(item.cube_cell_ids),
                "search_family_id": item.search_family_id,
                "expected_effect": item.expected_effect,
                "alpha": item.alpha,
                "minimum_blocks": item.minimum_blocks,
            }
            for item in experiments
        ],
        "multiple_testing": {
            "method": method,
            "family_alpha": family_alpha,
        },
        "resource_budget": budget,
        "seed": strict_int(raw.get("seed", 42), "seed", minimum=0),
        "availability_mode": "research_only",
        "missing_dependencies": "error",
    }
    return ResolvedFalsificationConfig(
        config=normalized,
        config_hash=canonical_hash(normalized),
        split_ref=split_ref,
        split_policy=split_policy,
        experiments=experiments,
    )


def resolve_falsification_config(
    document: Mapping[str, Any],
) -> ResolvedFalsificationConfig:
    try:
        return _resolve_falsification_config_impl(document)
    except FalsificationConfigError:
        raise
    except DetectorConfigError as exc:
        raise FalsificationConfigError(str(exc)) from exc


def _verify_ref(ref: ArtifactRef) -> tuple[ArtifactManifest, Path]:
    path = artifact_path(ref.uri)
    if not path.is_file():
        raise FalsificationDependencyError(
            f"input artifact is missing: {path}"
        )
    actual = hash_path(path)
    if actual != ref.content_hash:
        raise FalsificationDependencyError(
            f"input artifact content hash changed: {ref.artifact_id}"
        )
    if not ref.manifest_uri:
        raise FalsificationDependencyError(
            f"input artifact has no manifest URI: {ref.artifact_id}"
        )
    manifest_path = artifact_path(ref.manifest_uri)
    if not manifest_path.is_file():
        raise FalsificationDependencyError(
            f"input artifact manifest is missing: {manifest_path}"
        )
    try:
        manifest = ArtifactManifest.from_dict(
            json.loads(manifest_path.read_text(encoding="utf-8"))
        )
    except Exception as exc:
        raise FalsificationDependencyError(
            f"cannot read input artifact manifest: {exc}"
        ) from exc
    for name, expected in (
        ("artifact_id", ref.artifact_id),
        ("artifact_type", ref.artifact_type),
        ("schema_version", ref.schema_version),
        ("uri", ref.uri),
        ("content_hash", ref.content_hash),
    ):
        if getattr(manifest, name) != expected:
            raise FalsificationDependencyError(
                f"input manifest {name} disagrees with artifact ref"
            )
    return manifest, path


def _read_json_ref(ref: ArtifactRef) -> tuple[ArtifactManifest, dict[str, Any]]:
    manifest, path = _verify_ref(ref)
    try:
        document = json.loads(path.read_text(encoding="utf-8"))
    except (OSError, json.JSONDecodeError) as exc:
        raise FalsificationDependencyError(
            f"input artifact is not valid JSON: {exc}"
        ) from exc
    if not isinstance(document, dict):
        raise FalsificationDependencyError("input JSON artifact must be an object")
    return manifest, document


def _read_table_ref(ref: ArtifactRef) -> tuple[ArtifactManifest, list[dict[str, Any]]]:
    manifest, path = _verify_ref(ref)
    try:
        table = pq.read_table(path)
    except Exception as exc:
        raise FalsificationDependencyError(
            f"cannot read input Parquet artifact: {exc}"
        ) from exc
    expected = _TABLE_SCHEMAS.get(ref.schema_version)
    if expected is not None and not table.schema.equals(expected, check_metadata=False):
        raise FalsificationDependencyError(
            f"input Parquet schema does not match {ref.schema_version}"
        )
    return manifest, table.to_pylist()


def _input_refs_from_config(config: Mapping[str, Any]) -> tuple[ArtifactRef, ...]:
    keys = (
        "cube_manifest_ref",
        "cube_trials_ref",
        "cube_cells_ref",
        "cube_results_ref",
        "discovery_evidence_ref",
        "development_evidence_ref",
        "holdout_evidence_ref",
        "placebo_evidence_ref",
        "prior_holdout_ledger_ref",
    )
    refs = tuple(
        _artifact_ref(config[key], key)
        for key in keys
        if key in config
    )
    identities: dict[str, str] = {}
    for ref in refs:
        previous = identities.setdefault(ref.artifact_id, ref.content_hash)
        if previous != ref.content_hash:
            raise FalsificationConfigError(
                "one artifact_id cannot bind two different content hashes"
            )
    return refs


def prepare_falsification_inputs(
    document: Mapping[str, Any],
) -> FalsificationInputBindings:
    """Verify frozen dependencies without parsing holdout observations early."""
    resolved = resolve_falsification_config(document)
    config = resolved.config
    refs = _input_refs_from_config(config)
    by_key = {
        key: _artifact_ref(config[key], key)
        for key in (
            "cube_manifest_ref",
            "cube_trials_ref",
            "cube_cells_ref",
            "cube_results_ref",
            "discovery_evidence_ref",
            "development_evidence_ref",
            "holdout_evidence_ref",
            "placebo_evidence_ref",
            "prior_holdout_ledger_ref",
        )
        if key in config
    }

    def verify(key: str) -> ArtifactManifest:
        manifest, _ = _verify_ref(by_key[key])
        if (
            manifest.split_id
            and manifest.split_id != config["split_ref"]["split_id"]
        ):
            raise FalsificationDependencyError(
                "input artifact split_id disagrees with frozen split"
            )
        return manifest

    for key in (
        "cube_trials_ref",
        "cube_cells_ref",
        "cube_results_ref",
        "discovery_evidence_ref",
        "development_evidence_ref",
    ):
        if key in by_key:
            verify(key)

    cube_manifest, cube_document = _read_json_ref(by_key["cube_manifest_ref"])
    if (
        cube_manifest.split_id
        and cube_manifest.split_id != config["split_ref"]["split_id"]
    ):
        raise FalsificationDependencyError(
            "input artifact split_id disagrees with frozen split"
        )
    cube_run_id = cube_document.get("run_id")
    if not isinstance(cube_run_id, str) or not cube_run_id.strip():
        raise FalsificationDependencyError(
            "cube manifest has no run_id"
        )

    prior_used: set[tuple[str, str]] = set()
    if "prior_holdout_ledger_ref" in by_key:
        _, prior_ledger = _read_json_ref(by_key["prior_holdout_ledger_ref"])
        prior_used = _ledger_used(prior_ledger)
    if config["evaluation_mode"] == "full":
        reused = [
            item.hypothesis_id
            for item in resolved.experiments
            if (item.hypothesis_id, config["split_ref"]["split_id"]) in prior_used
        ]
        if reused:
            raise FalsificationHoldoutError(
                "final holdout was already used for: " + ", ".join(sorted(reused))
            )

    for key in ("holdout_evidence_ref", "placebo_evidence_ref"):
        if key in by_key:
            verify(key)

    return FalsificationInputBindings(
        resolved=resolved,
        refs=refs,
        input_hashes={
            ref.artifact_id: ref.content_hash for ref in refs
        },
        cube_run_id=cube_run_id,
    )


def _experiment_alpha(config: ResolvedFalsificationConfig, experiment_id: str) -> float:
    return next(
        item.alpha
        for item in config.experiments
        if item.hypothesis_id == experiment_id
    )


def _in_split(
    *,
    role: str,
    decision_time: datetime | None,
    target_time: datetime | None,
    policy: SplitPolicy,
) -> tuple[bool, str | None]:
    if decision_time is None or target_time is None:
        return False, "MISSING_DECISION_OR_TARGET_TIME"
    window = policy.windows[role]
    reserve = policy.purge if role != "final_holdout" else timedelta(0)
    if decision_time < window.start:
        return False, "BEFORE_SPLIT_START"
    if target_time >= window.end - reserve:
        return False, "CROSSES_SPLIT_BOUNDARY"
    if role != "final_holdout" and decision_time >= window.end:
        return False, "AFTER_SPLIT_END"
    return True, None


def _parse_optional_time(value: Any, path: str) -> datetime | None:
    if value is None:
        return None
    return iso_time(value, path)


def _normalise_evidence_rows(
    rows: Sequence[Mapping[str, Any]],
    *,
    role: str,
    policy: SplitPolicy,
) -> tuple[Evidence, ...]:
    output: list[Evidence] = []
    for index, row in enumerate(rows):
        decision = _parse_optional_time(
            row.get("decision_time") or row.get("event_time"),
            f"evidence[{index}].decision_time",
        )
        target = _parse_optional_time(
            row.get("target_time"), f"evidence[{index}].target_time"
        )
        valid, _ = _in_split(
            role=role,
            decision_time=decision,
            target_time=target,
            policy=policy,
        )
        value = row.get("outcome_value")
        numeric = None
        if value is not None and not isinstance(value, bool):
            try:
                numeric = float(value)
            except (TypeError, ValueError):
                numeric = None
            if numeric is not None and not math.isfinite(numeric):
                numeric = None
        elif isinstance(value, bool):
            numeric = 1.0 if value else 0.0
        evidence_role = str(
            row.get("evidence_role")
            or row.get("role")
            or "event_outcome"
        ).lower()
        if "placebo" in evidence_role:
            normalized_role = "placebo"
        elif "control" in evidence_role:
            normalized_role = "control"
        else:
            normalized_role = "event"
        if not valid:
            continue
        output.append(
            Evidence(
                row=dict(row),
                split_role=role,
                date_key=(
                    str(row.get("trade_date"))
                    if row.get("trade_date") is not None
                    else decision.date().isoformat() if decision is not None else None
                ),
                decision_time=decision,
                target_time=target,
                value=numeric,
                role=normalized_role,
            )
        )
    return tuple(output)


def _block_effects(
    rows: Sequence[Evidence],
    *,
    value_role: str,
) -> dict[str, float]:
    grouped: dict[str, dict[str, list[float]]] = defaultdict(
        lambda: {"event": [], "control": [], "placebo": []}
    )
    for row in rows:
        if row.value is None or row.date_key is None:
            continue
        grouped[row.date_key][row.role].append(row.value)
    effects: dict[str, float] = {}
    for day, values in grouped.items():
        if not values["event"] or not values[value_role]:
            continue
        effects[day] = mean(values["event"]) - mean(values[value_role])
    return effects


def _mean_or_none(values: Sequence[float]) -> float | None:
    return mean(values) if values else None


def _percentile(values: Sequence[float], probability: float) -> float:
    ordered = sorted(values)
    if not ordered:
        raise ValueError("percentile requires values")
    position = (len(ordered) - 1) * probability
    lower = math.floor(position)
    upper = math.ceil(position)
    if lower == upper:
        return ordered[lower]
    fraction = position - lower
    return ordered[lower] * (1 - fraction) + ordered[upper] * fraction


def _bootstrap(
    effects: Sequence[float],
    *,
    seed: int,
    iterations: int,
    role: str,
) -> tuple[float, float, float]:
    generator = random.Random(f"{seed}:{role}:bootstrap")
    n = len(effects)
    samples = []
    for _ in range(iterations):
        resampled = [
            effects[generator.randrange(n)]
            for _ in range(n)
        ]
        samples.append(mean(resampled))
    return (
        mean(samples),
        _percentile(samples, 0.025),
        _percentile(samples, 0.975),
    )


def _permutation_p(
    effects: Sequence[float],
    *,
    seed: int,
    iterations: int,
    role: str,
) -> float:
    observed = abs(mean(effects))
    if len(effects) <= 15:
        exceed = 0
        total = 1 << len(effects)
        for mask in range(total):
            null = mean([
                value if mask & (1 << index) else -value
                for index, value in enumerate(effects)
            ])
            exceed += abs(null) >= observed
        return exceed / total
    generator = random.Random(f"{seed}:{role}:permutation")
    exceed = 0
    for _ in range(iterations):
        null = mean([
            value if generator.random() >= 0.5 else -value
            for value in effects
        ])
        exceed += abs(null) >= observed
    return (exceed + 1) / (iterations + 1)


def _estimate(
    rows: Sequence[Evidence],
    *,
    seed: int,
    iterations: int,
    role: str,
    minimum_blocks: int,
    value_role: str = "control",
) -> BlockEstimate:
    if not rows:
        return BlockEstimate(
            "NOT_TESTABLE",
            "NO_EVIDENCE_ROWS",
            "No eligible evidence rows",
            None,
            None,
            None,
            None,
            0,
            0,
            0,
            0,
            0,
            (),
            ("research_only",),
        )
    validity = [
        str(row.row.get("status"))
        for row in rows
        if row.row.get("status") is not None
    ]
    if any(value.upper() in {"INVALID", "INVALID_DATA"} for value in validity):
        return BlockEstimate(
            "INVALID_DATA",
            "INVALID_DATA",
            "Evidence contains invalid rows",
            None,
            None,
            None,
            None,
            len(rows),
            sum(row.role == "event" for row in rows),
            sum(row.role == value_role for row in rows),
            len({row.date_key for row in rows if row.date_key}),
            0,
            (),
            ("invalid_evidence",),
        )
    day_effects = _block_effects(rows, value_role=value_role)
    n_days = len(day_effects)
    if n_days < minimum_blocks:
        return BlockEstimate(
            "NOT_TESTABLE",
            "INSUFFICIENT_BLOCKS",
            f"Need at least {minimum_blocks} independent trading days",
            None,
            None,
            None,
            None,
            len(rows),
            sum(row.role == "event" for row in rows),
            sum(row.role == value_role for row in rows),
            n_days,
            n_days,
            (),
            ("research_only",),
        )
    values = tuple(day_effects[day] for day in sorted(day_effects))
    observed = mean(values)
    _, low, high = _bootstrap(
        values,
        seed=seed,
        iterations=iterations,
        role=role,
    )
    p_value = _permutation_p(
        values,
        seed=seed,
        iterations=iterations,
        role=role,
    )
    return BlockEstimate(
        "TESTED",
        None,
        None,
        observed,
        low,
        high,
        p_value,
        len(rows),
        sum(row.role == "event" for row in rows),
        sum(row.role == value_role for row in rows),
        n_days,
        n_days,
        values,
        (),
    )


def _bh_adjust(p_values: Mapping[str, float]) -> dict[str, float]:
    ordered = sorted(p_values.items(), key=lambda item: (item[1], item[0]))
    count = len(ordered)
    result: dict[str, float] = {}
    previous = 1.0
    for reverse_index, (key, value) in enumerate(reversed(ordered), start=1):
        rank = count - reverse_index + 1
        adjusted = min(previous, value * count / rank)
        result[key] = min(1.0, adjusted)
        previous = result[key]
    return result


def _effect_matches_direction(effect: float | None, expected: str) -> bool:
    if effect is None:
        return False
    if expected == "positive":
        return effect > 0
    if expected == "negative":
        return effect < 0
    return effect != 0


def _sign_match(left: float | None, right: float | None) -> bool:
    if left is None or right is None:
        return False
    return (left > 0 and right > 0) or (left < 0 and right < 0)


def _hypothesis_cell_map(
    cells: Sequence[Mapping[str, Any]],
) -> dict[str, set[str]]:
    result: dict[str, set[str]] = defaultdict(set)
    for row in cells:
        if row.get("hypothesis_id") and row.get("cube_cell_id"):
            result[str(row["hypothesis_id"])].add(str(row["cube_cell_id"]))
    return result


def _report_id(
    config_hash: str,
    split_id: str,
    experiment: ExperimentSpec,
) -> str:
    digest = canonical_hash({
        "config_hash": config_hash,
        "hypothesis_id": experiment.hypothesis_id,
        "hypothesis_version": experiment.hypothesis_version,
        "split_id": split_id,
    }).removeprefix("sha256:")
    return f"falsification_report_{digest[:24]}"


def _test_id(report_id: str, test_kind: str, split_role: str) -> str:
    digest = canonical_hash({
        "report_id": report_id,
        "test_kind": test_kind,
        "split_role": split_role,
    }).removeprefix("sha256:")
    return f"falsification_test_{digest[:24]}"


def _evidence_id(
    report_id: str,
    row: Evidence,
    index: int,
) -> str:
    digest = canonical_hash({
        "report_id": report_id,
        "split_role": row.split_role,
        "role": row.role,
        "target": time_text(row.target_time) if row.target_time else None,
        "box": row.row.get("box"),
        "index": index,
    }).removeprefix("sha256:")
    return f"falsification_evidence_{digest[:24]}"


def _trial_counts(
    trials: Sequence[Mapping[str, Any]],
) -> dict[str, int]:
    grouped: dict[str, set[str]] = defaultdict(set)
    for row in trials:
        family = row.get("search_family_id")
        trial_id = row.get("trial_id")
        if family and trial_id:
            grouped[str(family)].add(str(trial_id))
    return {family: len(values) for family, values in grouped.items()}


def _ledger_used(
    document: Mapping[str, Any],
) -> set[tuple[str, str]]:
    used = document.get("used_hypotheses")
    if used is None:
        return set()
    if not isinstance(used, list):
        raise FalsificationDependencyError(
            "prior holdout ledger used_hypotheses must be an array"
        )
    output = set()
    for item in used:
        if not isinstance(item, Mapping):
            raise FalsificationDependencyError(
                "prior holdout ledger entries must be objects"
            )
        output.add(
            (
                required_text(item.get("hypothesis_id"), "ledger.hypothesis_id"),
                required_text(item.get("split_id"), "ledger.split_id"),
            )
        )
    return output


def execute_falsification(
    document: Mapping[str, Any],
    *,
    code_revision: str = "falsification_validation_v1",
    fault_hook=None,
) -> FalsificationExecution:
    """Run deterministic, split-aware falsification without writing artifacts."""
    bindings = prepare_falsification_inputs(document)
    resolved = bindings.resolved
    config = resolved.config
    seed = int(config["seed"])
    iterations = int(config["resource_budget"]["max_bootstrap_iterations"])
    max_rows = int(config["resource_budget"]["max_rows"])

    cube_manifest_ref = _artifact_ref(config["cube_manifest_ref"], "cube_manifest_ref")
    cube_trials_ref = _artifact_ref(config["cube_trials_ref"], "cube_trials_ref")
    cube_cells_ref = _artifact_ref(config["cube_cells_ref"], "cube_cells_ref")
    cube_results_ref = _artifact_ref(config["cube_results_ref"], "cube_results_ref")
    discovery_ref = _artifact_ref(
        config["discovery_evidence_ref"], "discovery_evidence_ref"
    )
    development_ref = _optional_artifact_ref(
        config.get("development_evidence_ref"), "development_evidence_ref"
    )
    holdout_ref = _optional_artifact_ref(
        config.get("holdout_evidence_ref"), "holdout_evidence_ref"
    )
    placebo_ref = _optional_artifact_ref(
        config.get("placebo_evidence_ref"), "placebo_evidence_ref"
    )
    prior_ledger_ref = _optional_artifact_ref(
        config.get("prior_holdout_ledger_ref"), "prior_holdout_ledger_ref"
    )
    input_refs = bindings.refs
    input_hashes = dict(bindings.input_hashes)
    cube_manifest, cube_manifest_doc = _read_json_ref(cube_manifest_ref)
    trials_manifest, trials = _read_table_ref(cube_trials_ref)
    cells_manifest, cells = _read_table_ref(cube_cells_ref)
    results_manifest, _results = _read_table_ref(cube_results_ref)
    hypothesis_cells = _hypothesis_cell_map(cells)
    for experiment in resolved.experiments:
        known = hypothesis_cells.get(experiment.hypothesis_id, set())
        unknown = set(experiment.cube_cell_ids) - known
        if unknown:
            raise FalsificationDependencyError(
                f"experiment {experiment.hypothesis_id} references unknown cube cells: "
                f"{sorted(unknown)}"
            )
    if sum(len(item.cube_cell_ids) for item in resolved.experiments) > max_rows:
        raise FalsificationResourceError(
            "experiment rows exceed max_rows"
        )

    discovery_manifest, discovery_rows = _read_table_ref(discovery_ref)
    development_rows = (
        _read_table_ref(development_ref)[1]
        if development_ref is not None
        else []
    )
    for manifest in (
        cube_manifest,
        trials_manifest,
        cells_manifest,
        results_manifest,
        discovery_manifest,
    ):
        if manifest.split_id and manifest.split_id != config["split_ref"]["split_id"]:
            raise FalsificationDependencyError(
                "input artifact split_id disagrees with frozen split"
            )
    if cube_manifest_doc.get("run_id") is None:
        raise FalsificationDependencyError("cube manifest has no run_id")

    prior_ledger: dict[str, Any] = {
        "schema_version": FALSIFICATION_HOLDOUT_LEDGER_SCHEMA_VERSION,
        "used_hypotheses": [],
    }
    if prior_ledger_ref is not None:
        _, prior_ledger = _read_json_ref(prior_ledger_ref)

    holdout_rows = (
        _read_table_ref(holdout_ref)[1]
        if holdout_ref is not None
        else []
    )
    placebo_rows = (
        _read_table_ref(placebo_ref)[1]
        if placebo_ref is not None
        else []
    )
    total_rows = (
        len(discovery_rows)
        + len(development_rows)
        + len(holdout_rows)
        + len(placebo_rows)
    )
    if total_rows > max_rows:
        raise FalsificationResourceError(
            f"input rows {total_rows} exceed max_rows={max_rows}"
        )
    policy = resolved.split_policy
    discovery = _normalise_evidence_rows(
        discovery_rows, role="discovery", policy=policy
    )
    development = _normalise_evidence_rows(
        development_rows, role="development", policy=policy
    )
    holdout = _normalise_evidence_rows(
        holdout_rows, role="final_holdout", policy=policy
    )
    placebo = _normalise_evidence_rows(
        placebo_rows, role="final_holdout", policy=policy
    )

    trial_count = _trial_counts(trials)
    discovery_estimates: dict[str, BlockEstimate] = {}
    development_estimates: dict[str, BlockEstimate] = {}
    holdout_estimates: dict[str, BlockEstimate] = {}
    placebo_estimates: dict[str, BlockEstimate] = {}
    for experiment in resolved.experiments:
        cell_ids = set(experiment.cube_cell_ids)
        exp_discovery = [row for row in discovery if row.row.get("cube_cell_id") in cell_ids]
        exp_development = [row for row in development if row.row.get("cube_cell_id") in cell_ids]
        exp_holdout = [row for row in holdout if row.row.get("cube_cell_id") in cell_ids]
        exp_placebo = [row for row in placebo if row.row.get("cube_cell_id") in cell_ids]
        discovery_estimates[experiment.hypothesis_id] = _estimate(
            exp_discovery,
            seed=seed,
            iterations=iterations,
            role=f"discovery:{experiment.hypothesis_id}",
            minimum_blocks=experiment.minimum_blocks,
        )
        development_estimates[experiment.hypothesis_id] = _estimate(
            exp_development,
            seed=seed,
            iterations=iterations,
            role=f"development:{experiment.hypothesis_id}",
            minimum_blocks=experiment.minimum_blocks,
        )
        holdout_estimates[experiment.hypothesis_id] = _estimate(
            exp_holdout,
            seed=seed,
            iterations=iterations,
            role=f"holdout:{experiment.hypothesis_id}",
            minimum_blocks=experiment.minimum_blocks,
        )
        placebo_estimates[experiment.hypothesis_id] = _estimate(
            exp_placebo,
            seed=seed,
            iterations=iterations,
            role=f"placebo:{experiment.hypothesis_id}",
            minimum_blocks=experiment.minimum_blocks,
            value_role="placebo",
        )

    discovery_by_family: dict[str, dict[str, float]] = defaultdict(dict)
    holdout_by_family: dict[str, dict[str, float]] = defaultdict(dict)
    for experiment in resolved.experiments:
        discovery_value = discovery_estimates[
            experiment.hypothesis_id
        ].p_value
        if discovery_value is not None:
            discovery_by_family[experiment.search_family_id][
                experiment.hypothesis_id
            ] = discovery_value
        holdout_value = holdout_estimates[
            experiment.hypothesis_id
        ].p_value
        if holdout_value is not None:
            holdout_by_family[experiment.search_family_id][
                experiment.hypothesis_id
            ] = holdout_value
    adjusted_discovery = {
        hypothesis_id: adjusted
        for family in discovery_by_family.values()
        for hypothesis_id, adjusted in _bh_adjust(family).items()
    }
    adjusted_holdout = {
        hypothesis_id: adjusted
        for family in holdout_by_family.values()
        for hypothesis_id, adjusted in _bh_adjust(family).items()
    }
    family_alpha = float(config["multiple_testing"]["family_alpha"])
    now = datetime.now(UTC)
    reports: list[dict[str, Any]] = []
    test_rows: list[dict[str, Any]] = []
    evidence_rows: list[dict[str, Any]] = []
    heldout_seen: list[dict[str, Any]] = []
    for experiment in resolved.experiments:
        report_id = _report_id(
            resolved.config_hash,
            config["split_ref"]["split_id"],
            experiment,
        )
        d_est = discovery_estimates[experiment.hypothesis_id]
        h_est = holdout_estimates[experiment.hypothesis_id]
        v_est = development_estimates[experiment.hypothesis_id]
        p_est = placebo_estimates[experiment.hypothesis_id]
        d_q = adjusted_discovery.get(experiment.hypothesis_id)
        h_q = adjusted_holdout.get(experiment.hypothesis_id)
        reasons: list[str] = []
        status = "INCONCLUSIVE"
        if "INVALID_DATA" in {
            d_est.status,
            v_est.status,
            h_est.status,
            p_est.status,
        }:
            status = "INVALID_DATA"
            reasons.append("invalid_evidence")
        elif config["evaluation_mode"] == "report_only":
            status = "NOT_TESTABLE"
            reasons.append("EVALUATION_NOT_REQUESTED")
        elif d_est.status != "TESTED":
            status = "NOT_TESTABLE"
            reasons.append(d_est.reason_code or "DISCOVERY_NOT_TESTABLE")
        elif not _effect_matches_direction(d_est.effect, experiment.expected_effect):
            status = "INCONCLUSIVE"
            reasons.append("EFFECT_DIRECTION_NOT_SUPPORTED")
        elif h_est.status != "TESTED":
            status = "INCONCLUSIVE"
            reasons.append(h_est.reason_code or "HOLDOUT_NOT_TESTABLE")
        elif p_est.status != "TESTED":
            status = "INCONCLUSIVE"
            reasons.append("STRUCTURAL_PLACEBO_NOT_TESTABLE")
        elif (
            p_est.effect is not None
            and d_est.effect is not None
            and abs(p_est.effect) >= abs(d_est.effect)
        ):
            status = "FALSIFIED_BY_TEST"
            reasons.append("PLACEBO_EFFECT_MATCHES_OR_EXCEEDS_CANDIDATE")
        elif h_q is None or d_q is None:
            status = "INCONCLUSIVE"
            reasons.append("MULTIPLE_TESTING_NOT_ESTIMABLE")
        elif h_q > family_alpha and d_q <= family_alpha:
            status = "FAILED_REPLICATION"
            reasons.append("HOLDOUT_NOT_SIGNIFICANT")
        elif not _sign_match(d_est.effect, h_est.effect):
            status = "FAILED_REPLICATION"
            reasons.append("HOLDOUT_DIRECTION_REVERSED")
        elif d_q > family_alpha:
            status = "INCONCLUSIVE"
            reasons.append("MULTIPLE_TESTING_NOT_SIGNIFICANT")
        elif h_q <= family_alpha:
            status = "SUPPORTED_IN_SCOPE"
        else:
            status = "INCONCLUSIVE"
            reasons.append("NO_SUPPORTED_VERDICT")

        if status not in STATUSES:
            raise AssertionError(f"unexpected falsification status: {status}")
        cross_period = {
            "discovery": {
                "status": d_est.status,
                "effect": d_est.effect,
                "ci": [d_est.ci_low, d_est.ci_high],
                "p": d_est.p_value,
                "blocks": d_est.n_blocks,
            },
            "development": {
                "status": v_est.status,
                "effect": v_est.effect,
                "ci": [v_est.ci_low, v_est.ci_high],
                "p": v_est.p_value,
                "blocks": v_est.n_blocks,
            },
            "final_holdout": {
                "status": h_est.status,
                "effect": h_est.effect,
                "ci": [h_est.ci_low, h_est.ci_high],
                "p": h_est.p_value,
                "blocks": h_est.n_blocks,
            },
        }
        quality_flags = tuple(sorted({
            *d_est.quality_flags,
            *v_est.quality_flags,
            *h_est.quality_flags,
            *p_est.quality_flags,
        }))
        report = {
            "report_id": report_id,
            "hypothesis_id": experiment.hypothesis_id,
            "hypothesis_version": experiment.hypothesis_version,
            "search_family_id": experiment.search_family_id,
            "split_id": config["split_ref"]["split_id"],
            "status": status,
            "status_reason": ",".join(reasons) if reasons else None,
            "effect": d_est.effect,
            "ci_low": d_est.ci_low,
            "ci_high": d_est.ci_high,
            "p_value": d_est.p_value,
            "adjusted_p_value": d_q,
            "multiple_testing_method": "benjamini_hochberg",
            "discovery_effect": d_est.effect,
            "development_effect": v_est.effect,
            "holdout_effect": h_est.effect,
            "placebo_effect": p_est.effect,
            "n_rows": d_est.n_rows + v_est.n_rows + h_est.n_rows,
            "n_events": d_est.n_events + v_est.n_events + h_est.n_events,
            "n_controls": d_est.n_controls + v_est.n_controls + h_est.n_controls,
            "n_event_episodes": d_est.n_events + v_est.n_events + h_est.n_events,
            "n_unique_days": (
                d_est.n_unique_days + v_est.n_unique_days + h_est.n_unique_days
            ),
            "n_independent_blocks_est": (
                d_est.n_blocks + v_est.n_blocks + h_est.n_blocks
            ),
            "n_trials_in_family": trial_count.get(
                experiment.search_family_id,
                len(experiment.cube_cell_ids),
            ),
            "cross_period_json": canonical_json(cross_period),
            "limitations_json": canonical_json({
                "holdout_use": "one-time frozen split",
                "bootstrap": "trading-day block",
                "multiple_testing": "BH over hypotheses",
            }),
            "quality_flags": list(quality_flags),
            "input_refs": sorted(input_hashes),
            "created_at": now,
        }
        reports.append(report)
        if config["evaluation_mode"] == "full":
            heldout_seen.append({
                "hypothesis_id": experiment.hypothesis_id,
                "split_id": config["split_ref"]["split_id"],
                "first_used_at": time_text(now),
                "access_id": report_id,
            })

        for test_kind, split_role, estimate, adjusted in (
            ("statistical", "discovery", d_est, d_q),
            ("structural", "development", v_est, None),
            ("structural", "final_holdout", p_est, None),
            ("independent", "final_holdout", h_est, h_q),
        ):
            test_rows.append({
                "test_result_id": _test_id(report_id, test_kind, split_role),
                "report_id": report_id,
                "hypothesis_id": experiment.hypothesis_id,
                "test_kind": test_kind,
                "split_role": split_role,
                "method": (
                    "trading_day_block_bootstrap"
                    if test_kind == "statistical"
                    else "matched_control_placebo"
                    if test_kind == "structural" and split_role == "final_holdout"
                    else "frozen_holdout"
                ),
                "status": estimate.status,
                "effect": estimate.effect,
                "ci_low": estimate.ci_low,
                "ci_high": estimate.ci_high,
                "p_value": estimate.p_value,
                "adjusted_p_value": adjusted,
                "n_rows": estimate.n_rows,
                "n_events": estimate.n_events,
                "n_controls": estimate.n_controls,
                "n_unique_days": estimate.n_unique_days,
                "n_independent_blocks_est": estimate.n_blocks,
                "reason_code": estimate.reason_code,
                "reason": estimate.reason,
                "details_json": canonical_json({
                    "day_effects": list(estimate.day_effects),
                    "expected_effect": experiment.expected_effect,
                }),
                "quality_flags": list(estimate.quality_flags),
            })

        selected_evidence = [
            row for row in (*discovery, *development, *holdout, *placebo)
            if row.row.get("cube_cell_id") in set(experiment.cube_cell_ids)
        ]
        for index, row in enumerate(selected_evidence):
            evidence_rows.append({
                "evidence_id": _evidence_id(report_id, row, index),
                "report_id": report_id,
                "hypothesis_id": experiment.hypothesis_id,
                "cube_cell_id": row.row.get("cube_cell_id"),
                "split_role": row.split_role,
                "evidence_role": row.role,
                "trade_date": row.date_key,
                "decision_time": row.decision_time,
                "target_time": row.target_time,
                "outcome_value": row.value,
                "matched_control_ref": row.row.get("matched_control_ref"),
                "status": "AVAILABLE" if row.value is not None else "UNAVAILABLE",
                "source_ref": row.row.get("source_ref"),
                "quality_flags": list(row.row.get("quality_flags") or []),
                "details_json": canonical_json({
                    "source_row_ref": row.row.get("evidence_id"),
                }),
            })

    holdout_ledger = {
        "schema_version": FALSIFICATION_HOLDOUT_LEDGER_SCHEMA_VERSION,
        "used_hypotheses": [
            *prior_ledger.get("used_hypotheses", []),
            *heldout_seen,
        ],
    }
    quality = {
        "schema_version": FALSIFICATION_QUALITY_SCHEMA_VERSION,
        "report_count": len(reports),
        "status_counts": {
            status: sum(row["status"] == status for row in reports)
            for status in sorted(STATUSES)
        },
        "quality_flags": sorted({
            flag for row in reports for flag in row["quality_flags"]
        }),
        "holdout_used": config["evaluation_mode"] == "full",
        "holdout_access_ledger_written": config["evaluation_mode"] == "full",
        "multiple_testing": {
            "method": "benjamini_hochberg",
            "family_alpha": family_alpha,
        },
        "definitions": {
            "SUPPORTED_IN_SCOPE": "not refuted by the frozen tests in this scope",
            "INCONCLUSIVE": "cannot distinguish a supported effect from uncertainty",
            "FALSIFIED_BY_TEST": "a pre-registered falsifier triggered",
            "FAILED_REPLICATION": "the independent holdout did not reproduce the discovery effect",
        },
    }
    registry = {
        "schema_version": FALSIFICATION_REGISTRY_SCHEMA_VERSION,
        "config_hash": resolved.config_hash,
        "search_family_id": config["search_family_id"],
        "split_id": config["split_ref"]["split_id"],
        "experiment_ids": [
            item.hypothesis_id for item in resolved.experiments
        ],
        "reports": [
            {
                "report_id": row["report_id"],
                "hypothesis_id": row["hypothesis_id"],
                "status": row["status"],
            }
            for row in reports
        ],
        "holdout_ledger": holdout_ledger,
        "input_hashes": input_hashes,
    }
    if fault_hook is not None:
        fault_hook("after_execution", {"reports": len(reports)})
    time_min = min(
        (
            row["decision_time"]
            for row in evidence_rows
            if row.get("decision_time") is not None
        ),
        default=None,
    )
    time_max = max(
        (
            row["target_time"]
            for row in evidence_rows
            if row.get("target_time") is not None
        ),
        default=None,
    )
    return FalsificationExecution(
        registry=registry,
        reports=tuple(reports),
        tests=tuple(test_rows),
        evidence=tuple(evidence_rows),
        quality=quality,
        holdout_ledger=holdout_ledger,
        input_hashes=input_hashes,
        input_refs=input_refs,
        time_min=time_text(time_min) if time_min is not None else None,
        time_max=time_text(time_max) if time_max is not None else None,
    )


def _runtime_code_revision() -> str:
    source = Path(__file__).read_bytes()
    digest = hashlib.sha256(source).hexdigest()
    return f"falsification_validation_v1+source:{digest[:16]}"


def _store(root: Path) -> ArtifactStore:
    store = ArtifactStore(root)

    def json_validator(expected: str):
        def validate(path: Path) -> None:
            try:
                value = json.loads(path.read_text(encoding="utf-8"))
            except Exception as exc:
                raise ArtifactValidationError(
                    f"invalid falsification JSON artifact: {exc}"
                ) from exc
            if not isinstance(value, dict) or value.get("schema_version") != expected:
                raise ArtifactValidationError(
                    f"falsification JSON artifact must be {expected}"
                )

        return validate

    def parquet_validator(schema: pa.Schema):
        def validate(path: Path) -> None:
            if not pq.read_schema(path).equals(schema, check_metadata=False):
                raise ArtifactValidationError(
                    "falsification Parquet schema mismatch"
                )

        return validate

    store.register_validator(
        "falsification_report_table",
        FALSIFICATION_REPORT_SCHEMA_VERSION,
        parquet_validator(FALSIFICATION_REPORT_SCHEMA),
    )
    store.register_validator(
        "falsification_test_table",
        FALSIFICATION_TEST_SCHEMA_VERSION,
        parquet_validator(FALSIFICATION_TEST_SCHEMA),
    )
    store.register_validator(
        "falsification_evidence_table",
        FALSIFICATION_EVIDENCE_SCHEMA_VERSION,
        parquet_validator(FALSIFICATION_EVIDENCE_SCHEMA),
    )
    store.register_validator(
        "falsification_registry",
        FALSIFICATION_REGISTRY_SCHEMA_VERSION,
        json_validator(FALSIFICATION_REGISTRY_SCHEMA_VERSION),
    )
    store.register_validator(
        "falsification_holdout_ledger",
        FALSIFICATION_HOLDOUT_LEDGER_SCHEMA_VERSION,
        json_validator(FALSIFICATION_HOLDOUT_LEDGER_SCHEMA_VERSION),
    )
    store.register_validator(
        "falsification_quality_report",
        FALSIFICATION_QUALITY_SCHEMA_VERSION,
        json_validator(FALSIFICATION_QUALITY_SCHEMA_VERSION),
    )
    store.register_validator(
        "falsification_manifest",
        FALSIFICATION_MANIFEST_SCHEMA_VERSION,
        json_validator(FALSIFICATION_MANIFEST_SCHEMA_VERSION),
    )
    return store


def _write_table(
    transaction,
    alias: str,
    rows: Sequence[Mapping[str, Any]],
    *,
    artifact_type: str,
    schema_version: str,
    schema: pa.Schema,
    quality_flags: Sequence[str],
) -> ArtifactRef:
    path = transaction.reserve_output(
        alias,
        artifact_type=artifact_type,
        schema_version=schema_version,
        quality_flags=quality_flags,
        row_count=len(rows),
    )
    table = (
        pa.Table.from_pylist([dict(row) for row in rows], schema=schema)
        if rows
        else pa.Table.from_arrays(
            [pa.array([], type=field.type) for field in schema],
            schema=schema,
        )
    )
    pq.write_table(table, path, compression="zstd")
    return transaction.register_output(alias)


def _existing_bundle(
    *,
    store: ArtifactStore,
    run_id: str,
    stage_run_id: str,
) -> dict[str, Any] | None:
    root = store.root / "runs" / run_id / "stages" / stage_run_id / "artifacts"
    aliases = (
        "registry",
        "reports",
        "tests",
        "evidence",
        "holdout_ledger",
        "quality",
        "manifest",
    )
    if not all((root / alias / "manifest.json").is_file() for alias in aliases):
        return None
    refs: dict[str, ArtifactRef] = {}
    for alias in aliases:
        manifest = ArtifactManifest.from_dict(
            json.loads(
                (root / alias / "manifest.json").read_text(encoding="utf-8")
            )
        )
        ref = manifest.to_ref()
        store.verify(ref)
        refs[alias] = ref
    result_registry = json.loads(
        artifact_path(refs["registry"].uri).read_text(encoding="utf-8")
    )
    quality = json.loads(
        artifact_path(refs["quality"].uri).read_text(encoding="utf-8")
    )
    return {
        "schema_version": "falsification_run_result_v1",
        "status": "COMPLETE",
        "cached": True,
        "run_id": run_id,
        "stage_run_id": stage_run_id,
        "registry": result_registry,
        "quality": quality,
        "artifacts": {
            alias: ref.to_dict() for alias, ref in refs.items()
        },
    }


def write_falsification_bundle(
    document: Mapping[str, Any],
    *,
    root: Path | str,
    code_revision: str | None = None,
    fault_hook=None,
) -> dict[str, Any]:
    """Execute and atomically publish schema-complete falsification artifacts."""
    started = time.perf_counter()
    code_revision = code_revision or _runtime_code_revision()
    bindings = prepare_falsification_inputs(document)
    resolved = bindings.resolved
    input_hashes = dict(bindings.input_hashes)
    run_identity = canonical_hash({
        "config_hash": resolved.config_hash,
        "input_hashes": input_hashes,
        "code_revision": code_revision,
    })
    seed = run_identity.removeprefix("sha256:")[:32]
    run_id = f"run_falsification_{seed}"
    stage_run_id = f"stage_falsification_{seed}"
    store = _store(Path(root))
    existing = _existing_bundle(
        store=store,
        run_id=run_id,
        stage_run_id=stage_run_id,
    )
    if existing is not None:
        return existing

    execution = execute_falsification(
        document,
        code_revision=code_revision,
        fault_hook=fault_hook,
    )
    quality_flags = tuple(execution.quality["quality_flags"])
    context = RunContext(
        run_id=run_id,
        config_hash=resolved.config_hash,
        split_id=resolved.config["split_ref"]["split_id"],
        data_snapshot_id=canonical_hash(execution.input_hashes),
        as_of_cutoff=resolved.config["split_policy"]["final_holdout"]["end"],
        artifact_store=store,
        artifact_transaction=None,
        rng_seed=resolved.config["seed"],
        logger=SimpleNamespace(emit=lambda *args, **kwargs: None),
        resource_budget=ResourceBudget(),
        config=resolved.config,
        stage_config=resolved.config,
        stage_run_id=stage_run_id,
        stage_name=STAGE_NAME,
        partition_keys={
            "search_family_id": resolved.config["search_family_id"],
        },
        code_revision=code_revision,
    )
    unique_inputs = {
        ref.artifact_id: ref for ref in execution.input_refs
    }
    transaction = store.begin(
        context,
        STAGE_NAME,
        STAGE_VERSION,
        canonical_hash({
            "config_hash": resolved.config_hash,
            "input_hashes": execution.input_hashes,
        }),
        unique_inputs,
        publication_id=stage_run_id,
    )
    try:
        registry_ref = transaction.write_json(
            "registry",
            execution.registry,
            artifact_type="falsification_registry",
            schema_version=FALSIFICATION_REGISTRY_SCHEMA_VERSION,
            row_count=len(execution.reports),
            quality_flags=quality_flags,
        )
        report_ref = _write_report_table(transaction, execution.reports, quality_flags)
        test_ref = _write_test_table(transaction, execution.tests, quality_flags)
        evidence_ref = _write_evidence_table(
            transaction, execution.evidence, quality_flags
        )
        ledger_ref = transaction.write_json(
            "holdout_ledger",
            execution.holdout_ledger,
            artifact_type="falsification_holdout_ledger",
            schema_version=FALSIFICATION_HOLDOUT_LEDGER_SCHEMA_VERSION,
            row_count=len(execution.holdout_ledger["used_hypotheses"]),
            quality_flags=quality_flags,
        )
        quality_ref = transaction.write_json(
            "quality",
            execution.quality,
            artifact_type="falsification_quality_report",
            schema_version=FALSIFICATION_QUALITY_SCHEMA_VERSION,
            row_count=len(execution.reports),
            quality_flags=quality_flags,
        )
        final_refs = {
            "registry": transaction.final_ref(registry_ref),
            "reports": transaction.final_ref(report_ref),
            "tests": transaction.final_ref(test_ref),
            "evidence": transaction.final_ref(evidence_ref),
            "holdout_ledger": transaction.final_ref(ledger_ref),
            "quality": transaction.final_ref(quality_ref),
        }
        manifest = {
            "schema_version": FALSIFICATION_MANIFEST_SCHEMA_VERSION,
            "engine": STAGE_NAME,
            "engine_version": STAGE_VERSION,
            "run_id": run_id,
            "stage_run_id": stage_run_id,
            "run_identity_hash": run_identity,
            "config": resolved.config,
            "config_hash": resolved.config_hash,
            "input_hashes": execution.input_hashes,
            "code_revision": code_revision,
            "counts": {
                "reports": len(execution.reports),
                "tests": len(execution.tests),
                "evidence": len(execution.evidence),
            },
            "holdout_used": resolved.config["evaluation_mode"] == "full",
            "artifacts": {
                alias: ref.to_dict() for alias, ref in final_refs.items()
            },
            "quality_flags": list(quality_flags),
            "elapsed_ms": round((time.perf_counter() - started) * 1000, 3),
            "numerical_tolerance": {
                "policy": "exact_comparison",
                "value": 0.0,
            },
        }
        manifest_ref = transaction.write_json(
            "manifest",
            manifest,
            artifact_type="falsification_manifest",
            schema_version=FALSIFICATION_MANIFEST_SCHEMA_VERSION,
            row_count=1,
            quality_flags=quality_flags,
        )
        transaction.prepare(
            StageResult(
                artifacts={
                    "registry": registry_ref,
                    "reports": report_ref,
                    "tests": test_ref,
                    "evidence": evidence_ref,
                    "holdout_ledger": ledger_ref,
                    "quality": quality_ref,
                    "manifest": manifest_ref,
                },
                metrics={
                    "reports": len(execution.reports),
                    "tests": len(execution.tests),
                    "evidence": len(execution.evidence),
                },
            ),
            code_revision,
        )
        published = transaction.publish()
        return {
            "schema_version": "falsification_run_result_v1",
            "status": "COMPLETE",
            "run_id": run_id,
            "stage_run_id": stage_run_id,
            "registry": execution.registry,
            "quality": execution.quality,
            "artifacts": {
                alias: ref.to_dict() for alias, ref in published.items()
            },
            "elapsed_ms": round((time.perf_counter() - started) * 1000, 3),
        }
    except Exception:
        transaction.abort()
        raise


def _write_report_table(
    transaction,
    rows: Sequence[Mapping[str, Any]],
    quality_flags: Sequence[str],
) -> ArtifactRef:
    path = transaction.reserve_output(
        "reports",
        artifact_type="falsification_report_table",
        schema_version=FALSIFICATION_REPORT_SCHEMA_VERSION,
        quality_flags=quality_flags,
        row_count=len(rows),
    )
    table = (
        pa.Table.from_pylist([dict(row) for row in rows], schema=FALSIFICATION_REPORT_SCHEMA)
        if rows
        else pa.Table.from_arrays(
            [pa.array([], type=field.type) for field in FALSIFICATION_REPORT_SCHEMA],
            schema=FALSIFICATION_REPORT_SCHEMA,
        )
    )
    pq.write_table(table, path, compression="zstd")
    return transaction.register_output("reports")


def _write_test_table(
    transaction,
    rows: Sequence[Mapping[str, Any]],
    quality_flags: Sequence[str],
) -> ArtifactRef:
    path = transaction.reserve_output(
        "tests",
        artifact_type="falsification_test_table",
        schema_version=FALSIFICATION_TEST_SCHEMA_VERSION,
        quality_flags=quality_flags,
        row_count=len(rows),
    )
    table = (
        pa.Table.from_pylist([dict(row) for row in rows], schema=FALSIFICATION_TEST_SCHEMA)
        if rows
        else pa.Table.from_arrays(
            [pa.array([], type=field.type) for field in FALSIFICATION_TEST_SCHEMA],
            schema=FALSIFICATION_TEST_SCHEMA,
        )
    )
    pq.write_table(table, path, compression="zstd")
    return transaction.register_output("tests")


def _write_evidence_table(
    transaction,
    rows: Sequence[Mapping[str, Any]],
    quality_flags: Sequence[str],
) -> ArtifactRef:
    path = transaction.reserve_output(
        "evidence",
        artifact_type="falsification_evidence_table",
        schema_version=FALSIFICATION_EVIDENCE_SCHEMA_VERSION,
        quality_flags=quality_flags,
        row_count=len(rows),
    )
    table = (
        pa.Table.from_pylist([dict(row) for row in rows], schema=FALSIFICATION_EVIDENCE_SCHEMA)
        if rows
        else pa.Table.from_arrays(
            [pa.array([], type=field.type) for field in FALSIFICATION_EVIDENCE_SCHEMA],
            schema=FALSIFICATION_EVIDENCE_SCHEMA,
        )
    )
    pq.write_table(table, path, compression="zstd")
    return transaction.register_output("evidence")


def main(argv: Sequence[str] | None = None) -> int:
    parser = argparse.ArgumentParser(
        description="Execute frozen Step11 falsification tests."
    )
    parser.add_argument("--config", required=True, type=Path)
    parser.add_argument("--artifacts-root", required=True, type=Path)
    args = parser.parse_args(argv)
    document = json.loads(args.config.read_text(encoding="utf-8"))
    result = write_falsification_bundle(document, root=args.artifacts_root)
    print(json.dumps(result, indent=2, sort_keys=True))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
