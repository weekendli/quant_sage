"""Budgeted Feature x Condition x Horizon discovery-cube execution."""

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
from quantsage_discovery.core.errors import ArtifactError, ArtifactValidationError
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
    normalize_scope,
    require_object,
    required_text,
    strict_bool,
    strict_int,
    time_text,
)

from .discovery_cube_schemas import (
    CUBE_CELL_SCHEMA,
    CUBE_CELL_SCHEMA_VERSION,
    CUBE_EVIDENCE_SCHEMA,
    CUBE_EVIDENCE_SCHEMA_VERSION,
    CUBE_MANIFEST_SCHEMA_VERSION,
    CUBE_QUALITY_SCHEMA_VERSION,
    CUBE_REGISTRY_SCHEMA_VERSION,
    CUBE_RESULT_SCHEMA,
    CUBE_RESULT_SCHEMA_VERSION,
    CUBE_TRIAL_SCHEMA,
    CUBE_TRIAL_SCHEMA_VERSION,
)

SCHEMA_VERSION = "discovery_cube_v1"
HYPOTHESIS_REGISTRY_SCHEMA_VERSION = "hypothesis_registry_v1"
HYPOTHESIS_CARD_SCHEMA_VERSION = "hypothesis_card_v1"
STAGE_NAME = "discovery_cube"
STAGE_VERSION = SCHEMA_VERSION


class CubeConfigError(DetectorConfigError):
    """Invalid Discovery Cube configuration."""


class CubeDependencyError(DetectorConfigError):
    """Missing, conflicting or tampered upstream artifact."""


class CubeResourceError(DetectorConfigError):
    """Configured bounded-search resource budget was exceeded."""


@dataclass(frozen=True)
class SeriesSpec:
    series_id: str
    ref: str
    artifact_ref: ArtifactRef | None


@dataclass(frozen=True)
class HorizonSpec:
    basis: str
    size: str
    duration: timedelta
    nanos: int


@dataclass(frozen=True)
class ResolvedCubeConfig:
    config: dict[str, Any]
    config_hash: str
    hypothesis_ref: ArtifactRef
    split_ref: dict[str, str]


@dataclass(frozen=True)
class CubeCard:
    card: dict[str, Any]


@dataclass(frozen=True)
class CandidateSet:
    cards: tuple[CubeCard, ...]
    cells: tuple[dict[str, Any], ...]
    trials: tuple[dict[str, Any], ...]
    search_family_size: int


@dataclass(frozen=True)
class SeriesPoint:
    event_time: datetime
    available_time: datetime | None
    instrument_id: str
    trade_date: str
    session_id: str
    value: float | bool
    row_ref: str

    @property
    def key(self) -> tuple[str, str, str]:
        return self.instrument_id, self.trade_date, self.session_id

    @property
    def decision_time(self) -> datetime:
        return self.available_time or self.event_time


@dataclass(frozen=True)
class MarketSeries:
    spec: SeriesSpec
    points: Mapping[tuple[str, str, str], tuple[SeriesPoint, ...]]
    quality_flags: tuple[str, ...]
    row_count: int


@dataclass(frozen=True)
class Label:
    status: str
    reason: str | None
    decision_time: datetime
    target_time: datetime
    outcome_value: float | None
    horizon_age_ms: int | None
    start_time: datetime | None
    end_time: datetime | None
    quality_flags: tuple[str, ...]


@dataclass(frozen=True)
class CubeExecution:
    registry: dict[str, Any]
    cells: tuple[dict[str, Any], ...]
    trials: tuple[dict[str, Any], ...]
    results: tuple[dict[str, Any], ...]
    evidence: tuple[dict[str, Any], ...]
    quality: dict[str, Any]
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
        raise CubeConfigError(f"{path} must be sha256:<64 lowercase hex>")
    return text


def _artifact_ref(value: Any, path: str) -> ArtifactRef:
    if not isinstance(value, Mapping):
        raise CubeConfigError(f"{path} must be an artifact ref object")
    try:
        ref = ArtifactRef.from_dict(value)
    except (TypeError, ValueError) as exc:
        raise CubeConfigError(f"{path} is an invalid artifact ref: {exc}") from exc
    if ref.schema_version is None or ref.artifact_type is None:
        raise CubeConfigError(f"{path} must include artifact_type and schema_version")
    return ref


def _optional_artifact_ref(value: Any, path: str) -> ArtifactRef | None:
    return None if value is None else _artifact_ref(value, path)


def _verify_split_ref(split_ref: Mapping[str, Any]) -> None:
    path = artifact_path(str(split_ref["uri"]))
    if not path.is_file():
        raise CubeDependencyError(f"frozen split artifact is missing: {path}")
    if hash_path(path) != split_ref["content_hash"]:
        raise CubeDependencyError("frozen split artifact hash changed")
    try:
        document = json.loads(path.read_text(encoding="utf-8"))
    except (OSError, json.JSONDecodeError) as exc:
        raise CubeDependencyError(f"frozen split artifact is invalid: {exc}") from exc
    if document.get("split_id") != split_ref["split_id"]:
        raise CubeDependencyError("split_ref.split_id disagrees with split artifact")
    if not isinstance(document.get("read_ranges"), list):
        raise CubeDependencyError("frozen split artifact must contain read_ranges")


def _series_spec(value: Any, path: str, *, id_key: str) -> SeriesSpec:
    row = require_object(
        value,
        required={id_key, "ref"},
        optional={"series_ref"},
        path=path,
    )
    series_id = required_text(row[id_key], f"{path}.{id_key}")
    ref = required_text(row["ref"], f"{path}.ref")
    artifact_ref = _optional_artifact_ref(row.get("series_ref"), f"{path}.series_ref")
    return SeriesSpec(series_id, ref, artifact_ref)


def _horizon_spec(value: Any, path: str) -> HorizonSpec:
    row = require_object(
        value,
        required={"basis", "size"},
        optional=set(),
        path=path,
    )
    basis = required_text(row["basis"], f"{path}.basis")
    if basis != "clock_time":
        raise CubeConfigError(
            f"{path}.basis must be clock_time in discovery_cube_v1"
        )
    size = required_text(row["size"], f"{path}.size")
    duration = normalize_duration(size, f"{path}.size")
    nanos = int(duration.total_seconds() * 1_000_000_000)
    return HorizonSpec(basis=basis, size=size, duration=duration, nanos=nanos)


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


def resolve_cube_config(document: Mapping[str, Any]) -> ResolvedCubeConfig:
    """Resolve strict ``discovery_cube_v1`` without touching outcome rows."""
    if not isinstance(document, Mapping):
        raise CubeConfigError("cube config must be an object")
    if "discovery_cube" in document and set(document) != {"discovery_cube"}:
        raise CubeConfigError("discovery_cube must be the only root config field")
    raw = document.get("discovery_cube", document)
    raw = require_object(
        raw,
        required={
            "schema_version",
            "enabled",
            "hypothesis_registry_ref",
            "split_ref",
            "discovery_dataset_id",
            "search_family_id",
            "evaluation_mode",
            "discovery_scope",
            "features",
            "conditions",
            "horizons",
            "availability_mode",
            "missing_dependencies",
        },
        optional={
            "price_series_ref",
            "outcome_transform",
            "horizon_alignment",
            "outcome_max_age",
            "resource_budget",
            "minimum_samples",
            "minimum_days",
            "seed",
            "metric",
            "control_definition",
        },
        path="discovery_cube",
    )
    if raw["schema_version"] != SCHEMA_VERSION:
        raise CubeConfigError(f"schema_version must be {SCHEMA_VERSION}")
    if not strict_bool(raw["enabled"], "enabled"):
        raise CubeConfigError("enabled must be true for execution")
    if raw["availability_mode"] != "research_only":
        raise CubeConfigError("availability_mode must be research_only")
    if raw["missing_dependencies"] != "error":
        raise CubeConfigError("missing_dependencies must be error")
    mode = required_text(raw["evaluation_mode"], "evaluation_mode")
    if mode not in {"plan_only", "discovery_evaluate"}:
        raise CubeConfigError(
            "evaluation_mode must be plan_only or discovery_evaluate"
        )
    hypothesis_ref = _artifact_ref(
        raw["hypothesis_registry_ref"],
        "hypothesis_registry_ref",
    )
    if hypothesis_ref.schema_version != HYPOTHESIS_REGISTRY_SCHEMA_VERSION:
        raise CubeConfigError(
            "hypothesis_registry_ref.schema_version must be "
            f"{HYPOTHESIS_REGISTRY_SCHEMA_VERSION}"
        )
    split_ref = _normalize_ref(raw["split_ref"], "split_ref")
    _verify_split_ref(split_ref)

    feature_rows = raw["features"]
    if not isinstance(feature_rows, list) or not feature_rows:
        raise CubeConfigError("features must be a non-empty array")
    features = tuple(
        _series_spec(row, f"features[{index}]", id_key="feature_id")
        for index, row in enumerate(feature_rows)
    )
    if len({item.series_id for item in features}) != len(features):
        raise CubeConfigError("feature_id values must be unique")

    condition_rows = raw["conditions"]
    if not isinstance(condition_rows, list) or not condition_rows:
        raise CubeConfigError("conditions must be a non-empty array")
    conditions = tuple(
        _series_spec(row, f"conditions[{index}]", id_key="condition_id")
        for index, row in enumerate(condition_rows)
    )
    if len({item.series_id for item in conditions}) != len(conditions):
        raise CubeConfigError("condition_id values must be unique")

    horizon_rows = raw["horizons"]
    if not isinstance(horizon_rows, list) or not horizon_rows:
        raise CubeConfigError("horizons must be a non-empty array")
    horizons = tuple(
        _horizon_spec(row, f"horizons[{index}]")
        for index, row in enumerate(horizon_rows)
    )
    if len({item.nanos for item in horizons}) != len(horizons):
        raise CubeConfigError("horizons must be unique")

    price_ref = _optional_artifact_ref(raw.get("price_series_ref"), "price_series_ref")
    if mode == "discovery_evaluate":
        if price_ref is None:
            raise CubeConfigError(
                "price_series_ref is required for discovery_evaluate"
            )
        missing_series = [
            item.series_id
            for item in (*features, *conditions)
            if item.artifact_ref is None
        ]
        if missing_series:
            raise CubeConfigError(
                "evaluated features and conditions require series_ref: "
                + ", ".join(sorted(missing_series))
            )

    alignment = raw.get("horizon_alignment", "backward_asof")
    if alignment not in {"backward_asof", "at_or_after"}:
        raise CubeConfigError(
            "horizon_alignment must be backward_asof or at_or_after"
        )
    transform = raw.get("outcome_transform", "price_return")
    if transform not in {"price_return", "price_delta"}:
        raise CubeConfigError(
            "outcome_transform must be price_return or price_delta"
        )
    max_age = normalize_duration(
        raw.get("outcome_max_age", "5s"),
        "outcome_max_age",
    )
    budget_raw = require_object(
        raw.get("resource_budget", {}),
        required=set(),
        optional={
            "max_cells",
            "max_cells_per_hypothesis",
            "max_series_rows",
            "max_bootstrap_iterations",
        },
        path="resource_budget",
    )
    budget_defaults = {
        "max_cells": 128,
        "max_cells_per_hypothesis": 32,
        "max_series_rows": 5_000_000,
        "max_bootstrap_iterations": 500,
    }
    budget = {
        key: strict_int(
            budget_raw.get(key, default),
            f"resource_budget.{key}",
            minimum=1,
        )
        for key, default in budget_defaults.items()
    }
    minimum_samples = strict_int(
        raw.get("minimum_samples", 20),
        "minimum_samples",
        minimum=1,
    )
    minimum_days = strict_int(
        raw.get("minimum_days", 2),
        "minimum_days",
        minimum=1,
    )
    seed = strict_int(raw.get("seed", 0), "seed", minimum=0)
    scope = normalize_scope(raw["discovery_scope"], path="discovery_scope")
    normalized = {
        "schema_version": SCHEMA_VERSION,
        "enabled": True,
        "hypothesis_registry_ref": hypothesis_ref.to_dict(),
        "split_ref": split_ref,
        "discovery_dataset_id": required_text(
            raw["discovery_dataset_id"], "discovery_dataset_id"
        ),
        "search_family_id": required_text(
            raw["search_family_id"], "search_family_id"
        ),
        "evaluation_mode": mode,
        "discovery_scope": scope,
        "features": [
            {
                "feature_id": item.series_id,
                "ref": item.ref,
                **(
                    {"series_ref": item.artifact_ref.to_dict()}
                    if item.artifact_ref is not None
                    else {}
                ),
            }
            for item in sorted(features, key=lambda row: row.series_id)
        ],
        "conditions": [
            {
                "condition_id": item.series_id,
                "ref": item.ref,
                **(
                    {"series_ref": item.artifact_ref.to_dict()}
                    if item.artifact_ref is not None
                    else {}
                ),
            }
            for item in sorted(conditions, key=lambda row: row.series_id)
        ],
        "horizons": [
            {
                "basis": item.basis,
                "size": item.size,
                "horizon_ns": item.nanos,
            }
            for item in sorted(horizons, key=lambda row: (row.nanos, row.basis))
        ],
        **(
            {"price_series_ref": price_ref.to_dict()}
            if price_ref is not None
            else {}
        ),
        "outcome_transform": transform,
        "horizon_alignment": alignment,
        "outcome_max_age": _duration_text(max_age),
        "resource_budget": budget,
        "minimum_samples": minimum_samples,
        "minimum_days": minimum_days,
        "seed": seed,
        "metric": required_text(
            raw.get("metric", "difference_in_conditional_mean"),
            "metric",
        ),
        "control_definition": required_text(
            raw.get(
                "control_definition",
                "condition_false_same_session_nearest",
            ),
            "control_definition",
        ),
        "availability_mode": "research_only",
        "missing_dependencies": "error",
    }
    return ResolvedCubeConfig(
        config=normalized,
        config_hash=canonical_hash(normalized),
        hypothesis_ref=hypothesis_ref,
        split_ref=split_ref,
    )


def _duration_text(value: timedelta) -> str:
    microseconds = (
        value.days * 86_400_000_000
        + value.seconds * 1_000_000
        + value.microseconds
    )
    return f"{microseconds * 1000}ns"


def _verify_ref(ref: ArtifactRef) -> tuple[ArtifactManifest, dict[str, Any]]:
    path = artifact_path(ref.uri)
    if not path.is_file():
        raise CubeDependencyError(f"input artifact is missing: {path}")
    if hash_path(path) != ref.content_hash:
        raise CubeDependencyError("input artifact content hash changed")
    if not ref.manifest_uri:
        raise CubeDependencyError("input artifact has no manifest URI")
    manifest_path = artifact_path(ref.manifest_uri)
    if not manifest_path.is_file():
        raise CubeDependencyError(f"input artifact manifest is missing: {manifest_path}")
    try:
        manifest = ArtifactManifest.from_dict(
            json.loads(manifest_path.read_text(encoding="utf-8"))
        )
    except Exception as exc:
        raise CubeDependencyError(f"cannot read input artifact manifest: {exc}") from exc
    for name, expected in (
        ("artifact_id", ref.artifact_id),
        ("artifact_type", ref.artifact_type),
        ("schema_version", ref.schema_version),
        ("content_hash", ref.content_hash),
        ("uri", ref.uri),
    ):
        if getattr(manifest, name) != expected:
            raise CubeDependencyError(
                f"input manifest {name} disagrees with artifact ref"
            )
    try:
        document = json.loads(path.read_text(encoding="utf-8"))
    except (OSError, json.JSONDecodeError) as exc:
        raise CubeDependencyError(f"input artifact is not valid JSON: {exc}") from exc
    if not isinstance(document, dict):
        raise CubeDependencyError("input JSON artifact must contain an object")
    return manifest, document


def load_hypothesis_source(
    resolved: ResolvedCubeConfig,
) -> tuple[ArtifactManifest, tuple[CubeCard, ...], tuple[str, ...]]:
    manifest, document = _verify_ref(resolved.hypothesis_ref)
    if document.get("schema_version") != HYPOTHESIS_REGISTRY_SCHEMA_VERSION:
        raise CubeDependencyError("hypothesis registry schema is unsupported")
    cards = document.get("cards")
    if not isinstance(cards, list):
        raise CubeDependencyError("hypothesis registry cards must be an array")
    normalized = []
    seen = set()
    for index, card in enumerate(cards):
        if not isinstance(card, Mapping):
            raise CubeDependencyError(f"hypothesis card {index} must be an object")
        if card.get("schema_version") != HYPOTHESIS_CARD_SCHEMA_VERSION:
            raise CubeDependencyError("hypothesis card schema is unsupported")
        hypothesis_id = required_text(
            card.get("hypothesis_id"),
            f"cards[{index}].hypothesis_id",
        )
        if hypothesis_id in seen:
            raise CubeDependencyError(f"duplicate hypothesis_id: {hypothesis_id}")
        seen.add(hypothesis_id)
        normalized.append(CubeCard(dict(card)))
    flags = {
        str(flag)
        for card in normalized
        for flag in card.card.get("quality_flags", [])
        if isinstance(flag, str)
    }
    return manifest, tuple(normalized), tuple(sorted(flags))


def _cell_id(
    *,
    search_family_id: str,
    hypothesis_id: str,
    feature_ref: str,
    condition_ref: str,
    horizon: HorizonSpec,
    outcome_id: str,
    seed: int,
) -> str:
    digest = canonical_hash({
        "schema_version": "cube_cell_identity_v1",
        "search_family_id": search_family_id,
        "hypothesis_id": hypothesis_id,
        "feature_ref": feature_ref,
        "condition_ref": condition_ref,
        "horizon_basis": horizon.basis,
        "horizon_ns": horizon.nanos,
        "outcome_id": outcome_id,
        "seed": seed,
    }).removeprefix("sha256:")
    return f"CUBE-{digest[:16]}"


def _trial_id(
    *,
    cell_id: str,
    hypothesis_id: str,
    feature_id: str,
    condition_id: str,
    horizon: HorizonSpec,
    status: str,
) -> str:
    digest = canonical_hash({
        "cell_id": cell_id,
        "hypothesis_id": hypothesis_id,
        "feature_id": feature_id,
        "condition_id": condition_id,
        "horizon_ns": horizon.nanos,
        "status": status,
    }).removeprefix("sha256:")
    return f"cube_trial_{digest[:24]}"


def generate_cube_candidates(
    resolved: ResolvedCubeConfig,
    cards: Sequence[CubeCard],
) -> CandidateSet:
    """Generate the deterministic candidate grid without reading outcome rows."""
    config = resolved.config
    features = {
        str(item["feature_id"]): item
        for item in config["features"]
    }
    conditions = {
        str(item["condition_id"]): item
        for item in config["conditions"]
    }
    horizons = {
        int(item["horizon_ns"]): HorizonSpec(
            basis=str(item["basis"]),
            size=str(item["size"]),
            duration=normalize_duration(str(item["size"]), "horizon.size"),
            nanos=int(item["horizon_ns"]),
        )
        for item in config["horizons"]
    }
    proposals: list[dict[str, Any]] = []
    for source in sorted(cards, key=lambda row: str(row.card["hypothesis_id"])):
        card = source.card
        if card.get("status") not in {"proposed", "approved_for_testing"}:
            continue
        hypothesis_id = str(card["hypothesis_id"])
        observables = card.get("observables", {})
        outcome = card.get("outcome", {})
        feature_refs = [
            str(value)
            for value in observables.get("feature_refs", [])
            if isinstance(value, str)
        ]
        condition_refs = [
            str(value)
            for value in observables.get("condition_refs", [])
            if isinstance(value, str)
        ]
        feature_specs = [
            SeriesSpec(key, str(value["ref"]), None)
            for key, value in features.items()
        ]
        matched_features = sorted(
            (
                spec for spec in feature_specs
                if spec.ref in feature_refs
            ),
            key=lambda row: row.series_id,
        )
        if not matched_features:
            continue
        condition_specs = [
            SeriesSpec(key, str(value["ref"]), None)
            for key, value in conditions.items()
        ]
        matched_conditions = sorted(
            (
                spec for spec in condition_specs
                if not condition_refs or spec.ref in condition_refs
            ),
            key=lambda row: row.series_id,
        )
        if not matched_conditions:
            continue
        card_horizon_ns = set()
        for value in outcome.get("horizons", []):
            try:
                card_horizon_ns.add(
                    int(normalize_duration(value, "hypothesis horizon").total_seconds() * 1e9)
                )
            except DetectorConfigError:
                continue
        outcome_id = required_text(outcome.get("outcome_id"), "hypothesis.outcome_id")
        outcome_direction = required_text(
            outcome.get("direction"), "hypothesis.outcome.direction"
        )
        sample_unit = str(
            card.get("effect", {}).get("sample_unit", "independent_trading_day")
        )
        minimum_card_samples = card.get("effect", {}).get(
            "minimum_sample_size",
            config["minimum_samples"],
        )
        minimum_samples = max(
            int(config["minimum_samples"]),
            strict_int(minimum_card_samples, "hypothesis.minimum_sample_size", minimum=1),
        )
        for feature_spec in matched_features:
            for condition_spec in matched_conditions:
                for horizon_ns in sorted(card_horizon_ns & set(horizons)):
                    horizon = horizons[horizon_ns]
                    cell_id = _cell_id(
                        search_family_id=config["search_family_id"],
                        hypothesis_id=hypothesis_id,
                        feature_ref=feature_spec.ref,
                        condition_ref=condition_spec.ref,
                        horizon=horizon,
                        outcome_id=outcome_id,
                        seed=config["seed"],
                    )
                    proposals.append({
                        "hypothesis_id": hypothesis_id,
                        "card": card,
                        "cube_cell_id": cell_id,
                        "feature_id": feature_spec.series_id,
                        "feature_ref": feature_spec.ref,
                        "condition_id": condition_spec.series_id,
                        "condition_ref": condition_spec.ref,
                        "horizon": horizon,
                        "outcome_id": outcome_id,
                        "outcome_direction": outcome_direction,
                        "sample_unit": sample_unit,
                        "minimum_samples": minimum_samples,
                    })
    proposals.sort(key=lambda row: (
        row["hypothesis_id"],
        row["feature_id"],
        row["condition_id"],
        row["horizon"].nanos,
    ))
    max_cells = int(config["resource_budget"]["max_cells"])
    max_per_hypothesis = int(
        config["resource_budget"]["max_cells_per_hypothesis"]
    )
    accepted_by_hypothesis: defaultdict[str, int] = defaultdict(int)
    cells: list[dict[str, Any]] = []
    trials: list[dict[str, Any]] = []
    accepted_ids = set()
    for ordinal, proposal in enumerate(proposals):
        status = "ACCEPTED"
        reason_code = None
        reason = None
        if accepted_by_hypothesis[proposal["hypothesis_id"]] >= max_per_hypothesis:
            status = "BUDGET_REJECTED"
            reason_code = "HYPOTHESIS_CELL_BUDGET_REACHED"
            reason = f"max_cells_per_hypothesis={max_per_hypothesis}"
        elif len(cells) >= max_cells:
            status = "BUDGET_REJECTED"
            reason_code = "GLOBAL_CELL_BUDGET_REACHED"
            reason = f"max_cells={max_cells}"
        elif proposal["cube_cell_id"] in accepted_ids:
            status = "DUPLICATE"
            reason_code = "DUPLICATE_CELL"
            reason = "semantically identical candidate cell already registered"
        if status == "ACCEPTED":
            accepted_ids.add(proposal["cube_cell_id"])
            accepted_by_hypothesis[proposal["hypothesis_id"]] += 1
            cells.append({
                "cube_cell_id": proposal["cube_cell_id"],
                "hypothesis_id": proposal["hypothesis_id"],
                "feature_id": proposal["feature_id"],
                "feature_ref": proposal["feature_ref"],
                "condition_id": proposal["condition_id"],
                "condition_ref": proposal["condition_ref"],
                "condition_expr": proposal["condition_id"],
                "horizon_basis": proposal["horizon"].basis,
                "horizon": proposal["horizon"].size,
                "horizon_ns": proposal["horizon"].nanos,
                "outcome_id": proposal["outcome_id"],
                "outcome_direction": proposal["outcome_direction"],
                "sample_unit": proposal["sample_unit"],
                "control_definition": config["control_definition"],
                "metric": config["metric"],
                "fit_split": "discovery",
                "status": (
                    "planned"
                    if config["evaluation_mode"] == "plan_only"
                    else "planned_for_discovery_evaluation"
                ),
                "search_family_id": config["search_family_id"],
                "registered_before_test": True,
                "details_json": canonical_json({
                    "source_phenomenon_ids": proposal["card"].get(
                        "source_phenomenon_ids", []
                    ),
                    "generator": proposal["card"].get("generator"),
                    "minimum_samples": proposal["minimum_samples"],
                    "outcome_target_ref": proposal["card"].get(
                        "outcome", {}
                    ).get("target_ref"),
                }),
            })
        trials.append({
            "trial_id": _trial_id(
                cell_id=proposal["cube_cell_id"],
                hypothesis_id=proposal["hypothesis_id"],
                feature_id=proposal["feature_id"],
                condition_id=proposal["condition_id"],
                horizon=proposal["horizon"],
                status=status,
            ),
            "ordinal": ordinal,
            "hypothesis_id": proposal["hypothesis_id"],
            "cube_cell_id": proposal["cube_cell_id"],
            "feature_id": proposal["feature_id"],
            "condition_id": proposal["condition_id"],
            "horizon_ns": proposal["horizon"].nanos,
            "horizon": proposal["horizon"].size,
            "outcome_id": proposal["outcome_id"],
            "status": status,
            "reason_code": reason_code,
            "reason": reason,
            "search_family_id": config["search_family_id"],
            "registered_before_test": True,
            "details_json": canonical_json({
                "feature_ref": proposal["feature_ref"],
                "condition_ref": proposal["condition_ref"],
                "accepted_cell_count": len(cells),
            }),
        })
    return CandidateSet(
        cards=tuple(cards),
        cells=tuple(cells),
        trials=tuple(trials),
        search_family_size=len(trials),
    )


def _verify_parquet_ref(ref: ArtifactRef) -> ArtifactManifest:
    path = artifact_path(ref.uri)
    if not path.is_file():
        raise CubeDependencyError(f"input artifact is missing: {path}")
    if hash_path(path) != ref.content_hash:
        raise CubeDependencyError("input artifact content hash changed")
    if not ref.manifest_uri:
        raise CubeDependencyError("input artifact has no manifest URI")
    manifest_path = artifact_path(ref.manifest_uri)
    if not manifest_path.is_file():
        raise CubeDependencyError(f"input artifact manifest is missing: {manifest_path}")
    try:
        manifest = ArtifactManifest.from_dict(
            json.loads(manifest_path.read_text(encoding="utf-8"))
        )
    except Exception as exc:
        raise CubeDependencyError(f"cannot read input artifact manifest: {exc}") from exc
    for name, expected in (
        ("artifact_id", ref.artifact_id),
        ("artifact_type", ref.artifact_type),
        ("schema_version", ref.schema_version),
        ("content_hash", ref.content_hash),
        ("uri", ref.uri),
    ):
        if getattr(manifest, name) != expected:
            raise CubeDependencyError(
                f"input manifest {name} disagrees with artifact ref"
            )
    return manifest


def _time_value(value: Any, path: str) -> datetime:
    if not isinstance(value, datetime):
        raise CubeDependencyError(f"{path} must be a timestamp")
    if value.tzinfo is None or value.utcoffset() is None:
        raise CubeDependencyError(f"{path} must be timezone-aware")
    return value.astimezone(UTC)


def _numeric_value(value: Any) -> float | bool | None:
    if isinstance(value, bool):
        return value
    if value is None or isinstance(value, str):
        return None
    try:
        normalized = float(value)
    except (TypeError, ValueError):
        return None
    return normalized if math.isfinite(normalized) else None


def load_series(
    spec: SeriesSpec,
    *,
    value_column: str,
    max_rows: int,
) -> MarketSeries:
    """Load one bounded, verified value series without future interpolation."""
    if spec.artifact_ref is None:
        raise CubeDependencyError(f"series {spec.series_id} has no series_ref")
    _verify_parquet_ref(spec.artifact_ref)
    path = artifact_path(spec.artifact_ref.uri)
    try:
        parquet = pq.ParquetFile(path)
    except Exception as exc:
        raise CubeDependencyError(f"cannot open series {spec.series_id}: {exc}") from exc
    required = {
        "event_time",
        "available_time",
        "instrument_id",
        "trade_date",
        "session_id",
        value_column,
    }
    missing = required - set(parquet.schema_arrow.names)
    if missing:
        raise CubeDependencyError(
            f"series {spec.series_id} is missing columns: {sorted(missing)}"
        )
    grouped: defaultdict[tuple[str, str, str], list[SeriesPoint]] = defaultdict(list)
    total = 0
    unknown_availability = False
    for batch in parquet.iter_batches(batch_size=65_536, columns=sorted(required)):
        for row in batch.to_pylist():
            total += 1
            if total > max_rows:
                raise CubeResourceError(
                    f"series {spec.series_id} exceeds max_series_rows={max_rows}"
                )
            event_time = _time_value(row["event_time"], "series.event_time")
            available = row["available_time"]
            if available is not None:
                available = _time_value(available, "series.available_time")
                if available < event_time:
                    raise CubeDependencyError(
                        "series available_time cannot precede event_time"
                    )
            else:
                unknown_availability = True
            instrument_id = required_text(
                row["instrument_id"], "series.instrument_id"
            )
            trade_date = required_text(row["trade_date"], "series.trade_date")
            session_id = required_text(row["session_id"], "series.session_id")
            value = _numeric_value(row[value_column])
            if value is None:
                continue
            grouped[(instrument_id, trade_date, session_id)].append(
                SeriesPoint(
                    event_time=event_time,
                    available_time=available,
                    instrument_id=instrument_id,
                    trade_date=trade_date,
                    session_id=session_id,
                    value=value,
                    row_ref=canonical_hash({
                        "series": spec.ref,
                        "event_time": time_text(event_time),
                        "instrument_id": instrument_id,
                        "trade_date": trade_date,
                        "session_id": session_id,
                    }),
                )
            )
    points = {}
    for key, rows in grouped.items():
        rows.sort(key=lambda row: (row.event_time, row.available_time or row.event_time))
        points[key] = tuple(rows)
    flags = []
    if unknown_availability:
        flags.extend([
            "availability_unverified",
            "event_time_assumed_replay",
            "research_only",
        ])
    return MarketSeries(
        spec=spec,
        points=points,
        quality_flags=tuple(sorted(set(flags))),
        row_count=total,
    )


def _scope_contains(
    point: SeriesPoint,
    scope: Mapping[str, Any],
) -> bool:
    if point.instrument_id not in scope["instruments"]:
        return False
    sessions = scope.get("session_filter")
    if sessions is not None and point.session_id not in sessions:
        return False
    start = iso_time(scope["start"], "discovery_scope.start")
    end = iso_time(scope["end"], "discovery_scope.end")
    return start <= point.decision_time < end


def _asof_backward(
    rows: Sequence[SeriesPoint],
    target: datetime,
    *,
    max_age: timedelta | None = None,
) -> SeriesPoint | None:
    for row in reversed(rows):
        if row.event_time > target:
            continue
        if row.available_time is not None and row.available_time > target:
            continue
        if max_age is not None and target - row.event_time > max_age:
            return None
        return row
    return None


def _asof_forward(
    rows: Sequence[SeriesPoint],
    target: datetime,
) -> SeriesPoint | None:
    for row in rows:
        if row.event_time < target:
            continue
        return row
    return None


def _price_label(
    *,
    rows: Sequence[SeriesPoint],
    decision_time: datetime,
    horizon: HorizonSpec,
    scope: Mapping[str, Any],
    alignment: str,
    max_age: timedelta,
    transform: str,
) -> Label:
    target = decision_time + horizon.duration
    scope_end = iso_time(scope["end"], "discovery_scope.end")
    flags: set[str] = set()
    if target >= scope_end:
        return Label(
            status="CENSORED",
            reason="HORIZON_CROSSES_DISCOVERY_SCOPE",
            decision_time=decision_time,
            target_time=target,
            outcome_value=None,
            horizon_age_ms=None,
            start_time=None,
            end_time=None,
            quality_flags=("horizon_crosses_scope",),
        )
    start = _asof_backward(rows, decision_time, max_age=max_age)
    if start is None:
        return Label(
            status="CENSORED",
            reason="START_PRICE_UNAVAILABLE",
            decision_time=decision_time,
            target_time=target,
            outcome_value=None,
            horizon_age_ms=None,
            start_time=None,
            end_time=None,
            quality_flags=("start_price_unavailable",),
        )
    end = (
        _asof_backward(rows, target, max_age=max_age)
        if alignment == "backward_asof"
        else _asof_forward(rows, target)
    )
    if end is None:
        return Label(
            status="CENSORED",
            reason="END_PRICE_UNAVAILABLE",
            decision_time=decision_time,
            target_time=target,
            outcome_value=None,
            horizon_age_ms=None,
            start_time=start.event_time,
            end_time=None,
            quality_flags=("end_price_unavailable",),
        )
    if end.event_time >= scope_end:
        return Label(
            status="CENSORED",
            reason="END_PRICE_CROSSES_DISCOVERY_SCOPE",
            decision_time=decision_time,
            target_time=target,
            outcome_value=None,
            horizon_age_ms=int((end.event_time - target).total_seconds() * 1000),
            start_time=start.event_time,
            end_time=end.event_time,
            quality_flags=("end_price_crosses_scope",),
        )
    age_ms = int((end.event_time - target).total_seconds() * 1000)
    if alignment == "backward_asof" and age_ms < -int(max_age.total_seconds() * 1000):
        flags.add("end_price_stale")
        return Label(
            status="CENSORED",
            reason="END_PRICE_STALE",
            decision_time=decision_time,
            target_time=target,
            outcome_value=None,
            horizon_age_ms=age_ms,
            start_time=start.event_time,
            end_time=end.event_time,
            quality_flags=tuple(sorted(flags | {"stale_outcome"})),
        )
    start_price = float(start.value)
    end_price = float(end.value)
    if transform == "price_return":
        if start_price == 0:
            return Label(
                status="CENSORED",
                reason="ZERO_START_PRICE",
                decision_time=decision_time,
                target_time=target,
                outcome_value=None,
                horizon_age_ms=age_ms,
                start_time=start.event_time,
                end_time=end.event_time,
                quality_flags=("zero_start_price",),
            )
        outcome_value = (end_price - start_price) / abs(start_price)
    else:
        outcome_value = end_price - start_price
    if start.available_time is None or end.available_time is None:
        flags.update([
            "availability_unverified",
            "event_time_assumed_replay",
            "research_only",
        ])
    if alignment == "at_or_after" and age_ms > 0:
        flags.add("after_target_execution_delay")
    return Label(
        status="VALID",
        reason=None,
        decision_time=decision_time,
        target_time=target,
        outcome_value=outcome_value,
        horizon_age_ms=age_ms,
        start_time=start.event_time,
        end_time=end.event_time,
        quality_flags=tuple(sorted(flags)),
    )


@dataclass(frozen=True)
class EventOutcome:
    point: SeriesPoint
    condition: bool
    label: Label


def _condition_at(
    condition: MarketSeries,
    point: SeriesPoint,
) -> SeriesPoint | None:
    rows = condition.points.get(point.key, ())
    return _asof_backward(rows, point.decision_time)


def _condition_truth(value: float | bool) -> bool:
    return bool(value)


def _event_outcomes(
    *,
    feature: MarketSeries,
    condition: MarketSeries,
    price: MarketSeries,
    cell: Mapping[str, Any],
    scope: Mapping[str, Any],
    config: Mapping[str, Any],
    horizon: HorizonSpec,
) -> tuple[list[EventOutcome], int, int]:
    outcomes: list[EventOutcome] = []
    eligible = 0
    censored = 0
    max_age = normalize_duration(
        config["outcome_max_age"],
        "outcome_max_age",
    )
    for key, feature_points in feature.points.items():
        price_rows = price.points.get(key)
        if not price_rows:
            continue
        for point in feature_points:
            if not _scope_contains(point, scope):
                continue
            eligible += 1
            condition_point = _condition_at(condition, point)
            if condition_point is None:
                censored += 1
                continue
            label = _price_label(
                rows=price_rows,
                decision_time=point.decision_time,
                horizon=horizon,
                scope=scope,
                alignment=str(config["horizon_alignment"]),
                max_age=max_age,
                transform=str(config["outcome_transform"]),
            )
            if label.status != "VALID":
                censored += 1
                continue
            outcomes.append(EventOutcome(
                point=point,
                condition=_condition_truth(condition_point.value),
                label=label,
            ))
    return outcomes, eligible, censored


def _select_days(
    events: Sequence[EventOutcome],
    sample_unit: str,
) -> list[EventOutcome]:
    if sample_unit != "independent_trading_day":
        return list(events)
    by_day: dict[str, EventOutcome] = {}
    for event in sorted(events, key=lambda item: item.point.decision_time):
        by_day.setdefault(event.point.trade_date, event)
    return [by_day[key] for key in sorted(by_day)]


def _match_controls(
    conditional: Sequence[EventOutcome],
    controls: Sequence[EventOutcome],
) -> list[tuple[EventOutcome, EventOutcome]]:
    by_partition: defaultdict[tuple[str, str, str], list[EventOutcome]] = defaultdict(list)
    for event in controls:
        by_partition[event.point.key].append(event)
    for rows in by_partition.values():
        rows.sort(key=lambda item: item.point.decision_time)
    pairs = []
    for event in conditional:
        candidates = [
            row for row in by_partition.get(event.point.key, ())
            if row.point.decision_time != event.point.decision_time
        ]
        if not candidates:
            continue
        control = min(
            candidates,
            key=lambda row: (
                abs((row.point.decision_time - event.point.decision_time).total_seconds()),
                row.point.decision_time,
            ),
        )
        pairs.append((event, control))
    return pairs


def _block_bootstrap(
    pairs: Sequence[tuple[EventOutcome, EventOutcome]],
    *,
    iterations: int,
    seed: int,
    cell_id: str,
) -> tuple[float, float, float]:
    by_day: defaultdict[str, tuple[list[float], list[float]]] = defaultdict(
        lambda: ([], [])
    )
    for event, control in pairs:
        conditional, controls = by_day[event.point.trade_date]
        assert event.label.outcome_value is not None
        assert control.label.outcome_value is not None
        conditional.append(float(event.label.outcome_value))
        controls.append(float(control.label.outcome_value))
    effects = {
        day: mean(values[0]) - mean(values[1])
        for day, values in by_day.items()
        if values[0] and values[1]
    }
    if not effects:
        return math.nan, math.nan, math.nan
    point = mean(effects.values())
    rng = random.Random(seed ^ int(canonical_hash(cell_id)[7:23], 16))
    sampled = []
    days = sorted(effects)
    for _ in range(iterations):
        sample = [effects[days[rng.randrange(len(days))]] for _ in days]
        sampled.append(mean(sample))
    sampled.sort()
    low_index = max(0, int(0.025 * len(sampled)) - 1)
    high_index = min(len(sampled) - 1, int(0.975 * len(sampled)))
    return point, sampled[low_index], sampled[high_index]


def _evidence_id(cell_id: str, role: str, row_ref: str) -> str:
    digest = canonical_hash({
        "cell_id": cell_id,
        "role": role,
        "row_ref": row_ref,
    }).removeprefix("sha256:")
    return f"cube_evidence_{digest[:24]}"


def _evaluate_cell(
    *,
    cell: Mapping[str, Any],
    features: Mapping[str, MarketSeries],
    conditions: Mapping[str, MarketSeries],
    price: MarketSeries,
    scope: Mapping[str, Any],
    config: Mapping[str, Any],
    search_family_size: int,
) -> tuple[dict[str, Any], tuple[dict[str, Any], ...]]:
    cell_id = str(cell["cube_cell_id"])
    feature = features[str(cell["feature_id"])]
    condition = conditions[str(cell["condition_id"])]
    horizon = HorizonSpec(
        basis=str(cell["horizon_basis"]),
        size=str(cell["horizon"]),
        duration=normalize_duration(str(cell["horizon"]), "cell.horizon"),
        nanos=int(cell["horizon_ns"]),
    )
    outcomes, eligible, censored = _event_outcomes(
        feature=feature,
        condition=condition,
        price=price,
        cell=cell,
        scope=scope,
        config=config,
        horizon=horizon,
    )
    conditional = _select_days(
        [row for row in outcomes if row.condition],
        str(cell["sample_unit"]),
    )
    controls = _select_days(
        [row for row in outcomes if not row.condition],
        str(cell["sample_unit"]),
    )
    all_outcomes = _select_days(outcomes, str(cell["sample_unit"]))
    pairs = _match_controls(conditional, controls)
    flags = set(feature.quality_flags)
    flags.update(condition.quality_flags)
    flags.update(price.quality_flags)
    for event in all_outcomes:
        flags.update(event.label.quality_flags)
    coverage = (len(conditional) / eligible) if eligible else None
    minimum_samples = max(
        int(config["minimum_samples"]),
        int(
            json.loads(str(cell["details_json"])).get(
                "minimum_samples",
                config["minimum_samples"],
            )
        ),
    )
    minimum_days = int(config["minimum_days"])
    n_days = len({event.point.trade_date for event in conditional})
    if not eligible:
        status = "INSUFFICIENT_COVERAGE"
        reason = "NO_FEATURE_OBSERVATIONS_IN_DISCOVERY_SCOPE"
        effect = matched_effect = low = high = None
        direction = None
    elif len(conditional) < minimum_samples:
        status = "INSUFFICIENT_COVERAGE"
        reason = "INSUFFICIENT_CONDITIONAL_SAMPLES"
        effect = matched_effect = low = high = None
        direction = None
    elif n_days < minimum_days:
        status = "INSUFFICIENT_COVERAGE"
        reason = "INSUFFICIENT_INDEPENDENT_DAYS"
        effect = matched_effect = low = high = None
        direction = None
    elif not pairs:
        status = "INSUFFICIENT_CONTROLS"
        reason = "NO_MATCHED_CONDITION_FALSE_CONTROLS"
        effect = matched_effect = low = high = None
        direction = None
    else:
        assert all(row.label.outcome_value is not None for row in conditional)
        matched_effect, low, high = _block_bootstrap(
            pairs,
            iterations=int(
                config["resource_budget"]["max_bootstrap_iterations"]
            ),
            seed=int(config["seed"]),
            cell_id=cell_id,
        )
        conditional_mean = mean(
            float(row.label.outcome_value) for row in conditional
        )
        all_mean = mean(
            float(row.label.outcome_value) for row in all_outcomes
        )
        effect = conditional_mean - all_mean
        if any(not math.isfinite(value) for value in (matched_effect, low, high)):
            status = "INCONCLUSIVE"
            reason = "INSUFFICIENT_DAY_BLOCKS"
            matched_effect = low = high = None
            direction = None
        elif low > 0 or high < 0:
            status = "PROMISING_FOR_VALIDATION"
            reason = None
            direction = "positive" if matched_effect > 0 else "negative"
        else:
            status = "INCONCLUSIVE"
            reason = "INTERVAL_INCLUDES_ZERO"
            direction = "positive" if matched_effect > 0 else "negative"
    result_id = "cube_result_" + canonical_hash({
        "cell_id": cell_id,
        "status": status,
        "minimum_samples": minimum_samples,
    }).removeprefix("sha256:")[:24]
    result_row = {
        "result_id": result_id,
        "cube_cell_id": cell_id,
        "hypothesis_id": str(cell["hypothesis_id"]),
        "feature_id": str(cell["feature_id"]),
        "condition_id": str(cell["condition_id"]),
        "horizon_basis": horizon.basis,
        "horizon": horizon.size,
        "horizon_ns": horizon.nanos,
        "outcome_id": str(cell["outcome_id"]),
        "status": status,
        "status_reason": reason,
        "direction": direction,
        "effect_matched": matched_effect,
        "effect_unconditioned": effect,
        "ci_low": low,
        "ci_high": high,
        "n_events": len(conditional),
        "n_controls": len(pairs),
        "n_days": n_days,
        "coverage": coverage,
        "censored": censored,
        "search_family_size": search_family_size,
        "bootstrap_iterations": int(
            config["resource_budget"]["max_bootstrap_iterations"]
        ),
        "outcome_transform": str(config["outcome_transform"]),
        "quality_flags": sorted(flags),
    }
    evidence = []
    for event, control in pairs:
        evidence.append({
            "evidence_id": _evidence_id(
                cell_id,
                "matched_conditional_outcome",
                event.point.row_ref,
            ),
            "cube_cell_id": cell_id,
            "hypothesis_id": str(cell["hypothesis_id"]),
            "evidence_role": "matched_conditional_outcome",
            "source_id": str(cell["feature_ref"]),
            "source_ref": str(cell["feature_ref"]),
            "instrument_id": event.point.instrument_id,
            "trade_date": event.point.trade_date,
            "session_id": event.point.session_id,
            "decision_time": event.label.decision_time,
            "event_time": event.point.event_time,
            "available_time": event.point.available_time,
            "target_time": event.label.target_time,
            "horizon_age_ms": event.label.horizon_age_ms,
            "outcome_value": event.label.outcome_value,
            "matched_control_ref": control.point.row_ref,
            "status": event.label.status,
            "details_json": canonical_json({
                "condition_id": cell["condition_id"],
                "control_decision_time": time_text(control.label.decision_time),
                "start_time": (
                    time_text(event.label.start_time)
                    if event.label.start_time is not None else None
                ),
                "end_time": (
                    time_text(event.label.end_time)
                    if event.label.end_time is not None else None
                ),
            }),
        })
    return result_row, tuple(evidence)


def _planned_result(
    cell: Mapping[str, Any],
    *,
    search_family_size: int,
    quality_flags: Sequence[str],
) -> dict[str, Any]:
    result_id = "cube_result_" + canonical_hash({
        "cell_id": cell["cube_cell_id"],
        "status": "PLANNED",
    }).removeprefix("sha256:")[:24]
    return {
        "result_id": result_id,
        "cube_cell_id": str(cell["cube_cell_id"]),
        "hypothesis_id": str(cell["hypothesis_id"]),
        "feature_id": str(cell["feature_id"]),
        "condition_id": str(cell["condition_id"]),
        "horizon_basis": str(cell["horizon_basis"]),
        "horizon": str(cell["horizon"]),
        "horizon_ns": int(cell["horizon_ns"]),
        "outcome_id": str(cell["outcome_id"]),
        "status": "PLANNED",
        "status_reason": "EVALUATION_NOT_REQUESTED",
        "direction": None,
        "effect_matched": None,
        "effect_unconditioned": None,
        "ci_low": None,
        "ci_high": None,
        "n_events": 0,
        "n_controls": 0,
        "n_days": 0,
        "coverage": None,
        "censored": 0,
        "search_family_size": search_family_size,
        "bootstrap_iterations": 0,
        "outcome_transform": "not_evaluated",
        "quality_flags": sorted(set(quality_flags) | {"not_evaluated"}),
    }


def _source_evidence(
    *,
    cell: Mapping[str, Any],
    hypothesis_ref: ArtifactRef,
) -> dict[str, Any]:
    return {
        "evidence_id": _evidence_id(
            str(cell["cube_cell_id"]),
            "source_hypothesis",
            hypothesis_ref.artifact_id,
        ),
        "cube_cell_id": str(cell["cube_cell_id"]),
        "hypothesis_id": str(cell["hypothesis_id"]),
        "evidence_role": "source_hypothesis",
        "source_id": hypothesis_ref.artifact_id,
        "source_ref": hypothesis_ref.content_hash,
        "instrument_id": None,
        "trade_date": None,
        "session_id": None,
        "decision_time": None,
        "event_time": None,
        "available_time": None,
        "target_time": None,
        "horizon_age_ms": None,
        "outcome_value": None,
        "matched_control_ref": None,
        "status": "REGISTERED",
        "details_json": canonical_json({
            "fit_split": cell["fit_split"],
            "registered_before_test": True,
        }),
    }


def execute_cube(
    document: Mapping[str, Any],
) -> CubeExecution:
    """Execute planning/evaluation independently of Registry and owner queues."""
    resolved = resolve_cube_config(document)
    hypothesis_manifest, cards, hypothesis_flags = load_hypothesis_source(resolved)
    candidates = generate_cube_candidates(resolved, cards)
    config = resolved.config
    input_refs = [resolved.hypothesis_ref]
    input_hashes = {
        resolved.hypothesis_ref.artifact_id: resolved.hypothesis_ref.content_hash,
    }
    results: list[dict[str, Any]] = []
    evidence: list[dict[str, Any]] = []
    if config["evaluation_mode"] == "plan_only":
        for cell in candidates.cells:
            results.append(_planned_result(
                cell,
                search_family_size=candidates.search_family_size,
                quality_flags=hypothesis_flags,
            ))
            evidence.append(_source_evidence(
                cell=cell,
                hypothesis_ref=resolved.hypothesis_ref,
            ))
    else:
        max_rows = int(config["resource_budget"]["max_series_rows"])
        feature_specs = {
            str(row["feature_id"]): SeriesSpec(
                str(row["feature_id"]),
                str(row["ref"]),
                _artifact_ref(
                    row["series_ref"],
                    f"features.{row['feature_id']}.series_ref",
                ),
            )
            for row in config["features"]
        }
        condition_specs = {
            str(row["condition_id"]): SeriesSpec(
                str(row["condition_id"]),
                str(row["ref"]),
                _artifact_ref(
                    row["series_ref"],
                    f"conditions.{row['condition_id']}.series_ref",
                ),
            )
            for row in config["conditions"]
        }
        features = {
            key: load_series(spec, value_column="value", max_rows=max_rows)
            for key, spec in feature_specs.items()
        }
        conditions = {
            key: load_series(spec, value_column="value", max_rows=max_rows)
            for key, spec in condition_specs.items()
        }
        price_spec = SeriesSpec(
            "price",
            "price_series",
            _artifact_ref(config["price_series_ref"], "price_series_ref"),
        )
        price = load_series(price_spec, value_column="price", max_rows=max_rows)
        for series in (*features.values(), *conditions.values(), price):
            assert series.spec.artifact_ref is not None
            input_refs.append(series.spec.artifact_ref)
            input_hashes[series.spec.artifact_ref.artifact_id] = (
                series.spec.artifact_ref.content_hash
            )
        for cell in candidates.cells:
            result_row, cell_evidence = _evaluate_cell(
                cell=cell,
                features=features,
                conditions=conditions,
                price=price,
                scope=config["discovery_scope"],
                config=config,
                search_family_size=candidates.search_family_size,
            )
            results.append(result_row)
            evidence.append(_source_evidence(
                cell=cell,
                hypothesis_ref=resolved.hypothesis_ref,
            ))
            evidence.extend(cell_evidence)
    result_counts: defaultdict[str, int] = defaultdict(int)
    for row in results:
        result_counts[str(row["status"])] += 1
    trial_counts: defaultdict[str, int] = defaultdict(int)
    for row in candidates.trials:
        trial_counts[str(row["status"])] += 1
    all_flags = set(hypothesis_flags)
    for row in results:
        all_flags.update(str(flag) for flag in row["quality_flags"])
    quality = {
        "schema_version": CUBE_QUALITY_SCHEMA_VERSION,
        "evaluation_mode": config["evaluation_mode"],
        "counts": {
            "hypotheses": len(cards),
            "proposed_trials": len(candidates.trials),
            "registered_cells": len(candidates.cells),
            "result_rows": len(results),
            "evidence_rows": len(evidence),
            "budget_rejected": trial_counts.get("BUDGET_REJECTED", 0),
            "duplicate_trials": trial_counts.get("DUPLICATE", 0),
            "accepted_trials": trial_counts.get("ACCEPTED", 0),
        },
        "trial_status_counts": dict(sorted(trial_counts.items())),
        "result_status_counts": dict(sorted(result_counts.items())),
        "promising_for_validation": result_counts.get(
            "PROMISING_FOR_VALIDATION", 0
        ),
        "quality_flags": sorted(all_flags),
        "notice": (
            "Cube results are Discovery-split observations. "
            "PROMISING_FOR_VALIDATION is not a confirmed finding, "
            "holdout result or tradability claim."
        ),
        "source_manifest": {
            "artifact_id": hypothesis_manifest.artifact_id,
            "content_hash": hypothesis_manifest.content_hash,
            "split_id": hypothesis_manifest.split_id,
        },
        "search_policy": {
            "seed": config["seed"],
            "registered_before_test": True,
            "holdout_used_for_candidate_generation": False,
            "all_trials_retained": True,
        },
    }
    registry = {
        "schema_version": CUBE_REGISTRY_SCHEMA_VERSION,
        "split_id": config["split_ref"]["split_id"],
        "discovery_dataset_id": config["discovery_dataset_id"],
        "search_family_id": config["search_family_id"],
        "source_hypothesis_registry_ref": resolved.hypothesis_ref.to_dict(),
        "hypothesis_ids": sorted(
            str(card.card["hypothesis_id"]) for card in cards
        ),
        "cells": list(candidates.cells),
        "trials": list(candidates.trials),
        "research_notice": quality["notice"],
    }
    return CubeExecution(
        registry=registry,
        cells=candidates.cells,
        trials=candidates.trials,
        results=tuple(results),
        evidence=tuple(evidence),
        quality=quality,
        input_hashes=input_hashes,
        input_refs=tuple(input_refs),
        time_min=hypothesis_manifest.time_min,
        time_max=hypothesis_manifest.time_max,
    )


def _runtime_code_revision() -> str:
    digest = hashlib.sha256()
    for path in (
        Path(__file__),
        Path(__file__).with_name("discovery_cube_schemas.py"),
    ):
        digest.update(path.name.encode("utf-8"))
        digest.update(b"\0")
        digest.update(path.read_bytes())
        digest.update(b"\0")
    return f"{STAGE_VERSION}+source:{digest.hexdigest()[:16]}"


def _json_validator(expected_schema: str):
    def validate(path: Path) -> None:
        try:
            value = json.loads(path.read_text(encoding="utf-8"))
        except (OSError, json.JSONDecodeError) as exc:
            raise ArtifactValidationError(f"invalid cube JSON: {exc}") from exc
        if not isinstance(value, dict) or value.get("schema_version") != expected_schema:
            raise ArtifactValidationError(
                f"cube JSON must use schema {expected_schema}"
            )

    return validate


def _parquet_validator(schema: pa.Schema):
    def validate(path: Path) -> None:
        try:
            actual = pq.read_schema(path)
        except Exception as exc:
            raise ArtifactValidationError(f"cannot read cube Parquet: {exc}") from exc
        if not actual.equals(schema, check_metadata=False):
            raise ArtifactValidationError(
                "cube Parquet schema does not match its contract"
            )

    return validate


def _store(root: Path) -> ArtifactStore:
    store = ArtifactStore(root)
    store.register_validator(
        "cube_registry",
        CUBE_REGISTRY_SCHEMA_VERSION,
        _json_validator(CUBE_REGISTRY_SCHEMA_VERSION),
    )
    store.register_validator(
        "cube_cell_table",
        CUBE_CELL_SCHEMA_VERSION,
        _parquet_validator(CUBE_CELL_SCHEMA),
    )
    store.register_validator(
        "cube_trial_table",
        CUBE_TRIAL_SCHEMA_VERSION,
        _parquet_validator(CUBE_TRIAL_SCHEMA),
    )
    store.register_validator(
        "cube_result_table",
        CUBE_RESULT_SCHEMA_VERSION,
        _parquet_validator(CUBE_RESULT_SCHEMA),
    )
    store.register_validator(
        "cube_evidence_table",
        CUBE_EVIDENCE_SCHEMA_VERSION,
        _parquet_validator(CUBE_EVIDENCE_SCHEMA),
    )
    store.register_validator(
        "cube_quality_report",
        CUBE_QUALITY_SCHEMA_VERSION,
        _json_validator(CUBE_QUALITY_SCHEMA_VERSION),
    )
    store.register_validator(
        "cube_manifest",
        CUBE_MANIFEST_SCHEMA_VERSION,
        _json_validator(CUBE_MANIFEST_SCHEMA_VERSION),
    )
    return store


def _existing_bundle(
    *,
    store: ArtifactStore,
    run_id: str,
    stage_run_id: str,
) -> dict[str, Any] | None:
    root = store.root / "runs" / run_id / "stages" / stage_run_id / "artifacts"
    aliases = (
        "registry",
        "cells",
        "trials",
        "results",
        "evidence",
        "quality",
        "manifest",
    )
    if not all((root / alias / "manifest.json").is_file() for alias in aliases):
        return None
    refs: dict[str, ArtifactRef] = {}
    try:
        for alias in aliases:
            manifest = ArtifactManifest.from_dict(
                json.loads(
                    (root / alias / "manifest.json").read_text(encoding="utf-8")
                )
            )
            ref = manifest.to_ref()
            store.verify(ref)
            refs[alias] = ref
    except (
        ArtifactError,
        ArtifactValidationError,
        OSError,
        ValueError,
        json.JSONDecodeError,
    ):
        return None
    registry = json.loads(
        artifact_path(refs["registry"].uri).read_text(encoding="utf-8")
    )
    quality = json.loads(
        artifact_path(refs["quality"].uri).read_text(encoding="utf-8")
    )
    return {
        "schema_version": "cube_run_result_v1",
        "status": "COMPLETE",
        "cached": True,
        "run_id": run_id,
        "stage_run_id": stage_run_id,
        "registry": registry,
        "quality": quality,
        "artifacts": {alias: ref.to_dict() for alias, ref in refs.items()},
    }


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
        row_count=len(rows),
        quality_flags=list(quality_flags),
    )
    table = (
        pa.Table.from_pylist(list(rows), schema=schema)
        if rows
        else pa.Table.from_arrays(
            [pa.array([], type=field.type) for field in schema],
            schema=schema,
        )
    )
    pq.write_table(table, path, compression="zstd")
    return transaction.register_output(alias)


def write_cube_bundle(
    document: Mapping[str, Any],
    *,
    root: Path | str,
    code_revision: str | None = None,
    fault_hook=None,
) -> dict[str, Any]:
    """Execute and atomically publish a schema-complete Discovery Cube."""
    started = time.perf_counter()
    code_revision = code_revision or _runtime_code_revision()
    resolved = resolve_cube_config(document)
    execution = execute_cube(document)
    run_identity = canonical_hash({
        "config_hash": resolved.config_hash,
        "input_hashes": execution.input_hashes,
        "hypothesis_ids": execution.registry["hypothesis_ids"],
        "code_revision": code_revision,
    })
    seed = run_identity.removeprefix("sha256:")[:32]
    run_id = f"run_discovery_cube_{seed}"
    stage_run_id = f"stage_discovery_cube_{seed}"
    store = _store(Path(root))
    existing = _existing_bundle(
        store=store,
        run_id=run_id,
        stage_run_id=stage_run_id,
    )
    if existing is not None:
        return existing
    quality_flags = tuple(execution.quality["quality_flags"])
    context = RunContext(
        run_id=run_id,
        config_hash=resolved.config_hash,
        split_id=resolved.config["split_ref"]["split_id"],
        data_snapshot_id=canonical_hash(execution.input_hashes),
        as_of_cutoff=resolved.config["discovery_scope"]["end"],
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
            "discovery_dataset_id": resolved.config["discovery_dataset_id"],
            "search_family_id": resolved.config["search_family_id"],
        },
        code_revision=code_revision,
    )
    unique_inputs = {
        ref.artifact_id: ref
        for ref in execution.input_refs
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
        registry = {
            **execution.registry,
            "run_identity_hash": run_identity,
            "evaluation_mode": resolved.config["evaluation_mode"],
            "discovery_scope": resolved.config["discovery_scope"],
        }
        registry_ref = transaction.write_json(
            "registry",
            registry,
            artifact_type="cube_registry",
            schema_version=CUBE_REGISTRY_SCHEMA_VERSION,
            row_count=len(execution.cells),
            time_min=execution.time_min,
            time_max=execution.time_max,
            quality_flags=quality_flags,
        )
        cell_ref = _write_table(
            transaction,
            "cells",
            execution.cells,
            artifact_type="cube_cell_table",
            schema_version=CUBE_CELL_SCHEMA_VERSION,
            schema=CUBE_CELL_SCHEMA,
            quality_flags=quality_flags,
        )
        trial_ref = _write_table(
            transaction,
            "trials",
            execution.trials,
            artifact_type="cube_trial_table",
            schema_version=CUBE_TRIAL_SCHEMA_VERSION,
            schema=CUBE_TRIAL_SCHEMA,
            quality_flags=quality_flags,
        )
        result_ref = _write_table(
            transaction,
            "results",
            execution.results,
            artifact_type="cube_result_table",
            schema_version=CUBE_RESULT_SCHEMA_VERSION,
            schema=CUBE_RESULT_SCHEMA,
            quality_flags=quality_flags,
        )
        evidence_ref = _write_table(
            transaction,
            "evidence",
            execution.evidence,
            artifact_type="cube_evidence_table",
            schema_version=CUBE_EVIDENCE_SCHEMA_VERSION,
            schema=CUBE_EVIDENCE_SCHEMA,
            quality_flags=quality_flags,
        )
        quality_ref = transaction.write_json(
            "quality",
            execution.quality,
            artifact_type="cube_quality_report",
            schema_version=CUBE_QUALITY_SCHEMA_VERSION,
            row_count=len(execution.results),
            time_min=execution.time_min,
            time_max=execution.time_max,
            quality_flags=quality_flags,
        )
        if fault_hook is not None:
            fault_hook("after_core_outputs", {"run_id": run_id})
        final_refs = {
            "registry": transaction.final_ref(registry_ref),
            "cells": transaction.final_ref(cell_ref),
            "trials": transaction.final_ref(trial_ref),
            "results": transaction.final_ref(result_ref),
            "evidence": transaction.final_ref(evidence_ref),
            "quality": transaction.final_ref(quality_ref),
        }
        manifest = {
            "schema_version": CUBE_MANIFEST_SCHEMA_VERSION,
            "engine": STAGE_NAME,
            "engine_version": STAGE_VERSION,
            "run_id": run_id,
            "stage_run_id": stage_run_id,
            "run_identity_hash": run_identity,
            "config": resolved.config,
            "config_hash": resolved.config_hash,
            "input_hashes": execution.input_hashes,
            "source_hypothesis_registry_ref": resolved.hypothesis_ref.to_dict(),
            "code_revision": code_revision,
            "evaluation_mode": resolved.config["evaluation_mode"],
            "counts": {
                "trial_rows": len(execution.trials),
                "cell_rows": len(execution.cells),
                "result_rows": len(execution.results),
                "evidence_rows": len(execution.evidence),
            },
            "search_family_size": len(execution.trials),
            "holdout_used_for_candidate_generation": False,
            "artifacts": {
                alias: ref.to_dict() for alias, ref in final_refs.items()
            },
            "quality_flags": list(quality_flags),
            "elapsed_ms": round((time.perf_counter() - started) * 1000, 3),
        }
        manifest_ref = transaction.write_json(
            "manifest",
            manifest,
            artifact_type="cube_manifest",
            schema_version=CUBE_MANIFEST_SCHEMA_VERSION,
            row_count=1,
            time_min=execution.time_min,
            time_max=execution.time_max,
            quality_flags=quality_flags,
        )
        transaction.prepare(
            StageResult(
                artifacts={
                    "registry": registry_ref,
                    "cells": cell_ref,
                    "trials": trial_ref,
                    "results": result_ref,
                    "evidence": evidence_ref,
                    "quality": quality_ref,
                    "manifest": manifest_ref,
                },
                metrics={
                    "cells": len(execution.cells),
                    "trials": len(execution.trials),
                    "results": len(execution.results),
                    "evidence": len(execution.evidence),
                },
            ),
            code_revision,
        )
        published = transaction.publish()
        return {
            "schema_version": "cube_run_result_v1",
            "status": "COMPLETE",
            "run_id": run_id,
            "stage_run_id": stage_run_id,
            "registry": registry,
            "quality": execution.quality,
            "artifacts": {
                alias: ref.to_dict() for alias, ref in published.items()
            },
            "elapsed_ms": round((time.perf_counter() - started) * 1000, 3),
        }
    except Exception:
        transaction.abort()
        raise


def main(argv: Sequence[str] | None = None) -> int:
    parser = argparse.ArgumentParser(
        description="Plan or evaluate a bounded Feature x Condition x Horizon cube."
    )
    parser.add_argument("--config", required=True, type=Path)
    parser.add_argument("--artifacts-root", required=True, type=Path)
    parser.add_argument("--code-revision", default=None)
    args = parser.parse_args(argv)
    document = json.loads(args.config.read_text(encoding="utf-8"))
    result = write_cube_bundle(
        document,
        root=args.artifacts_root,
        code_revision=args.code_revision,
    )
    print(canonical_json({
        "status": result["status"],
        "cached": result.get("cached", False),
        "run_id": result["run_id"],
        "stage_run_id": result["stage_run_id"],
        "counts": result["quality"]["counts"],
    }))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
