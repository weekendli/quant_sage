"""Rule-based, falsifiable hypothesis generation from phenomenon Cards."""

from __future__ import annotations

import argparse
import hashlib
import json
from collections import defaultdict
from collections.abc import Mapping, Sequence
from dataclasses import dataclass
from datetime import datetime
from pathlib import Path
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

from .detectors.common import (
    DetectorConfigError,
    canonical_hash,
    duration_ns,
    iso_time,
    normalize_duration,
    require_object,
    required_text,
    strict_bool,
    strict_int,
    time_text,
)
from .hypothesis_schemas import (
    HYPOTHESIS_EVIDENCE_SCHEMA,
    HYPOTHESIS_EVIDENCE_SCHEMA_VERSION,
    HYPOTHESIS_MANIFEST_SCHEMA_VERSION,
    HYPOTHESIS_PROPOSAL_LOG_SCHEMA,
    HYPOTHESIS_PROPOSAL_LOG_SCHEMA_VERSION,
    HYPOTHESIS_QUALITY_SCHEMA_VERSION,
    HYPOTHESIS_REGISTRY_SCHEMA_VERSION,
    empty_hypothesis_evidence,
    empty_hypothesis_proposal_log,
)

SCHEMA_VERSION = "hypothesis_generation_v1"
CARD_SCHEMA_VERSION = "hypothesis_card_v1"
PHENOMENON_CARD_SCHEMA_VERSION = "phenomenon_card_v1"
PHENOMENON_REGISTRY_SCHEMA_VERSION = "phenomenon_registry_v1"
CODE_REVISION = "hypothesis_generation_v1"
GENERATOR_IDS = ("G1", "G2", "G3", "G4", "G5", "G6")
OBSERVABLE_ROLES = {"feature", "event", "regime"}


class HypothesisConfigError(DetectorConfigError):
    code = "INVALID_HYPOTHESIS_CONFIG"


class HypothesisDependencyError(DetectorConfigError):
    code = "HYPOTHESIS_DEPENDENCY_MISSING"


class HypothesisResourceError(DetectorConfigError):
    code = "HYPOTHESIS_RESOURCE_BUDGET_EXCEEDED"


def _runtime_code_revision() -> str:
    digest = hashlib.sha256()
    for path in sorted((
        Path(__file__),
        Path(__file__).with_name("hypothesis_schemas.py"),
    )):
        digest.update(path.name.encode("utf-8"))
        digest.update(b"\0")
        digest.update(path.read_bytes())
        digest.update(b"\0")
    return f"{CODE_REVISION}+source:{digest.hexdigest()[:16]}"


def _strict_hash(value: Any, path: str) -> str:
    text = required_text(value, path)
    if (
        len(text) != 71
        or not text.startswith("sha256:")
        or any(char not in "0123456789abcdef" for char in text[7:])
    ):
        raise HypothesisConfigError(f"{path} must be sha256:<64 lowercase hex>")
    return text


def _artifact_ref(value: Any, path: str) -> ArtifactRef:
    document = require_object(
        value,
        required={"artifact_id", "artifact_type", "schema_version", "uri", "content_hash"},
        optional={
            "manifest_uri",
            "partition_keys",
            "row_count",
            "time_min",
            "time_max",
            "run_id",
            "stage_run_id",
            "stage_name",
            "stage_version",
            "cache_key",
        },
        path=path,
    )
    _strict_hash(document["content_hash"], f"{path}.content_hash")
    try:
        return ArtifactRef.from_dict(document)
    except (TypeError, ValueError) as exc:
        raise HypothesisConfigError(f"{path} is invalid: {exc}") from exc


def _verify_split_ref(split_ref: Mapping[str, Any]) -> None:
    path = artifact_path(str(split_ref["uri"]))
    if not path.is_file():
        raise HypothesisDependencyError(f"frozen split artifact is missing: {path}")
    if hash_path(path) != split_ref["content_hash"]:
        raise HypothesisDependencyError("frozen split artifact hash changed")
    try:
        document = json.loads(path.read_text(encoding="utf-8"))
    except (OSError, json.JSONDecodeError) as exc:
        raise HypothesisDependencyError(f"frozen split artifact is invalid: {exc}") from exc
    if document.get("split_id") != split_ref["split_id"]:
        raise HypothesisDependencyError(
            "split_ref.split_id disagrees with the frozen split artifact"
        )


@dataclass(frozen=True)
class ObservableSpec:
    observable_id: str
    role: str
    ref: str


@dataclass(frozen=True)
class OutcomeSpec:
    outcome_id: str
    target_ref: str
    horizons: tuple[str, ...]
    direction: str
    generator_ids: tuple[str, ...]


@dataclass(frozen=True)
class ControlSpec:
    control_id: str
    ref: str


@dataclass(frozen=True)
class ResolvedHypothesisConfig:
    config: Mapping[str, Any]
    registry_ref: ArtifactRef
    observables: Mapping[str, ObservableSpec]
    outcomes: Mapping[str, OutcomeSpec]
    controls: Mapping[str, ControlSpec]
    config_hash: str


@dataclass(frozen=True)
class PhenomenonSource:
    cards: tuple[Mapping[str, Any], ...]
    registry: Mapping[str, Any]
    registry_manifest: ArtifactManifest
    ref: ArtifactRef
    quality_flags: tuple[str, ...]


@dataclass(frozen=True)
class GenerationResult:
    cards: tuple[dict[str, Any], ...]
    evidence_rows: tuple[dict[str, Any], ...]
    proposal_log: tuple[dict[str, Any], ...]
    quality: Mapping[str, Any]


@dataclass
class _Attempt:
    ordinal: int
    generator: str
    phenomenon: Mapping[str, Any]
    outcome: OutcomeSpec
    semantic: dict[str, Any]
    priority: int
    status: str = "CANDIDATE"
    reason_code: str | None = None
    reason: str | None = None
    final_hypothesis_id: str | None = None


def _observable_spec(value: Any, path: str) -> ObservableSpec:
    document = require_object(
        value,
        required={"observable_id", "role", "ref"},
        path=path,
    )
    role = required_text(document["role"], f"{path}.role")
    if role not in OBSERVABLE_ROLES:
        raise HypothesisConfigError(
            f"{path}.role must be one of {sorted(OBSERVABLE_ROLES)}"
        )
    return ObservableSpec(
        observable_id=required_text(
            document["observable_id"], f"{path}.observable_id"
        ),
        role=role,
        ref=required_text(document["ref"], f"{path}.ref"),
    )


def _outcome_spec(value: Any, path: str) -> OutcomeSpec:
    document = require_object(
        value,
        required={
            "outcome_id", "target_ref", "horizons", "direction", "generator_ids",
        },
        path=path,
    )
    horizons_raw = document["horizons"]
    if not isinstance(horizons_raw, list) or not horizons_raw:
        raise HypothesisConfigError(f"{path}.horizons must be a non-empty array")
    horizons = tuple(
        duration_ns(normalize_duration(item, f"{path}.horizons[]"))
        for item in horizons_raw
    )
    if len(set(horizons)) != len(horizons):
        raise HypothesisConfigError(f"{path}.horizons must be unique")
    direction = required_text(document["direction"], f"{path}.direction")
    if direction != "two_sided":
        raise HypothesisConfigError(
            f"{path}.direction must be two_sided before empirical evaluation"
        )
    generators = document["generator_ids"]
    if not isinstance(generators, list) or not generators:
        raise HypothesisConfigError(f"{path}.generator_ids must be non-empty")
    normalized_generators = tuple(
        required_text(item, f"{path}.generator_ids[]") for item in generators
    )
    if len(set(normalized_generators)) != len(normalized_generators):
        raise HypothesisConfigError(f"{path}.generator_ids must be unique")
    unknown = set(normalized_generators) - set(GENERATOR_IDS)
    if unknown:
        raise HypothesisConfigError(
            f"{path}.generator_ids contains unsupported generators: {sorted(unknown)}"
        )
    return OutcomeSpec(
        outcome_id=required_text(document["outcome_id"], f"{path}.outcome_id"),
        target_ref=required_text(document["target_ref"], f"{path}.target_ref"),
        horizons=horizons,
        direction=direction,
        generator_ids=normalized_generators,
    )


def _control_spec(value: Any, path: str) -> ControlSpec:
    document = require_object(
        value,
        required={"control_id", "ref"},
        path=path,
    )
    return ControlSpec(
        control_id=required_text(document["control_id"], f"{path}.control_id"),
        ref=required_text(document["ref"], f"{path}.ref"),
    )


def resolve_hypothesis_config(
    document: Mapping[str, Any],
) -> ResolvedHypothesisConfig:
    """Resolve and validate ``hypothesis_generation_v1``."""
    if not isinstance(document, Mapping):
        raise HypothesisConfigError("hypothesis config must be an object")
    if (
        "hypothesis_generation" in document
        and set(document) != {"hypothesis_generation"}
    ):
        raise HypothesisConfigError(
            "hypothesis_generation must be the only root configuration field"
        )
    raw = document.get("hypothesis_generation", document)
    raw = require_object(
        raw,
        required={
            "schema_version", "enabled", "phenomenon_registry_ref", "split_ref",
            "discovery_dataset_id", "search_family_id", "data_dictionary",
            "generators", "availability_mode", "missing_dependencies",
        },
        optional={
            "resource_budget", "minimum_sample_size", "seed", "proposed_at",
        },
        path="hypothesis_generation",
    )
    if raw["schema_version"] != SCHEMA_VERSION:
        raise HypothesisConfigError(
            f"hypothesis_generation.schema_version must be {SCHEMA_VERSION}"
        )
    if not strict_bool(raw["enabled"], "hypothesis_generation.enabled"):
        raise HypothesisConfigError("hypothesis_generation.enabled must be true")
    if raw["availability_mode"] != "research_only":
        raise HypothesisConfigError("availability_mode must be research_only")
    if raw["missing_dependencies"] != "error":
        raise HypothesisConfigError("missing_dependencies must be error")
    registry_ref = _artifact_ref(
        raw["phenomenon_registry_ref"],
        "hypothesis_generation.phenomenon_registry_ref",
    )
    if registry_ref.schema_version != PHENOMENON_REGISTRY_SCHEMA_VERSION:
        raise HypothesisConfigError(
            "phenomenon_registry_ref.schema_version must be "
            f"{PHENOMENON_REGISTRY_SCHEMA_VERSION}"
        )
    split_raw = require_object(
        raw["split_ref"],
        required={"uri", "content_hash", "split_id"},
        path="hypothesis_generation.split_ref",
    )
    split_ref = {
        "uri": required_text(split_raw["uri"], "split_ref.uri"),
        "content_hash": _strict_hash(
            split_raw["content_hash"], "split_ref.content_hash"
        ),
        "split_id": required_text(split_raw["split_id"], "split_ref.split_id"),
    }
    _verify_split_ref(split_ref)
    generators_raw = raw["generators"]
    if not isinstance(generators_raw, list) or not generators_raw:
        raise HypothesisConfigError("generators must be a non-empty array")
    generators = tuple(
        required_text(item, "generators[]") for item in generators_raw
    )
    if len(set(generators)) != len(generators):
        raise HypothesisConfigError("generators must be unique")
    unknown_generators = set(generators) - set(GENERATOR_IDS)
    if unknown_generators:
        raise HypothesisConfigError(
            f"unsupported generators: {sorted(unknown_generators)}"
        )
    dictionary = require_object(
        raw["data_dictionary"],
        required={"observables", "outcomes", "controls"},
        path="hypothesis_generation.data_dictionary",
    )
    observables_raw = dictionary["observables"]
    if not isinstance(observables_raw, list) or not observables_raw:
        raise HypothesisConfigError("data_dictionary.observables must be non-empty")
    observables = tuple(
        _observable_spec(item, f"data_dictionary.observables[{index}]")
        for index, item in enumerate(observables_raw)
    )
    if len({item.observable_id for item in observables}) != len(observables):
        raise HypothesisConfigError("observable_id values must be unique")
    outcomes_raw = dictionary["outcomes"]
    if not isinstance(outcomes_raw, list) or not outcomes_raw:
        raise HypothesisConfigError("data_dictionary.outcomes must be non-empty")
    outcomes = tuple(
        _outcome_spec(item, f"data_dictionary.outcomes[{index}]")
        for index, item in enumerate(outcomes_raw)
    )
    if len({item.outcome_id for item in outcomes}) != len(outcomes):
        raise HypothesisConfigError("outcome_id values must be unique")
    controls_raw = dictionary["controls"]
    if not isinstance(controls_raw, list) or not controls_raw:
        raise HypothesisConfigError("data_dictionary.controls must be non-empty")
    controls = tuple(
        _control_spec(item, f"data_dictionary.controls[{index}]")
        for index, item in enumerate(controls_raw)
    )
    if len({item.control_id for item in controls}) != len(controls):
        raise HypothesisConfigError("control_id values must be unique")
    for generator in generators:
        if not any(generator in outcome.generator_ids for outcome in outcomes):
            raise HypothesisConfigError(
                f"generator {generator} has no configured legal outcome"
            )
    budget_raw = raw.get("resource_budget", {})
    budget = require_object(
        budget_raw,
        required=set(),
        optional={
            "max_candidates_per_phenomenon",
            "max_total_candidates",
            "max_hypotheses",
        },
        path="hypothesis_generation.resource_budget",
    )
    default_budget = {
        "max_candidates_per_phenomenon": 8,
        "max_total_candidates": 512,
        "max_hypotheses": 128,
    }
    normalized_budget = {
        key: strict_int(
            budget.get(key, value),
            f"resource_budget.{key}",
            minimum=1,
        )
        for key, value in default_budget.items()
    }
    proposed_at = raw.get("proposed_at")
    if proposed_at is not None:
        proposed_at = time_text(iso_time(proposed_at, "proposed_at"))
    normalized = {
        "schema_version": SCHEMA_VERSION,
        "enabled": True,
        "phenomenon_registry_ref": registry_ref.to_dict(),
        "split_ref": split_ref,
        "discovery_dataset_id": required_text(
            raw["discovery_dataset_id"], "discovery_dataset_id"
        ),
        "search_family_id": required_text(
            raw["search_family_id"], "search_family_id"
        ),
        "data_dictionary": {
            "observables": [
                {
                    "observable_id": item.observable_id,
                    "role": item.role,
                    "ref": item.ref,
                }
                for item in sorted(observables, key=lambda row: row.observable_id)
            ],
            "outcomes": [
                {
                    "outcome_id": item.outcome_id,
                    "target_ref": item.target_ref,
                    "horizons": list(item.horizons),
                    "direction": item.direction,
                    "generator_ids": list(item.generator_ids),
                }
                for item in sorted(outcomes, key=lambda row: row.outcome_id)
            ],
            "controls": [
                {
                    "control_id": item.control_id,
                    "ref": item.ref,
                }
                for item in sorted(controls, key=lambda row: row.control_id)
            ],
        },
        "generators": list(generators),
        "resource_budget": normalized_budget,
        "minimum_sample_size": strict_int(
            raw.get("minimum_sample_size", 20),
            "minimum_sample_size",
            minimum=1,
        ),
        "seed": strict_int(raw.get("seed", 0), "seed", minimum=0),
        "proposed_at": proposed_at,
        "availability_mode": "research_only",
        "missing_dependencies": "error",
    }
    return ResolvedHypothesisConfig(
        config=normalized,
        registry_ref=registry_ref,
        observables={
            item.observable_id: item for item in observables
        },
        outcomes={
            item.outcome_id: item for item in outcomes
        },
        controls={
            item.control_id: item for item in controls
        },
        config_hash=canonical_hash(normalized),
    )


def _verify_ref(ref: ArtifactRef) -> tuple[ArtifactManifest, dict[str, Any]]:
    path = artifact_path(ref.uri)
    if not path.is_file():
        raise HypothesisDependencyError(f"input artifact is missing: {path}")
    if hash_path(path) != ref.content_hash:
        raise HypothesisDependencyError("input artifact content hash changed")
    if not ref.manifest_uri:
        raise HypothesisDependencyError("input artifact has no manifest URI")
    manifest_path = artifact_path(ref.manifest_uri)
    if not manifest_path.is_file():
        raise HypothesisDependencyError(
            f"input artifact manifest is missing: {manifest_path}"
        )
    try:
        manifest = ArtifactManifest.from_dict(
            json.loads(manifest_path.read_text(encoding="utf-8"))
        )
        document = json.loads(path.read_text(encoding="utf-8"))
    except Exception as exc:
        raise HypothesisDependencyError(
            f"cannot read input artifact bundle: {exc}"
        ) from exc
    for name, expected in (
        ("artifact_id", ref.artifact_id),
        ("artifact_type", ref.artifact_type),
        ("schema_version", ref.schema_version),
        ("uri", ref.uri),
        ("content_hash", ref.content_hash),
    ):
        if getattr(manifest, name) != expected:
            raise HypothesisDependencyError(
                f"input manifest {name} disagrees with artifact_ref"
            )
    if not isinstance(document, dict):
        raise HypothesisDependencyError("phenomenon registry payload must be an object")
    return manifest, document


def load_phenomenon_source(
    resolved: ResolvedHypothesisConfig,
) -> PhenomenonSource:
    manifest, registry = _verify_ref(resolved.registry_ref)
    if registry.get("schema_version") != PHENOMENON_REGISTRY_SCHEMA_VERSION:
        raise HypothesisDependencyError(
            "phenomenon registry schema_version is unsupported"
        )
    if registry.get("split_id") != resolved.config["split_ref"]["split_id"]:
        raise HypothesisDependencyError(
            "phenomenon registry split_id disagrees with hypothesis config"
        )
    cards_raw = registry.get("cards")
    if not isinstance(cards_raw, list):
        raise HypothesisDependencyError("phenomenon registry cards must be an array")
    cards: list[Mapping[str, Any]] = []
    seen_ids: set[str] = set()
    for index, value in enumerate(cards_raw):
        if not isinstance(value, Mapping):
            raise HypothesisDependencyError(
                f"phenomenon registry cards[{index}] must be an object"
            )
        card = dict(value)
        if card.get("schema_version") != PHENOMENON_CARD_SCHEMA_VERSION:
            raise HypothesisDependencyError(
                f"phenomenon cards[{index}] uses an unsupported schema"
            )
        phenomenon_id = required_text(
            card.get("phenomenon_id"), f"cards[{index}].phenomenon_id"
        )
        if phenomenon_id in seen_ids:
            raise HypothesisDependencyError(
                f"duplicate phenomenon_id: {phenomenon_id}"
            )
        seen_ids.add(phenomenon_id)
        observables = card.get("observables")
        if not isinstance(observables, list) or not observables:
            raise HypothesisDependencyError(
                f"phenomenon {phenomenon_id} has no observables"
            )
        for observable_id in observables:
            if not isinstance(observable_id, str):
                raise HypothesisDependencyError(
                    f"phenomenon {phenomenon_id} observable ids must be strings"
                )
            if observable_id not in resolved.observables:
                raise HypothesisDependencyError(
                    f"phenomenon {phenomenon_id} references unknown observable "
                    f"{observable_id}"
                )
        cards.append(card)
    quality_flags = {
        str(flag)
        for flag in manifest.quality_flags
    }
    for card in cards:
        quality_flags.update(
            str(flag)
            for flag in card.get("quality_flags", [])
            if isinstance(flag, str)
        )
    return PhenomenonSource(
        cards=tuple(sorted(cards, key=lambda card: str(card["phenomenon_id"]))),
        registry=registry,
        registry_manifest=manifest,
        ref=resolved.registry_ref,
        quality_flags=tuple(sorted(quality_flags)),
    )


def _outcomes_for(
    resolved: ResolvedHypothesisConfig,
    generator: str,
) -> tuple[OutcomeSpec, ...]:
    return tuple(
        outcome
        for outcome in sorted(
            resolved.outcomes.values(), key=lambda row: row.outcome_id
        )
        if generator in outcome.generator_ids
    )


def _generator_applicable(
    generator: str,
    card: Mapping[str, Any],
) -> bool:
    kind = str(card.get("kind", ""))
    observables = tuple(str(item) for item in card.get("observables", ()))
    if generator == "G1":
        return kind in {"tail_anomaly", "residual_structure"}
    if generator == "G2":
        return kind == "conditional_contrast" or len(observables) >= 2
    if generator == "G3":
        return kind == "residual_structure"
    if generator == "G4":
        return bool(card.get("when", {}).get("start")) and bool(
            card.get("when", {}).get("end")
        )
    if generator == "G5":
        return kind == "conditional_contrast" or bool(
            card.get("provenance", {}).get("regime_refs")
        )
    if generator == "G6":
        return kind in {"conditional_contrast", "residual_structure"}
    return False


def _question(generator: str, card: Mapping[str, Any], outcome: OutcomeSpec) -> str:
    observables = [str(item) for item in card["observables"]]
    primary = observables[0]
    second = observables[1] if len(observables) > 1 else "the configured condition"
    target = outcome.target_ref
    if generator == "G1":
        return (
            f"After {primary} enters its observed tail, does {target} differ "
            "from matched non-tail observations?"
        )
    if generator == "G2":
        return (
            f"Does the joint state of {primary} and {second} explain {target} "
            "beyond either observable alone?"
        )
    if generator == "G3":
        return (
            f"Does {primary} retain structure after train-fitted common movement "
            f"is removed, and does that residual relate to {target}?"
        )
    if generator == "G4":
        return (
            f"Is the observed {card.get('kind')} pattern localized to the recorded "
            "time scale rather than neighboring scales?"
        )
    if generator == "G5":
        return (
            f"Does {second} or the configured regime modify the relation between "
            f"{primary} and {target}?"
        )
    return (
        f"Is the relation between {primary} and {target} better represented by a "
        "threshold or piecewise form than by a linear baseline?"
    )


_GENERATOR_DETAILS: dict[str, dict[str, Any]] = {
    "G1": {
        "mechanism": "rarity_conditioned_response",
        "alternative": "sample_selection_or_tail_definition_artifact",
        "falsifiers": [
            "effect_disappears_in_matched_random_event_controls",
            "tail_effect_not_robust_to_adjacent_threshold",
        ],
        "measure": "tail_conditioned_distribution_difference",
    },
    "G2": {
        "mechanism": "sparse_joint_interaction",
        "alternative": "additive_single_variable_or_condition_matching_confound",
        "falsifiers": [
            "interaction_gain_disappears_after_single_variable_baseline",
            "interaction_fails_condition_matched_controls",
            "interaction_fails_multiple_testing_correction",
        ],
        "measure": "incremental_joint_explanatory_effect",
    },
    "G3": {
        "mechanism": "structured_residual_after_projection",
        "alternative": "unprojected_common_factor_or_train_fit_leakage",
        "falsifiers": [
            "residual_not_better_than_unprojected_baseline",
            "projection_requires_holdout_or_late_fit",
        ],
        "measure": "residual_effect_over_unprojected_baseline",
    },
    "G4": {
        "mechanism": "local_multiscale_persistence",
        "alternative": "window_selection_or_short_sample_artifact",
        "falsifiers": [
            "scale_peak_not_reproduced_in_adjacent_windows",
            "fails_window_multiplicity_correction",
        ],
        "measure": "scale_localized_effect_difference",
    },
    "G5": {
        "mechanism": "condition_moderated_relation",
        "alternative": "activity_volatility_or_session_confound",
        "falsifiers": [
            "condition_effect_disappears_after_activity_volatility_controls",
            "direction_not_stable_across_subgroups",
        ],
        "measure": "conditional_effect_difference",
    },
    "G6": {
        "mechanism": "threshold_or_piecewise_relation",
        "alternative": "linear_relation_or_complexity_overfit",
        "falsifiers": [
            "nonlinear_model_not_better_than_linear_or_piecewise_baseline",
            "complexity_penalized_model_is_not_selected",
        ],
        "measure": "complexity_penalized_out_of_sample_improvement",
    },
}


def _semantic_candidate(
    *,
    generator: str,
    card: Mapping[str, Any],
    outcome: OutcomeSpec,
    resolved: ResolvedHypothesisConfig,
) -> dict[str, Any]:
    details = _GENERATOR_DETAILS[generator]
    observable_ids = tuple(sorted(str(item) for item in card["observables"]))
    controls = tuple(
        sorted(resolved.controls.values(), key=lambda item: item.control_id)[:3]
    )
    feature_refs = tuple(
        sorted(
            resolved.observables[item].ref for item in observable_ids
            if resolved.observables[item].role == "feature"
        )
    )
    event_refs = tuple(
        sorted(
            resolved.observables[item].ref for item in observable_ids
            if resolved.observables[item].role == "event"
        )
    )
    condition_ids = tuple(
        item for item in observable_ids
        if resolved.observables[item].role == "regime"
    )
    condition_refs = tuple(
        sorted(
            resolved.observables[item].ref for item in condition_ids
        )
    )
    falsifiers = tuple(
        {
            "falsifier_id": value,
            "statement": value.replace("_", " "),
        }
        for value in details["falsifiers"]
    )
    competing = (
        {
            "explanation_id": details["mechanism"],
            "statement": details["mechanism"].replace("_", " "),
            "mechanism_speculative": True,
        },
        {
            "explanation_id": details["alternative"],
            "statement": details["alternative"].replace("_", " "),
            "mechanism_speculative": False,
        },
    )
    semantic_core = {
        "generator": generator,
        "observable_ids": list(observable_ids),
        "feature_refs": list(feature_refs),
        "event_refs": list(event_refs),
        "condition_refs": list(condition_refs),
        "outcome": {
            "outcome_id": outcome.outcome_id,
            "target_ref": outcome.target_ref,
            "horizons": list(outcome.horizons),
            "direction": outcome.direction,
        },
        "controls": [
            {"control_id": control.control_id, "ref": control.ref}
            for control in controls
        ],
        "falsifiers": list(falsifiers),
        "competing_explanations": list(competing),
        "question": _question(generator, card, outcome),
    }
    return semantic_core


def _semantic_key(semantic: Mapping[str, Any]) -> str:
    return canonical_hash(semantic)


def _hypothesis_id(
    *,
    semantic: Mapping[str, Any],
    source_phenomenon_ids: Sequence[str],
    discovery_dataset_id: str,
    search_family_id: str,
) -> str:
    digest = canonical_hash({
        "schema_version": CARD_SCHEMA_VERSION,
        "semantic": dict(semantic),
        "source_phenomenon_ids": sorted(source_phenomenon_ids),
        "discovery_dataset_id": discovery_dataset_id,
        "search_family_id": search_family_id,
    }).removeprefix("sha256:")
    return f"H-{digest[:12]}"


def _proposal_row(
    attempt: _Attempt,
    *,
    index: int,
) -> dict[str, Any]:
    digest = canonical_hash({
        "generator": attempt.generator,
        "phenomenon_id": attempt.phenomenon["phenomenon_id"],
        "outcome_id": attempt.outcome.outcome_id,
        "ordinal": attempt.ordinal,
    }).removeprefix("sha256:")
    return {
        "proposal_id": f"proposal_{digest[:32]}",
        "ordinal": index,
        "generator": attempt.generator,
        "source_phenomenon_id": str(attempt.phenomenon["phenomenon_id"]),
        "outcome_id": attempt.outcome.outcome_id,
        "status": attempt.status,
        "reason_code": attempt.reason_code,
        "reason": attempt.reason,
        "hypothesis_id": attempt.final_hypothesis_id,
        "details_json": canonical_json({
            "phenomenon_kind": attempt.phenomenon.get("kind"),
            "priority": attempt.priority,
            "search_family_id": attempt.semantic.get("search_family_id"),
        }),
    }


def generate_hypotheses(
    resolved: ResolvedHypothesisConfig,
    cards: Sequence[Mapping[str, Any]],
    *,
    source_quality_flags: Sequence[str] = (),
    proposed_at: datetime | str | None = None,
) -> GenerationResult:
    """Generate six families of deterministic, falsifiable candidate Cards."""
    proposal_time = (
        iso_time(proposed_at, "proposed_at")
        if proposed_at is not None
        else iso_time(
            resolved.config.get("proposed_at")
            or "2000-01-01T00:00:00Z",
            "proposed_at",
        )
    )
    generators = tuple(resolved.config["generators"])
    budget = resolved.config["resource_budget"]
    attempts: list[_Attempt] = []
    per_phenomenon_count: dict[str, int] = defaultdict(int)
    ordinal = 0
    for card in sorted(cards, key=lambda item: str(item["phenomenon_id"])):
        phenomenon_id = str(card["phenomenon_id"])
        for generator in generators:
            for outcome in _outcomes_for(resolved, generator):
                attempt = _Attempt(
                    ordinal=ordinal,
                    generator=generator,
                    phenomenon=card,
                    outcome=outcome,
                    semantic={},
                    priority=0,
                )
                ordinal += 1
                if not _generator_applicable(generator, card):
                    attempt.status = "SKIPPED"
                    attempt.reason_code = "GENERATOR_NOT_APPLICABLE"
                    attempt.reason = (
                        f"{generator} is not applicable to phenomenon kind "
                        f"{card.get('kind')}"
                    )
                    attempts.append(attempt)
                    continue
                if (
                    per_phenomenon_count[phenomenon_id]
                    >= budget["max_candidates_per_phenomenon"]
                ):
                    attempt.status = "SKIPPED"
                    attempt.reason_code = "PHENOMENON_BUDGET_EXCEEDED"
                    attempt.reason = "per-phenomenon candidate budget exhausted"
                    attempts.append(attempt)
                    continue
                if len([
                    item for item in attempts if item.status == "CANDIDATE"
                ]) >= budget["max_total_candidates"]:
                    attempt.status = "SKIPPED"
                    attempt.reason_code = "TOTAL_BUDGET_EXCEEDED"
                    attempt.reason = "total candidate budget exhausted"
                    attempts.append(attempt)
                    continue
                per_phenomenon_count[phenomenon_id] += 1
                semantic = _semantic_candidate(
                    generator=generator,
                    card=card,
                    outcome=outcome,
                    resolved=resolved,
                )
                score = int(card.get("score", {}).get("value", 0))
                controls = len(semantic["controls"])
                attempt.semantic = semantic
                attempt.priority = score + controls
                attempts.append(attempt)

    grouped: dict[str, list[_Attempt]] = defaultdict(list)
    for attempt in attempts:
        if attempt.status == "CANDIDATE":
            grouped[_semantic_key(attempt.semantic)].append(attempt)
    ranked_groups = sorted(
        grouped.items(),
        key=lambda item: (
            -max(attempt.priority for attempt in item[1]),
            item[0],
        ),
    )
    accepted_groups = ranked_groups[: int(budget["max_hypotheses"])]
    accepted_keys = {key for key, _ in accepted_groups}
    for key, group in grouped.items():
        group.sort(key=lambda item: (
            str(item.phenomenon["phenomenon_id"]), item.generator,
            item.outcome.outcome_id,
        ))
        if key not in accepted_keys:
            for attempt in group:
                attempt.status = "SKIPPED"
                attempt.reason_code = "HYPOTHESIS_BUDGET_EXCEEDED"
                attempt.reason = "hypothesis budget exhausted after deterministic ranking"

    generated_cards: list[dict[str, Any]] = []
    evidence_rows: list[dict[str, Any]] = []
    card_by_id: dict[str, Mapping[str, Any]] = {
        str(card["phenomenon_id"]): card for card in cards
    }
    for semantic_key, group in accepted_groups:
        source_ids = sorted({
            str(attempt.phenomenon["phenomenon_id"]) for attempt in group
        })
        semantic = group[0].semantic
        hypothesis_id = _hypothesis_id(
            semantic=semantic,
            source_phenomenon_ids=source_ids,
            discovery_dataset_id=resolved.config["discovery_dataset_id"],
            search_family_id=resolved.config["search_family_id"],
        )
        group.sort(key=lambda item: (
            str(item.phenomenon["phenomenon_id"]), item.generator,
            item.outcome.outcome_id,
        ))
        for index, attempt in enumerate(group):
            attempt.final_hypothesis_id = hypothesis_id
            attempt.status = "ACCEPTED" if index == 0 else "MERGED"
            attempt.reason_code = (
                None if index == 0 else "EQUIVALENT_HYPOTHESIS_DEDUPLICATED"
            )
            attempt.reason = (
                None if index == 0 else "merged into an equivalent hypothesis"
            )
        for phenomenon_id in source_ids:
            card = card_by_id[phenomenon_id]
            evidence_rows.append({
                "evidence_id": "hyp_evidence_" + canonical_hash({
                    "hypothesis_id": hypothesis_id,
                    "role": "source_phenomenon",
                    "source_id": phenomenon_id,
                }).removeprefix("sha256:")[:32],
                "hypothesis_id": hypothesis_id,
                "evidence_role": "source_phenomenon",
                "source_id": phenomenon_id,
                "source_ref": resolved.registry_ref.artifact_id,
                "source_artifact_id": resolved.registry_ref.artifact_id,
                "source_content_hash": resolved.registry_ref.content_hash,
                "details_json": canonical_json({
                    "kind": card.get("kind"),
                    "status": card.get("status"),
                    "quality_flags": card.get("quality_flags", []),
                    "provenance": card.get("provenance", {}),
                    "semantic_key": semantic_key,
                }),
            })
        flags = set(source_quality_flags)
        for phenomenon_id in source_ids:
            flags.update(
                str(flag)
                for flag in card_by_id[phenomenon_id].get("quality_flags", [])
                if isinstance(flag, str)
            )
        generated_cards.append({
            "schema_version": CARD_SCHEMA_VERSION,
            "hypothesis_id": hypothesis_id,
            "hypothesis_version": "1",
            "generator": str(semantic["generator"]),
            "question": semantic["question"],
            "source_phenomenon_ids": source_ids,
            "observables": {
                "observable_ids": semantic["observable_ids"],
                "feature_refs": semantic["feature_refs"],
                "event_refs": semantic["event_refs"],
                "condition_refs": semantic["condition_refs"],
            },
            "outcome": semantic["outcome"],
            "effect": {
                "measure": _GENERATOR_DETAILS[
                    str(semantic["generator"])
                ]["measure"],
                "sample_unit": "independent_trading_day",
                "minimum_sample_size": resolved.config["minimum_sample_size"],
            },
            "competing_explanations": semantic["competing_explanations"],
            "controls": semantic["controls"],
            "falsifiers": semantic["falsifiers"],
            "status": "proposed",
            "mechanism_speculative": True,
            "provenance": {
                "source_registry_artifact_id": resolved.registry_ref.artifact_id,
                "source_registry_content_hash": resolved.registry_ref.content_hash,
                "split_id": resolved.config["split_ref"]["split_id"],
                "generated_by": "rule_based",
                "llm_used": False,
            },
            "search": {
                "discovery_dataset_id": resolved.config["discovery_dataset_id"],
                "search_family_id": resolved.config["search_family_id"],
                "seed": resolved.config["seed"],
                "registered_before_test": True,
                "generator": semantic["generator"],
            },
            "proposed_at": time_text(proposal_time),
            "quality_flags": sorted(flags),
        })

    generated_cards.sort(key=lambda card: card["hypothesis_id"])
    proposal_log = [
        _proposal_row(attempt, index=index)
        for index, attempt in enumerate(attempts)
    ]
    quality = {
        "schema_version": HYPOTHESIS_QUALITY_SCHEMA_VERSION,
        "source_phenomena": len(cards),
        "counts": {
            "attempts": len(attempts),
            "candidates": len(grouped),
            "accepted_candidates": sum(
                attempt.status in {"ACCEPTED", "MERGED"} for attempt in attempts
            ),
            "hypotheses": len(generated_cards),
            "accepted": sum(attempt.status == "ACCEPTED" for attempt in attempts),
            "merged": sum(attempt.status == "MERGED" for attempt in attempts),
            "skipped": sum(attempt.status == "SKIPPED" for attempt in attempts),
        },
        "generators": {
            generator: {
                "attempts": sum(
                    attempt.generator == generator for attempt in attempts
                ),
                "hypotheses": sum(
                    card["generator"] == generator for card in generated_cards
                ),
            }
            for generator in GENERATOR_IDS
        },
        "reason": (
            None
            if generated_cards
            else "NO_HYPOTHESIS_GENERATED"
        ),
        "search_policy": {
            "rule_based": True,
            "llm_used": False,
            "future_outcomes_used": False,
            "empirical_significance_computed": False,
            "direction_frozen_as": "two_sided",
            "ranking": "support_controls_and_generator_not_language_fluency",
        },
        "quality_flags": sorted({
            str(flag)
            for card in generated_cards
            for flag in card["quality_flags"]
        }),
    }
    return GenerationResult(
        cards=tuple(generated_cards),
        evidence_rows=tuple(evidence_rows),
        proposal_log=tuple(proposal_log),
        quality=quality,
    )


def _json_validator(expected_schema: str):
    def validate(path: Path) -> None:
        try:
            value = json.loads(path.read_text(encoding="utf-8"))
        except (OSError, json.JSONDecodeError) as exc:
            raise ArtifactValidationError(f"invalid hypothesis JSON: {exc}") from exc
        if not isinstance(value, dict) or value.get("schema_version") != expected_schema:
            raise ArtifactValidationError(
                f"hypothesis JSON must use schema {expected_schema}"
            )

    return validate


def _parquet_validator(schema: pa.Schema):
    def validate(path: Path) -> None:
        try:
            actual = pq.read_schema(path)
        except Exception as exc:
            raise ArtifactValidationError(
                f"cannot read hypothesis Parquet: {exc}"
            ) from exc
        if not actual.equals(schema, check_metadata=False):
            raise ArtifactValidationError(
                "hypothesis Parquet schema does not match its contract"
            )

    return validate


def _store(root: Path) -> ArtifactStore:
    store = ArtifactStore(root)
    store.register_validator(
        "hypothesis_registry",
        HYPOTHESIS_REGISTRY_SCHEMA_VERSION,
        _json_validator(HYPOTHESIS_REGISTRY_SCHEMA_VERSION),
    )
    store.register_validator(
        "hypothesis_evidence_table",
        HYPOTHESIS_EVIDENCE_SCHEMA_VERSION,
        _parquet_validator(HYPOTHESIS_EVIDENCE_SCHEMA),
    )
    store.register_validator(
        "hypothesis_proposal_log_table",
        HYPOTHESIS_PROPOSAL_LOG_SCHEMA_VERSION,
        _parquet_validator(HYPOTHESIS_PROPOSAL_LOG_SCHEMA),
    )
    store.register_validator(
        "hypothesis_quality_report",
        HYPOTHESIS_QUALITY_SCHEMA_VERSION,
        _json_validator(HYPOTHESIS_QUALITY_SCHEMA_VERSION),
    )
    store.register_validator(
        "hypothesis_manifest",
        HYPOTHESIS_MANIFEST_SCHEMA_VERSION,
        _json_validator(HYPOTHESIS_MANIFEST_SCHEMA_VERSION),
    )
    return store


def _existing_bundle(
    *,
    store: ArtifactStore,
    run_id: str,
    stage_run_id: str,
) -> dict[str, Any] | None:
    root = store.root / "runs" / run_id / "stages" / stage_run_id / "artifacts"
    aliases = ("registry", "evidence", "proposal_log", "quality", "manifest")
    if not all((root / alias / "manifest.json").is_file() for alias in aliases):
        return None
    refs: dict[str, ArtifactRef] = {}
    try:
        for alias in aliases:
            manifest = ArtifactManifest.from_dict(
                json.loads((root / alias / "manifest.json").read_text(encoding="utf-8"))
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
    registry = json.loads(artifact_path(refs["registry"].uri).read_text(encoding="utf-8"))
    quality = json.loads(artifact_path(refs["quality"].uri).read_text(encoding="utf-8"))
    return {
        "schema_version": "hypothesis_run_result_v1",
        "status": "COMPLETE",
        "cached": True,
        "run_id": run_id,
        "stage_run_id": stage_run_id,
        "registry": registry,
        "quality": quality,
        "artifacts": {alias: ref.to_dict() for alias, ref in refs.items()},
    }


def write_hypothesis_bundle(
    document: Mapping[str, Any],
    *,
    root: Path | str,
    code_revision: str | None = None,
    fault_hook=None,
) -> dict[str, Any]:
    """Generate and atomically publish a schema-complete hypothesis bundle."""
    code_revision = code_revision or _runtime_code_revision()
    resolved = resolve_hypothesis_config(document)
    source = load_phenomenon_source(resolved)
    proposed_at = resolved.config.get("proposed_at")
    if proposed_at is None:
        proposed_at = source.registry_manifest.created_at
    generated = generate_hypotheses(
        resolved,
        source.cards,
        source_quality_flags=source.quality_flags,
        proposed_at=proposed_at,
    )
    input_hashes = {
        resolved.registry_ref.artifact_id: resolved.registry_ref.content_hash,
    }
    card_ids = sorted(str(card["phenomenon_id"]) for card in source.cards)
    run_seed = canonical_hash({
        "config_hash": resolved.config_hash,
        "input_hashes": input_hashes,
        "source_card_ids": card_ids,
        "code_revision": code_revision,
    }).removeprefix("sha256:")
    run_id = f"run_hypothesis_{run_seed[:32]}"
    stage_run_id = f"stage_hypothesis_{run_seed[:32]}"
    store = _store(Path(root))
    existing = _existing_bundle(
        store=store,
        run_id=run_id,
        stage_run_id=stage_run_id,
    )
    if existing is not None:
        return existing
    registry = {
        "schema_version": HYPOTHESIS_REGISTRY_SCHEMA_VERSION,
        "run_identity_hash": canonical_hash({
            "config_hash": resolved.config_hash,
            "input_hashes": input_hashes,
            "source_card_ids": card_ids,
            "code_revision": code_revision,
        }),
        "split_id": resolved.config["split_ref"]["split_id"],
        "discovery_dataset_id": resolved.config["discovery_dataset_id"],
        "search_family_id": resolved.config["search_family_id"],
        "source_phenomenon_registry_ref": resolved.registry_ref.to_dict(),
        "cards": list(generated.cards),
        "proposal_log": list(generated.proposal_log),
        "notice": (
            "All cards are proposed, unexecuted and mechanism_speculative where "
            "stated. No empirical significance, Sharpe or predictive claim is made."
        ),
    }
    evidence_table = (
        pa.Table.from_pylist(
            list(generated.evidence_rows),
            schema=HYPOTHESIS_EVIDENCE_SCHEMA,
        )
        if generated.evidence_rows
        else empty_hypothesis_evidence()
    )
    proposal_table = (
        pa.Table.from_pylist(
            list(generated.proposal_log),
            schema=HYPOTHESIS_PROPOSAL_LOG_SCHEMA,
        )
        if generated.proposal_log
        else empty_hypothesis_proposal_log()
    )
    context = RunContext(
        run_id=run_id,
        config_hash=resolved.config_hash,
        split_id=resolved.config["split_ref"]["split_id"],
        data_snapshot_id=canonical_hash(input_hashes),
        as_of_cutoff=source.registry_manifest.time_max,
        artifact_store=store,
        artifact_transaction=None,
        rng_seed=resolved.config["seed"],
        logger=SimpleNamespace(emit=lambda *args, **kwargs: None),
        resource_budget=ResourceBudget(),
        config=resolved.config,
        stage_config=resolved.config,
        stage_run_id=stage_run_id,
        stage_name="hypothesis_generation",
        partition_keys={
            "discovery_dataset_id": resolved.config["discovery_dataset_id"],
            "search_family_id": resolved.config["search_family_id"],
        },
        code_revision=code_revision,
    )
    transaction = store.begin(
        context,
        "hypothesis_generation",
        "hypothesis_generation_v1",
        canonical_hash({
            "config_hash": resolved.config_hash,
            "input_hashes": input_hashes,
        }),
        {resolved.registry_ref.artifact_id: resolved.registry_ref},
        publication_id=stage_run_id,
    )
    try:
        registry_ref = transaction.write_json(
            "registry",
            registry,
            artifact_type="hypothesis_registry",
            schema_version=HYPOTHESIS_REGISTRY_SCHEMA_VERSION,
            row_count=len(generated.cards),
            time_min=source.registry_manifest.time_min,
            time_max=source.registry_manifest.time_max,
            quality_flags=list(generated.quality["quality_flags"]),
        )
        evidence_path = transaction.reserve_output(
            "evidence",
            artifact_type="hypothesis_evidence_table",
            schema_version=HYPOTHESIS_EVIDENCE_SCHEMA_VERSION,
            row_count=len(generated.evidence_rows),
            time_min=source.registry_manifest.time_min,
            time_max=source.registry_manifest.time_max,
            quality_flags=list(generated.quality["quality_flags"]),
        )
        pq.write_table(evidence_table, evidence_path, compression="zstd")
        evidence_ref = transaction.register_output("evidence")
        proposal_path = transaction.reserve_output(
            "proposal_log",
            artifact_type="hypothesis_proposal_log_table",
            schema_version=HYPOTHESIS_PROPOSAL_LOG_SCHEMA_VERSION,
            row_count=len(generated.proposal_log),
            quality_flags=list(generated.quality["quality_flags"]),
        )
        pq.write_table(proposal_table, proposal_path, compression="zstd")
        proposal_ref = transaction.register_output("proposal_log")
        quality_ref = transaction.write_json(
            "quality",
            generated.quality,
            artifact_type="hypothesis_quality_report",
            schema_version=HYPOTHESIS_QUALITY_SCHEMA_VERSION,
            row_count=len(generated.cards),
            quality_flags=list(generated.quality["quality_flags"]),
        )
        if fault_hook is not None:
            fault_hook("after_core_outputs", {"run_id": run_id})
        final_refs = {
            "registry": transaction.final_ref(registry_ref),
            "evidence": transaction.final_ref(evidence_ref),
            "proposal_log": transaction.final_ref(proposal_ref),
            "quality": transaction.final_ref(quality_ref),
        }
        manifest = {
            "schema_version": HYPOTHESIS_MANIFEST_SCHEMA_VERSION,
            "engine": "hypothesis_generation",
            "engine_version": "hypothesis_generation_v1",
            "run_id": run_id,
            "stage_run_id": stage_run_id,
            "config": resolved.config,
            "config_hash": resolved.config_hash,
            "input_hashes": input_hashes,
            "source_phenomenon_registry_ref": resolved.registry_ref.to_dict(),
            "code_revision": code_revision,
            "cards": len(generated.cards),
            "proposal_attempts": len(generated.proposal_log),
            "evidence_rows": len(generated.evidence_rows),
            "future_outcomes_used": False,
            "llm_used": False,
            "empirical_evaluation_executed": False,
            "artifacts": {
                alias: ref.to_dict() for alias, ref in final_refs.items()
            },
            "quality_reason": generated.quality["reason"],
        }
        manifest_ref = transaction.write_json(
            "manifest",
            manifest,
            artifact_type="hypothesis_manifest",
            schema_version=HYPOTHESIS_MANIFEST_SCHEMA_VERSION,
            row_count=1,
            quality_flags=list(generated.quality["quality_flags"]),
        )
        transaction.prepare(
            StageResult(
                artifacts={
                    "registry": registry_ref,
                    "evidence": evidence_ref,
                    "proposal_log": proposal_ref,
                    "quality": quality_ref,
                    "manifest": manifest_ref,
                },
                metrics={
                    "hypotheses": len(generated.cards),
                    "proposal_attempts": len(generated.proposal_log),
                    "evidence_rows": len(generated.evidence_rows),
                },
            ),
            code_revision,
        )
        published = transaction.publish()
        return {
            "schema_version": "hypothesis_run_result_v1",
            "status": "COMPLETE",
            "run_id": run_id,
            "stage_run_id": stage_run_id,
            "registry": registry,
            "quality": generated.quality,
            "artifacts": {
                alias: ref.to_dict() for alias, ref in published.items()
            },
        }
    except Exception:
        transaction.abort()
        raise


def main(argv: Sequence[str] | None = None) -> int:
    parser = argparse.ArgumentParser(
        description="Generate falsifiable hypotheses from a phenomenon registry."
    )
    parser.add_argument("--config", required=True, type=Path)
    parser.add_argument("--artifacts-root", required=True, type=Path)
    parser.add_argument("--code-revision", default=None)
    args = parser.parse_args(argv)
    document = json.loads(args.config.read_text(encoding="utf-8"))
    result = write_hypothesis_bundle(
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
        "quality_reason": result["quality"]["reason"],
        "artifacts": result["artifacts"],
    }))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
