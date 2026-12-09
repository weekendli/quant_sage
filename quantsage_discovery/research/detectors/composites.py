"""Strict composite-event contracts and a deterministic pure state machine.

This module deliberately does not read FeatureResult or detector Parquet data.
The runtime adapter supplies causally selected observations; this layer owns
rule compilation, three-valued predicates, confirmation, episodes and stable
logical identities.
"""

from __future__ import annotations

import hashlib
import json
import math
import re
from collections.abc import Mapping, Sequence
from dataclasses import dataclass, field, is_dataclass
from datetime import UTC, datetime, timedelta
from enum import StrEnum
from pathlib import Path
from typing import Any

from quantsage_discovery.core.artifacts import hash_path
from quantsage_discovery.core.utils import canonical_json

from .common import (
    DetectorConfigError,
    iso_time,
    local_file_path,
    normalize_duration,
    normalize_scope,
    required_text,
    strict_bool,
    strict_int,
    time_text,
)
from .composite_schemas import COMPOSITE_CHECKPOINT_SCHEMA_VERSION

COMPOSITE_SCHEMA_VERSION = "composite_engine_v1"
COMPOSITE_IDENTITY_SCHEMA_VERSION = "composite_identity_v1"
COMPOSITE_STATE_SCHEMA_VERSION = "composite_processor_state_v1"
RULE_VERSION = "2.0.0-uncalibrated"
RULE_TYPES = (
    "directional_pressure",
    "liquidity_contraction",
    "price_impact",
    "pressure_price_divergence_proxy",
    "visible_liquidity_recovery_proxy",
    "activity_change",
    "cross_scale_divergence",
)
PROFILES = {"holding_1h": timedelta(seconds=10), "fast": timedelta(seconds=1)}
_HASH_RE = re.compile(r"^sha256:[0-9a-f]{64}$")
_REF_FIELDS = {"uri", "content_hash"}


class CompositeConfigError(DetectorConfigError):
    """A composite config, rule, precondition, or checkpoint is invalid."""

    code = "COMPOSITE_INVALID_CONFIG"
    retryable = False


class CompositeCheckpointError(CompositeConfigError):
    code = "COMPOSITE_CHECKPOINT_IDENTITY_MISMATCH"


class Truth(StrEnum):
    TRUE = "TRUE"
    FALSE = "FALSE"
    UNAVAILABLE = "UNAVAILABLE"


def canonical_hash(value: Any) -> str:
    return "sha256:" + hashlib.sha256(canonical_json(value).encode("utf-8")).hexdigest()


def _strict_object(
    value: Any,
    *,
    path: str,
    required: set[str],
    optional: set[str] | None = None,
) -> dict[str, Any]:
    optional = optional or set()
    if not isinstance(value, Mapping):
        raise CompositeConfigError(f"{path} must be an object")
    if any(not isinstance(key, str) for key in value):
        raise CompositeConfigError(f"{path} keys must be strings")
    missing = required - set(value)
    unknown = set(value) - required - optional
    if missing:
        raise CompositeConfigError(
            f"{path} is missing fields: {', '.join(sorted(missing))}"
        )
    if unknown:
        raise CompositeConfigError(
            f"{path} has unknown fields: {', '.join(sorted(unknown))}"
        )
    return dict(value)


def _strict_text_list(value: Any, path: str, *, nonempty: bool = True) -> list[str]:
    if (
        not isinstance(value, list)
        or (nonempty and not value)
        or any(not isinstance(item, str) or not item.strip() or item != item.strip()
               for item in value)
    ):
        qualifier = "non-empty " if nonempty else ""
        raise CompositeConfigError(f"{path} must be a {qualifier}array of trimmed strings")
    if len(set(value)) != len(value):
        raise CompositeConfigError(f"{path} must contain unique values")
    return list(value)


def _hash_ref(value: Any, path: str) -> dict[str, str]:
    ref = _strict_object(
        value, path=path, required=_REF_FIELDS, optional={"split_id"},
    )
    uri = required_text(ref["uri"], f"{path}.uri")
    digest = required_text(ref["content_hash"], f"{path}.content_hash")
    if _HASH_RE.fullmatch(digest) is None:
        raise CompositeConfigError(f"{path}.content_hash must be sha256:<64 hex>")
    normalized = {"uri": uri, "content_hash": digest}
    if "split_id" in ref:
        normalized["split_id"] = required_text(ref["split_id"], f"{path}.split_id")
    return normalized


def _verify_local_ref(ref: Mapping[str, Any], path: str) -> tuple[Path, dict[str, Any]]:
    target = local_file_path(ref["uri"], f"{path}.uri")
    if not target.is_file():
        raise CompositeConfigError(f"{path} artifact is missing: {target}")
    actual = hash_path(target)
    if actual != ref["content_hash"]:
        raise CompositeConfigError(
            f"{path} content hash changed: expected {ref['content_hash']}, found {actual}"
        )
    try:
        document = json.loads(target.read_text(encoding="utf-8"))
    except (OSError, json.JSONDecodeError) as exc:
        raise CompositeConfigError(f"{path} is not valid JSON: {exc}") from exc
    if not isinstance(document, dict):
        raise CompositeConfigError(f"{path} must contain a JSON object")
    return target, document


@dataclass(frozen=True)
class ResolvedCompositeConfig:
    config: dict[str, Any]
    resolved_rules: dict[str, Any]
    rules_document: dict[str, Any]
    confirmation_document: dict[str, Any]
    rules_hash: str
    confirmation_hash: str
    config_hash: str

    def __getitem__(self, key: str) -> Any:
        return self.config[key]

    def get(self, key: str, default: Any = None) -> Any:
        return self.config.get(key, default)


@dataclass(frozen=True)
class CompiledRule:
    rule_type: str
    profile: str
    grid: timedelta
    end_persistence: timedelta
    minimum_valid_grids: int
    required_inputs: tuple[str, ...]
    optional_context: tuple[str, ...]
    confirmation: timedelta
    coincidence_window: timedelta | None = None
    maximum_parent_age: timedelta | None = None
    maximum_wait: timedelta | None = None
    evidence_groups: Mapping[str, tuple[tuple[str, str], ...]] = field(
        default_factory=dict
    )
    thresholds: Mapping[str, Any] = field(default_factory=dict)
    subtypes: tuple[str, ...] = ("primary",)


@dataclass(frozen=True)
class CompiledRules:
    rule_version: str
    profile: str
    grid: timedelta
    end_persistence: timedelta
    minimum_valid_grids: int
    enabled_rule_types: tuple[str, ...]
    rules: Mapping[str, CompiledRule]
    rules_hash: str
    uniform_confidence: None = None

    @property
    def required_inputs(self) -> tuple[str, ...]:
        return tuple(sorted({
            item
            for rule in self.rules.values()
            for item in rule.required_inputs
        }))

    @property
    def optional_context(self) -> tuple[str, ...]:
        return tuple(sorted({
            item
            for rule in self.rules.values()
            for item in rule.optional_context
        }))

    @property
    def base_inputs(self) -> tuple[str, ...]:
        dependencies = {
            "liquidity_contraction": {
                "depth_level_now", "coverage_stress", "size_cost", "spread_now",
            },
            "visible_liquidity_recovery_proxy": {
                "depth_level_now", "coverage_stress", "size_cost", "spread_now",
            },
            "activity_change": {"quote_interval_now"},
            "price_impact": {"price_move_fast"},
        }
        return tuple(sorted({
            item
            for rule_type in self.enabled_rule_types
            for item in dependencies.get(rule_type, set())
        }))


def _read_rule_duration(rule: Mapping[str, Any], profile: str, path: str) -> timedelta:
    confirmation = rule.get("confirmation")
    if not isinstance(confirmation, Mapping) or profile not in confirmation:
        raise CompositeConfigError(f"{path}.confirmation.{profile} is missing")
    value = confirmation[profile]
    if value == "0s":
        return timedelta(0)
    return normalize_duration(value, f"{path}.confirmation.{profile}")


def _duration_map(
    value: Any,
    path: str,
    *,
    profiles: Sequence[str] = ("fast", "holding_1h"),
) -> dict[str, timedelta]:
    if not isinstance(value, Mapping) or set(value) != set(profiles):
        raise CompositeConfigError(f"{path} must contain exactly {sorted(profiles)}")
    return {
        profile: normalize_duration(value[profile], f"{path}.{profile}")
        for profile in profiles
    }


def _extract_number(pattern: str, text: str, path: str) -> float:
    match = re.fullmatch(pattern, text)
    if match is None:
        raise CompositeConfigError(f"{path} is not in the supported compiled form: {text!r}")
    return float(match.group("value"))


def _extract_abs_thresholds(text: str, path: str) -> tuple[float, float]:
    numbers = re.findall(r"(?:abs\([^)]+\)|abs\s+either)\s*>=\s*([0-9]+(?:\.[0-9]+)?)", text)
    if not numbers:
        numbers = re.findall(r"abs\([^)]+\)\s*>=\s*([0-9]+(?:\.[0-9]+)?)", text)
    if not numbers:
        raise CompositeConfigError(f"{path} has no supported absolute thresholds: {text!r}")
    values = sorted({float(number) for number in numbers})
    if len(values) == 1:
        return values[0], values[0]
    return values[0], values[-1]


def _parse_named_profile_condition(
    condition: Mapping[str, Any],
    *,
    profile: str,
    path: str,
) -> tuple[str, float, str, float]:
    if profile not in condition or not isinstance(condition[profile], Mapping):
        raise CompositeConfigError(f"{path}.{profile} is missing")
    buy = condition[profile].get("buy")
    if not isinstance(buy, Mapping):
        raise CompositeConfigError(f"{path}.{profile}.buy is missing")
    primary = required_text(buy.get("primary"), f"{path}.{profile}.buy.primary")
    veto = required_text(
        buy.get("opposition_veto"), f"{path}.{profile}.buy.opposition_veto"
    )
    primary_match = re.fullmatch(
        r"(?P<item>[a-z0-9_]+)\s*>=\s*(?P<value>-?[0-9]+(?:\.[0-9]+)?)",
        primary,
    )
    veto_match = re.fullmatch(
        r"(?P<item>[a-z0-9_]+)\s*<=\s*(?P<value>-?[0-9]+(?:\.[0-9]+)?)",
        veto,
    )
    if primary_match is None or veto_match is None:
        raise CompositeConfigError(f"{path}.{profile}.buy is not in the supported form")
    return (
        primary_match.group("item"),
        float(primary_match.group("value")),
        veto_match.group("item"),
        float(veto_match.group("value")),
    )


def _parse_divergence_condition(
    condition: Mapping[str, Any],
    *,
    profile: str,
    path: str,
) -> tuple[str, float, str, str]:
    if profile not in condition or not isinstance(condition[profile], Mapping):
        raise CompositeConfigError(f"{path}.{profile} is missing")
    buy = required_text(condition[profile].get("buy"), f"{path}.{profile}.buy")
    match = re.fullmatch(
        r"(?P<primary>[a-z0-9_]+)\s*>=\s*(?P<threshold>-?[0-9]+(?:\.[0-9]+)?)"
        r"\s+AND\s+(?P<price>[a-z0-9_]+)\s*<=\s*0\s+ticks",
        buy,
    )
    if match is None:
        raise CompositeConfigError(f"{path}.{profile}.buy is not in the supported form")
    return (
        match.group("primary"),
        float(match.group("threshold")),
        match.group("price"),
        buy,
    )


def compile_confirmed_rules(
    rules_document: Mapping[str, Any],
    profile: str,
    enabled_rule_types: Sequence[str],
    *,
    rules_hash: str | None = None,
) -> CompiledRules:
    """Compile the confirmed rule JSON into closed, deterministic contracts."""
    if profile not in PROFILES:
        raise CompositeConfigError("profile must be holding_1h or fast")
    enabled = tuple(sorted(str(item) for item in enabled_rule_types))
    if not enabled or len(set(enabled)) != len(enabled):
        raise CompositeConfigError("enabled_rule_types must be non-empty and unique")
    unknown_enabled = set(enabled) - set(RULE_TYPES)
    if unknown_enabled:
        raise CompositeConfigError(
            f"unsupported enabled rule types: {sorted(unknown_enabled)}"
        )
    if rules_document.get("schema_version") != "treasury_composite_event_rules_v2":
        raise CompositeConfigError("unsupported composite rules schema_version")
    if rules_document.get("rule_version") != RULE_VERSION:
        raise CompositeConfigError(f"rule_version must be {RULE_VERSION}")
    profiles = rules_document.get("profiles")
    raw_rules = rules_document.get("rules")
    if not isinstance(profiles, Mapping) or profile not in profiles:
        raise CompositeConfigError("rules profile is missing")
    profile_document = profiles[profile]
    if not isinstance(profile_document, Mapping):
        raise CompositeConfigError("profile document must be an object")
    grid = normalize_duration(profile_document.get("grid"), f"profiles.{profile}.grid")
    end_persistence = normalize_duration(
        profile_document.get("default_end_persistence"),
        f"profiles.{profile}.default_end_persistence",
    )
    minimum_grids = strict_int(
        profile_document.get("minimum_valid_grids_for_nonzero_confirmation"),
        f"profiles.{profile}.minimum_valid_grids_for_nonzero_confirmation",
        minimum=1,
    )
    if not isinstance(raw_rules, list) or not raw_rules:
        raise CompositeConfigError("rules must be a non-empty array")
    by_type: dict[str, Mapping[str, Any]] = {}
    for index, rule in enumerate(raw_rules):
        if not isinstance(rule, Mapping):
            raise CompositeConfigError(f"rules[{index}] must be an object")
        rule_type = required_text(rule.get("type"), f"rules[{index}].type")
        if rule_type in by_type:
            raise CompositeConfigError(f"duplicate composite rule: {rule_type}")
        by_type[rule_type] = rule
    missing = set(enabled) - set(by_type)
    if missing:
        raise CompositeConfigError(f"enabled rules are missing: {sorted(missing)}")

    compiled: dict[str, CompiledRule] = {}
    for rule_type in enabled:
        rule = by_type[rule_type]
        path = f"rules.{rule_type}"
        required_inputs = tuple(_strict_text_list(
            rule.get("required_inputs"), f"{path}.required_inputs",
        ))
        optional_context = tuple(_strict_text_list(
            rule.get("optional_context", []), f"{path}.optional_context", nonempty=False,
        ))
        confirmation = _read_rule_duration(rule, profile, path)
        if rule_type != "price_impact" and confirmation <= timedelta(0):
            raise CompositeConfigError(
                f"{path}.confirmation must be positive for this rule"
            )
        subtypes = ("primary",)
        thresholds: dict[str, Any] = {}
        evidence_groups: dict[str, tuple[tuple[str, str], ...]] = {}
        coincidence = None
        max_parent_age = None
        maximum_wait = None

        if rule_type == "directional_pressure":
            primary, primary_threshold, veto, veto_threshold = (
                _parse_named_profile_condition(
                    rule.get("condition", {}), profile=profile, path=f"{path}.condition",
                )
            )
            thresholds = {
                "primary_item": primary,
                "primary_threshold": primary_threshold,
                "veto_item": veto,
                "veto_threshold": veto_threshold,
            }
        elif rule_type == "liquidity_contraction":
            groups = rule.get("evidence_groups")
            if not isinstance(groups, Mapping) or set(groups) != {"capacity", "cost"}:
                raise CompositeConfigError(f"{path}.evidence_groups must define capacity and cost")
            normalized_groups: dict[str, tuple[tuple[str, str], ...]] = {}
            for group_name, members in groups.items():
                members = _strict_text_list(
                    members, f"{path}.evidence_groups.{group_name}",
                )
                parsed = []
                for member in members:
                    if ":" not in member:
                        raise CompositeConfigError(
                            f"{path}.evidence_groups.{group_name} item must be item:direction"
                        )
                    item, direction = member.split(":", 1)
                    if direction not in {"lower", "upper"}:
                        raise CompositeConfigError(
                            f"{path}.evidence_groups.{group_name} direction is unsupported"
                        )
                    parsed.append((item, direction))
                normalized_groups[group_name] = tuple(parsed)
            evidence_groups = normalized_groups
            coincidence = _duration_map(
                rule.get("coincidence_window"), f"{path}.coincidence_window",
            )[profile]
            if strict_int(
                rule.get("minimum_evidence_groups"),
                f"{path}.minimum_evidence_groups", minimum=1,
            ) != 2:
                raise CompositeConfigError("liquidity contraction must require both evidence groups")
            if strict_int(
                rule.get("minimum_items_per_group"),
                f"{path}.minimum_items_per_group", minimum=1,
            ) != 1:
                raise CompositeConfigError("liquidity contraction must allow one item per group")
        elif rule_type == "price_impact":
            optional = rule.get("optional_followup")
            if not isinstance(optional, Mapping):
                raise CompositeConfigError(f"{path}.optional_followup is missing")
            condition = required_text(
                optional.get("condition"), f"{path}.optional_followup.condition"
            )
            ticks = re.findall(r">=\s*([0-9]+(?:\.[0-9]+)?)\s+ticks?", condition)
            if len(ticks) < 2:
                raise CompositeConfigError(
                    f"{path}.optional_followup.condition thresholds are unsupported"
                )
            followup_confirm = _read_rule_duration(
                optional, profile, f"{path}.optional_followup",
            )
            maximum_wait = _duration_map(
                optional.get("maximum_wait"), f"{path}.optional_followup.maximum_wait",
            )[profile]
            thresholds = {
                "fast_ticks": float(ticks[0]),
                "holding_1h_ticks": float(ticks[1]),
                "followup_confirmation": followup_confirm,
                "followup_maximum_wait": maximum_wait,
            }
            subtypes = ("point_shock", "discrete_change", "persistent_shift")
        elif rule_type == "pressure_price_divergence_proxy":
            primary, threshold, price_item, _ = _parse_divergence_condition(
                rule.get("condition", {}), profile=profile, path=f"{path}.condition",
            )
            thresholds = {
                "primary_item": primary,
                "primary_threshold": threshold,
                "price_item": price_item,
            }
        elif rule_type == "visible_liquidity_recovery_proxy":
            max_parent_age = _duration_map(
                rule.get("maximum_parent_age"), f"{path}.maximum_parent_age",
            )[profile]
            recovered_groups = rule.get("required_recovered_groups")
            if recovered_groups != ["capacity", "cost"]:
                raise CompositeConfigError(
                    "recovery must require capacity and cost groups"
                )
            threshold_text = required_text(
                rule.get("thresholds", {}).get("zero_mad"),
                f"{path}.thresholds.zero_mad",
            )
            if "epsilon" not in threshold_text.lower():
                raise CompositeConfigError("zero MAD policy must explicitly reject epsilon")
            lower_text = required_text(
                rule.get("thresholds", {}).get("parent_lower_stress_item"),
                f"{path}.thresholds.parent_lower_stress_item",
            )
            upper_text = required_text(
                rule.get("thresholds", {}).get("parent_upper_stress_item"),
                f"{path}.thresholds.parent_upper_stress_item",
            )
            multiplier_texts = []
            for text, threshold_path in (
                (lower_text, f"{path}.thresholds.parent_lower_stress_item"),
                (upper_text, f"{path}.thresholds.parent_upper_stress_item"),
            ):
                match = re.search(
                    r"([0-9]+(?:\.[0-9]+)?)\s*\*\s*frozen\s+MAD", text
                )
                if match is None:
                    raise CompositeConfigError(
                        f"{threshold_path} must define a frozen MAD multiplier"
                    )
                multiplier_texts.append(float(match.group(1)))
            if len(set(multiplier_texts)) != 1:
                raise CompositeConfigError(
                    "recovery lower and upper MAD multipliers must agree"
                )
            thresholds = {
                "scale_multiplier": multiplier_texts[0],
                "zero_mad_epsilon": False,
            }
        elif rule_type == "activity_change":
            thresholds = {"activity_structure_optional": True}
        elif rule_type == "cross_scale_divergence":
            subtype_documents = rule.get("subtypes")
            if not isinstance(subtype_documents, list) or len(subtype_documents) != 2:
                raise CompositeConfigError(f"{path}.subtypes must contain two subtypes")
            subtype_names = []
            for index, subtype_document in enumerate(subtype_documents):
                if not isinstance(subtype_document, Mapping):
                    raise CompositeConfigError(f"{path}.subtypes[{index}] must be an object")
                name = required_text(
                    subtype_document.get("name"), f"{path}.subtypes[{index}].name"
                )
                subtype_names.append(name)
                condition = subtype_document.get("condition")
                if name == "book_space_and_time_divergence":
                    text = required_text(condition, f"{path}.{name}.condition")
                    book_min, _ = _extract_abs_thresholds(text, f"{path}.{name}.condition")
                    thresholds["book_min_abs"] = book_min
                elif name == "price_horizon_divergence":
                    if isinstance(condition, Mapping):
                        if profile not in condition:
                            raise CompositeConfigError(
                                f"{path}.{name}.condition.{profile} is missing"
                            )
                        text = required_text(
                            condition[profile], f"{path}.{name}.condition.{profile}"
                        )
                    elif isinstance(condition, str):
                        if profile != "fast":
                            raise CompositeConfigError(
                                f"{path}.{name}.condition is missing profile mapping"
                            )
                        text = required_text(condition, f"{path}.{name}.condition")
                    else:
                        raise CompositeConfigError(
                            f"{path}.{name}.condition is unsupported"
                        )
                    fast_match = re.search(
                        r"abs\(fast\)\s*>=\s*([0-9]+(?:\.[0-9]+)?)", text
                    )
                    slow_match = re.search(
                        r"abs\(slow\)\s*>=\s*([0-9]+(?:\.[0-9]+)?)", text
                    )
                    if fast_match is None or slow_match is None:
                        equal_match = re.search(
                            r"abs\(each\)\s*>=\s*([0-9]+(?:\.[0-9]+)?)", text
                        )
                        if equal_match is None:
                            raise CompositeConfigError(
                                f"{path}.{name}.condition.{profile} thresholds are unsupported"
                            )
                        minimum = float(equal_match.group(1))
                        thresholds["price_fast_min_abs"] = minimum
                        thresholds["price_slow_min_abs"] = minimum
                    else:
                        thresholds["price_fast_min_abs"] = float(fast_match.group(1))
                        thresholds["price_slow_min_abs"] = float(slow_match.group(1))
                else:
                    raise CompositeConfigError(f"unsupported cross-scale subtype: {name}")
            subtypes = tuple(subtype_names)

        compiled[rule_type] = CompiledRule(
            rule_type=rule_type,
            profile=profile,
            grid=grid,
            end_persistence=end_persistence,
            minimum_valid_grids=minimum_grids,
            required_inputs=required_inputs,
            optional_context=optional_context,
            confirmation=confirmation,
            coincidence_window=coincidence,
            maximum_parent_age=max_parent_age,
            maximum_wait=maximum_wait,
            evidence_groups=evidence_groups,
            thresholds=thresholds,
            subtypes=subtypes,
        )

    digest = rules_hash or canonical_hash(rules_document)
    if _HASH_RE.fullmatch(digest) is None:
        raise CompositeConfigError("rules_hash must be sha256:<64 hex>")
    return CompiledRules(
        rule_version=RULE_VERSION,
        profile=profile,
        grid=grid,
        end_persistence=end_persistence,
        minimum_valid_grids=minimum_grids,
        enabled_rule_types=enabled,
        rules=compiled,
        rules_hash=digest,
    )


_RESOURCE_DEFAULTS = {
    "max_batch_rows": 65_536,
    "max_grids_per_partition": 1_000_000,
    "max_input_rows_per_partition": 5_000_000,
    "max_evidence_members": 64,
    "max_temporary_bytes": 2_147_483_648,
}


def resolve_composite_config(document: Mapping[str, Any]) -> ResolvedCompositeConfig:
    """Validate ``composite_engine_v1`` and freeze its authoritative rule refs."""
    if not isinstance(document, Mapping):
        raise CompositeConfigError("composite config must be an object")
    if "composite_engine" in document and set(document) != {"composite_engine"}:
        raise CompositeConfigError(
            "composite_engine must be the only root configuration field"
        )
    raw = document.get("composite_engine", document)
    required = {
        "schema_version",
        "enabled",
        "rules_ref",
        "confirmation_ref",
        "feature_set_ref",
        "feature_run_refs",
        "base_detector_run_refs",
        "split_ref",
        "scope",
        "availability_mode",
        "unknown_availability_policy",
        "missing_dependencies",
        "resource_budget",
    }
    optional = {"item_outputs", "profile", "enabled_rule_types", "step7_annotation"}
    raw = _strict_object(
        raw, path="composite_engine", required=required, optional=optional,
    )
    if raw["schema_version"] != COMPOSITE_SCHEMA_VERSION:
        raise CompositeConfigError(
            f"composite_engine.schema_version must be {COMPOSITE_SCHEMA_VERSION}"
        )
    if not strict_bool(raw["enabled"], "composite_engine.enabled"):
        raise CompositeConfigError("composite_engine.enabled must be true for execution")
    profile = required_text(
        raw.get("profile", "holding_1h"), "composite_engine.profile",
    )
    if profile not in PROFILES:
        raise CompositeConfigError("composite_engine.profile must be holding_1h or fast")
    enabled_rules = _strict_text_list(
        raw.get("enabled_rule_types", list(RULE_TYPES)),
        "composite_engine.enabled_rule_types",
    )
    unknown_rules = set(enabled_rules) - set(RULE_TYPES)
    if unknown_rules:
        raise CompositeConfigError(
            f"composite_engine has unsupported rules: {sorted(unknown_rules)}"
        )
    if raw["availability_mode"] != "research_only":
        raise CompositeConfigError("availability_mode must be research_only")
    if raw["unknown_availability_policy"] != "event_time_replay":
        raise CompositeConfigError(
            "unknown_availability_policy must be event_time_replay"
        )
    if raw["missing_dependencies"] != "error":
        raise CompositeConfigError("missing_dependencies must be error")

    rules_ref = _hash_ref(raw["rules_ref"], "composite_engine.rules_ref")
    confirmation_ref = _hash_ref(
        raw["confirmation_ref"], "composite_engine.confirmation_ref",
    )
    _, rules_document = _verify_local_ref(rules_ref, "composite_engine.rules_ref")
    _, confirmation_document = _verify_local_ref(
        confirmation_ref, "composite_engine.confirmation_ref",
    )
    if confirmation_document.get("schema_version") != "composite_rule_user_confirmation_v1":
        raise CompositeConfigError("confirmation record schema is unsupported")
    approved = confirmation_document.get("approved_configuration")
    if not isinstance(approved, Mapping):
        raise CompositeConfigError("confirmation record has no approved_configuration")
    if approved.get("content_hash") != rules_ref["content_hash"]:
        raise CompositeConfigError("confirmation record rules hash does not match rules_ref")
    approval_profile = confirmation_document.get("decisions", {}).get("primary_profile")
    if (
        approval_profile
        and profile == "holding_1h"
        and approval_profile != "holding_1h"
    ):
        raise CompositeConfigError("holding_1h profile conflicts with confirmation record")
    if rules_document.get("executable") is not False:
        raise CompositeConfigError(
            "confirmed rules metadata must remain executable=false; runtime enablement "
            "belongs to composite_engine.enabled"
        )
    if rules_document.get("rule_version") != RULE_VERSION:
        raise CompositeConfigError(f"rules rule_version must be {RULE_VERSION}")
    if rules_document.get("parameters_calibrated") is not False:
        raise CompositeConfigError("rules must remain an uncalibrated frozen baseline")
    if rules_document.get("future_outcomes_used") is not False:
        raise CompositeConfigError("rules must not use future outcomes")

    feature_set_ref = required_text(
        raw["feature_set_ref"], "composite_engine.feature_set_ref",
    )
    feature_run_refs = _strict_text_list(
        raw["feature_run_refs"], "composite_engine.feature_run_refs",
    )
    base_detector_run_refs = _strict_text_list(
        raw["base_detector_run_refs"],
        "composite_engine.base_detector_run_refs",
        nonempty=True,
    )
    split_ref = _hash_ref(raw["split_ref"], "composite_engine.split_ref")
    if "split_id" not in split_ref:
        raise CompositeConfigError("composite_engine.split_ref.split_id is required")
    _, split_document = _verify_local_ref(split_ref, "composite_engine.split_ref")
    if split_document.get("split_id") != split_ref["split_id"]:
        raise CompositeConfigError("split_ref split_id disagrees with split artifact")
    scope = normalize_scope(raw["scope"], path="composite_engine.scope")

    item_outputs = raw.get("item_outputs", {})
    if not isinstance(item_outputs, Mapping):
        raise CompositeConfigError("composite_engine.item_outputs must be an object")
    normalized_outputs = {}
    for item_id, output_name in item_outputs.items():
        normalized_outputs[required_text(item_id, "composite_engine.item_outputs key")] = (
            required_text(output_name, f"composite_engine.item_outputs.{item_id}")
        )

    budget = raw["resource_budget"]
    if not isinstance(budget, Mapping):
        raise CompositeConfigError("resource_budget must be an object")
    unknown_budget = set(budget) - set(_RESOURCE_DEFAULTS)
    if unknown_budget:
        raise CompositeConfigError(
            f"resource_budget has unknown fields: {sorted(unknown_budget)}"
        )
    normalized_budget = dict(_RESOURCE_DEFAULTS)
    normalized_budget.update({
        key: strict_int(value, f"resource_budget.{key}", minimum=1)
        for key, value in budget.items()
    })

    step7 = raw.get("step7_annotation", {
        "enabled": False,
        "regime_run_refs": [],
        "max_state_age": None,
        "state_mapping": None,
    })
    # A resolved config stores microsecond precision.  Accept that resolved
    # encoding on checkpoint/runtime restore so resolution is idempotent.
    if (
        isinstance(step7, Mapping)
        and "max_state_age_us" in step7
        and "max_state_age" not in step7
    ):
        resolved_age = step7.get("max_state_age_us")
        step7 = {
            "enabled": step7.get("enabled"),
            "regime_run_refs": step7.get("regime_run_refs"),
            "max_state_age": (
                timedelta(microseconds=resolved_age)
                if resolved_age is not None
                else None
            ),
            "state_mapping": step7.get("state_mapping"),
        }
    internal_max_state_age_us = None
    if isinstance(step7, Mapping) and "max_state_age_us" in step7:
        step7 = _strict_object(
            step7,
            path="step7_annotation",
            required={
                "enabled",
                "regime_run_refs",
                "max_state_age_us",
                "state_mapping",
            },
        )
        internal_max_state_age_us = step7["max_state_age_us"]
    else:
        step7 = _strict_object(
            step7,
            path="step7_annotation",
            required={"enabled", "regime_run_refs", "max_state_age", "state_mapping"},
        )
    step7_enabled = strict_bool(step7["enabled"], "step7_annotation.enabled")
    regime_refs = _strict_text_list(
        step7["regime_run_refs"], "step7_annotation.regime_run_refs", nonempty=False,
    )
    max_state_age = step7.get("max_state_age")
    state_mapping = step7["state_mapping"]
    if step7_enabled:
        if not regime_refs:
            raise CompositeConfigError(
                "step7_annotation.regime_run_refs must be non-empty when enabled"
            )
        if max_state_age is None and internal_max_state_age_us is None:
            raise CompositeConfigError(
                "step7_annotation.max_state_age must be set when enabled"
            )
        if internal_max_state_age_us is not None:
            max_state_age = strict_int(
                internal_max_state_age_us,
                "step7_annotation.max_state_age_us",
                minimum=1,
            )
        else:
            max_state_age = normalize_duration(
                max_state_age,
                "step7_annotation.max_state_age",
            )
            max_state_age = int(max_state_age.total_seconds() * 1_000_000)
        if state_mapping is not None and not isinstance(state_mapping, Mapping):
            raise CompositeConfigError("step7_annotation.state_mapping must be an object or null")
        normalized_mapping = (
            {str(key): str(value) for key, value in state_mapping.items()}
            if state_mapping is not None
            else None
        )
    else:
        if regime_refs:
            raise CompositeConfigError(
                "disabled step7_annotation cannot select regime runs"
            )
        if (
            max_state_age is not None
            or internal_max_state_age_us is not None
            or state_mapping is not None
        ):
            raise CompositeConfigError(
                "disabled step7_annotation must leave max_state_age and state_mapping null"
            )
        normalized_mapping = None

    normalized = {
        "schema_version": COMPOSITE_SCHEMA_VERSION,
        "enabled": True,
        "rules_ref": rules_ref,
        "confirmation_ref": confirmation_ref,
        "profile": profile,
        "feature_set_ref": feature_set_ref,
        "feature_run_refs": sorted(feature_run_refs),
        "base_detector_run_refs": sorted(base_detector_run_refs),
        "item_outputs": {key: normalized_outputs[key] for key in sorted(normalized_outputs)},
        "split_ref": split_ref,
        "scope": scope,
        "enabled_rule_types": sorted(enabled_rules),
        "availability_mode": "research_only",
        "unknown_availability_policy": "event_time_replay",
        "missing_dependencies": "error",
        "resource_budget": normalized_budget,
        "step7_annotation": {
            "enabled": step7_enabled,
            "regime_run_refs": sorted(regime_refs),
            "max_state_age_us": max_state_age,
            "state_mapping": normalized_mapping,
        },
    }
    compiled = compile_confirmed_rules(
        rules_document,
        profile,
        enabled_rules,
        rules_hash=rules_ref["content_hash"],
    )
    if set(compiled.base_inputs) and not base_detector_run_refs:
        raise CompositeConfigError(
            "base_detector_run_refs are required for enabled base-dependent rules"
        )
    config_hash = canonical_hash(normalized)
    return ResolvedCompositeConfig(
        config=normalized,
        resolved_rules={
            "rule_version": compiled.rule_version,
            "profile": compiled.profile,
            "grid_ns": int(compiled.grid.total_seconds() * 1_000_000_000),
            "end_persistence_ns": int(
                compiled.end_persistence.total_seconds() * 1_000_000_000
            ),
            "minimum_valid_grids": compiled.minimum_valid_grids,
            "required_inputs": list(compiled.required_inputs),
            "optional_context": list(compiled.optional_context),
            "base_inputs": list(compiled.base_inputs),
        },
        rules_document=dict(rules_document),
        confirmation_document=dict(confirmation_document),
        rules_hash=rules_ref["content_hash"],
        confirmation_hash=confirmation_ref["content_hash"],
        config_hash=config_hash,
    )


def resolve_composite_config_and_rules(
    document: Mapping[str, Any],
) -> tuple[ResolvedCompositeConfig, CompiledRules]:
    resolved = resolve_composite_config(document)
    compiled = compile_confirmed_rules(
        resolved.rules_document,
        resolved.config["profile"],
        resolved.config["enabled_rule_types"],
        rules_hash=resolved.rules_hash,
    )
    return resolved, compiled


@dataclass(frozen=True)
class InputSignal:
    """One causally selected raw value and its historical reference baseline."""

    value: float | None
    status: str = "VALID"
    observed_time: datetime | None = None
    available_time: datetime | None = None
    baseline_median: float | None = None
    baseline_mad: float | None = None
    row_ref: str | None = None
    feature_ref: str | None = None
    value_hash: str | None = None
    audit_hash: str | None = None
    quality_flags: tuple[str, ...] = ()

    @property
    def is_valid(self) -> bool:
        return (
            self.status == "VALID"
            and self.value is not None
            and math.isfinite(float(self.value))
        )

    @property
    def evidence_ref(self) -> str | None:
        if self.row_ref:
            return self.row_ref
        if self.feature_ref and self.value_hash:
            return f"{self.feature_ref}@{self.value_hash}"
        return self.feature_ref


@dataclass(frozen=True)
class BaseEventEvidence:
    """A causally observed base trigger or episode transition."""

    event_id: str
    event_type: str
    direction: str
    trigger_time: datetime
    available_time: datetime | None
    detector_id: str | None = None
    trigger_id: str | None = None
    episode_id: str | None = None
    score_time: datetime | None = None
    robust_z: float | None = None
    cusum_positive: float | None = None
    cusum_negative: float | None = None
    value_hash: str | None = None
    quality_flags: tuple[str, ...] = ()

    @property
    def evidence_ref(self) -> str:
        return self.trigger_id or self.event_id


@dataclass(frozen=True)
class BaseEvidenceSnapshot:
    """As-of base-detector state for one item at a composite grid."""

    status: str = "VALID"
    direction: str | None = None
    point_active: bool = False
    discrete_active: bool = False
    cusum_active: bool = False
    active_episode_ids: tuple[str, ...] = ()
    new_events: tuple[BaseEventEvidence, ...] = ()
    score_time: datetime | None = None
    available_time: datetime | None = None
    baseline_median: float | None = None
    baseline_mad: float | None = None
    detector_id: str | None = None
    row_ref: str | None = None
    artifact_hash: str | None = None
    quality_flags: tuple[str, ...] = ()

    @property
    def valid(self) -> bool:
        return self.status == "VALID"

    def supports(self, direction: str) -> bool:
        return self.valid and (
            self.direction == direction
            and (self.point_active or self.discrete_active or self.cusum_active)
        )


@dataclass(frozen=True)
class Step7Asof:
    """Latest already-confirmed Step7 state available at a composite grid."""

    regime_run_id: str
    model_version: str | None
    state_id: int | None
    confirmed_state_id: int | None
    state_name: str | None
    filtered_probabilities: tuple[float, ...]
    event_time: datetime
    available_time: datetime | None
    asof_ref: str
    observed_duration_ms: int | None = None
    quality_flags: tuple[str, ...] = ()


@dataclass(frozen=True)
class CompositeObservation:
    """A complete as-of observation at exactly one composite grid."""

    instrument_id: str
    trade_date: str
    session_id: str
    split_id: str
    grid_time: datetime
    raw: Mapping[str, InputSignal]
    base: Mapping[str, BaseEvidenceSnapshot] = field(default_factory=dict)
    audit_valid: bool = True
    quality_flags: tuple[str, ...] = ()
    step7: Step7Asof | None = None
    last_valid_time: datetime | None = None
    boundary_reason: str | None = None

    def __post_init__(self) -> None:
        for field_name in ("instrument_id", "trade_date", "session_id", "split_id"):
            value = getattr(self, field_name)
            if not isinstance(value, str) or not value.strip():
                raise CompositeConfigError(f"observation.{field_name} must be non-empty")
        if not isinstance(self.grid_time, datetime) or self.grid_time.tzinfo is None:
            raise CompositeConfigError("observation.grid_time must be timezone-aware")
        if self.boundary_reason is not None and self.boundary_reason not in {
            "gap", "session_boundary", "split_boundary", "scope_end",
        }:
            raise CompositeConfigError(
                "observation.boundary_reason must be gap/session_boundary/"
                "split_boundary/scope_end"
            )


@dataclass(frozen=True)
class DecisionDeltas:
    """Outputs produced by one grid update."""

    decisions: tuple[dict[str, Any], ...] = ()
    opened_episodes: tuple[dict[str, Any], ...] = ()
    closed_episodes: tuple[dict[str, Any], ...] = ()
    triggers: tuple[dict[str, Any], ...] = ()
    evidence: tuple[dict[str, Any], ...] = ()
    expired_parent_refs: tuple[str, ...] = ()


@dataclass
class _SignalState:
    candidate_start: datetime | None = None
    candidate_grids: int = 0
    candidate_baselines: dict[str, tuple[float | None, float | None]] = field(
        default_factory=dict
    )
    first_false_time: datetime | None = None
    false_grids: int = 0
    active_event_id: str | None = None
    active: dict[str, Any] | None = None
    last_valid_time: datetime | None = None
    left_truncated: bool = False


@dataclass
class _LiquidityParent:
    event_id: str
    confirmed_time: datetime
    contributors: dict[str, tuple[str, ...]]
    frozen_baselines: dict[str, tuple[float | None, float | None]]
    supporting_items: tuple[str, ...]
    resolved: bool = False
    censored: bool = False
    expired: bool = False


@dataclass
class _ImpactState:
    event_id: str
    base_episode_id: str
    subtype: str
    direction: str
    confirmed_time: datetime
    active_flags: tuple[str, ...]
    persistence_candidate_start: datetime | None = None
    persistence_grids: int = 0
    persistence_confirmed: bool = False


@dataclass(frozen=True)
class _SignalSpec:
    rule_type: str
    subtype: str
    direction: str

    @property
    def key(self) -> tuple[str, str, str]:
        return self.rule_type, self.subtype, self.direction

    @property
    def group(self) -> tuple[str, str]:
        return self.rule_type, self.subtype


@dataclass(frozen=True)
class _PredicateResult:
    truth: Truth
    supporting_items: tuple[str, ...] = ()
    evidence_refs: tuple[str, ...] = ()
    raw_values: Mapping[str, float | None] = field(default_factory=dict)
    deviation_directions: Mapping[str, str] = field(default_factory=dict)
    base_ready: bool = False
    raw_ready: bool = False
    parent_event_id: str | None = None
    candidate_baselines: Mapping[str, tuple[float | None, float | None]] = field(
        default_factory=dict
    )
    status: str = "INACTIVE"


def _signal_specs(compiled: CompiledRules) -> tuple[_SignalSpec, ...]:
    specs: list[_SignalSpec] = []
    for rule_type in compiled.enabled_rule_types:
        rule = compiled.rules[rule_type]
        if rule_type in {
            "liquidity_contraction",
            "visible_liquidity_recovery_proxy",
        }:
            specs.append(_SignalSpec(rule_type, "primary", "neutral"))
        elif rule_type == "activity_change":
            specs.append(_SignalSpec(rule_type, "primary", "faster"))
            specs.append(_SignalSpec(rule_type, "primary", "slower"))
        elif rule_type == "cross_scale_divergence":
            for subtype in rule.subtypes:
                specs.append(_SignalSpec(rule_type, subtype, "buy"))
                specs.append(_SignalSpec(rule_type, subtype, "sell"))
        elif rule_type == "price_impact":
            # Price-impact decisions are synthesized directly from base episodes.
            continue
        else:
            specs.append(_SignalSpec(rule_type, "primary", "buy"))
            specs.append(_SignalSpec(rule_type, "primary", "sell"))
    return tuple(specs)


def _opposite_direction(direction: str) -> str | None:
    return {
        "buy": "sell",
        "sell": "buy",
        "faster": "slower",
        "slower": "faster",
    }.get(direction)


def _all_valid(
    observation: CompositeObservation,
    item_ids: Sequence[str],
) -> tuple[bool, tuple[str, ...]]:
    missing = [
        item_id
        for item_id in item_ids
        if item_id not in observation.raw or not observation.raw[item_id].is_valid
    ]
    return not missing, tuple(missing)


def _base_status(
    observation: CompositeObservation,
    item_ids: Sequence[str],
) -> tuple[bool, tuple[str, ...]]:
    missing = [
        item_id
        for item_id in item_ids
        if item_id not in observation.base or not observation.base[item_id].valid
    ]
    return not missing, tuple(missing)


def _input_refs(
    observation: CompositeObservation,
    items: Sequence[str],
) -> tuple[str, ...]:
    refs = []
    for item_id in items:
        raw = observation.raw.get(item_id)
        if raw is not None and raw.evidence_ref:
            refs.append(raw.evidence_ref)
        base = observation.base.get(item_id)
        if base is not None:
            if base.row_ref:
                refs.append(base.row_ref)
            refs.extend(event.evidence_ref for event in base.new_events)
    return tuple(dict.fromkeys(refs))


def _raw_values(
    observation: CompositeObservation,
    items: Sequence[str],
) -> dict[str, float | None]:
    return {
        item_id: observation.raw.get(item_id).value
        if item_id in observation.raw else None
        for item_id in items
    }


def _value_sign(value: float) -> str:
    if value > 0:
        return "positive"
    if value < 0:
        return "negative"
    return "flat"


def _baseline_snapshot(
    observation: CompositeObservation,
    items: Sequence[str],
) -> dict[str, tuple[float | None, float | None]]:
    snapshot = {}
    for item_id in items:
        raw = observation.raw.get(item_id)
        base = observation.base.get(item_id)
        if base is not None:
            snapshot[item_id] = (base.baseline_median, base.baseline_mad)
        elif raw is not None:
            snapshot[item_id] = (raw.baseline_median, raw.baseline_mad)
        else:
            snapshot[item_id] = (None, None)
    return snapshot


def _evaluate_directional(
    observation: CompositeObservation,
    rule: CompiledRule,
    direction: str,
) -> _PredicateResult:
    primary = str(rule.thresholds["primary_item"])
    veto = str(rule.thresholds["veto_item"])
    items = (primary, veto)
    raw_ready, _ = _all_valid(observation, items)
    if not raw_ready:
        return _PredicateResult(
            Truth.UNAVAILABLE,
            raw_values=_raw_values(observation, items),
            status="RAW_UNAVAILABLE",
        )
    primary_value = float(observation.raw[primary].value)
    veto_value = float(observation.raw[veto].value)
    threshold = float(rule.thresholds["primary_threshold"])
    veto_threshold = float(rule.thresholds["veto_threshold"])
    if direction == "buy":
        predicate = primary_value >= threshold and veto_value > veto_threshold
        opposed = veto_value <= veto_threshold
    else:
        predicate = primary_value <= -threshold and veto_value < -veto_threshold
        opposed = veto_value >= -veto_threshold
    return _PredicateResult(
        Truth.TRUE if predicate else Truth.FALSE,
        supporting_items=items,
        evidence_refs=_input_refs(observation, items),
        raw_values=_raw_values(observation, items),
        deviation_directions={
            primary: "above" if primary_value >= threshold else "below",
            veto: "opposed" if opposed else "not_opposed",
        },
        base_ready=False,
        raw_ready=True,
        candidate_baselines=_baseline_snapshot(observation, items),
        status="EVALUATED",
    )


def _evaluate_divergence(
    observation: CompositeObservation,
    rule: CompiledRule,
    direction: str,
) -> _PredicateResult:
    primary = str(rule.thresholds["primary_item"])
    price_item = str(rule.thresholds["price_item"])
    items = tuple(dict.fromkeys((primary, price_item)))
    raw_ready, _ = _all_valid(observation, items)
    if not raw_ready:
        return _PredicateResult(
            Truth.UNAVAILABLE,
            raw_values=_raw_values(observation, items),
            status="RAW_UNAVAILABLE",
        )
    primary_value = float(observation.raw[primary].value)
    price_value = float(observation.raw[price_item].value)
    threshold = float(rule.thresholds["primary_threshold"])
    if direction == "buy":
        predicate = primary_value >= threshold and price_value <= 0.0
    else:
        predicate = primary_value <= -threshold and price_value >= 0.0
    price_response = (
        "flat"
        if price_value == 0
        else "opposed"
        if (direction == "buy" and price_value < 0)
        or (direction == "sell" and price_value > 0)
        else "aligned"
    )
    return _PredicateResult(
        Truth.TRUE if predicate else Truth.FALSE,
        supporting_items=items,
        evidence_refs=_input_refs(observation, items),
        raw_values=_raw_values(observation, items),
        deviation_directions={
            primary: _value_sign(primary_value),
            price_item: price_response,
        },
        raw_ready=True,
        candidate_baselines=_baseline_snapshot(observation, items),
        status="EVALUATED",
    )


def _evaluate_cross_scale(
    observation: CompositeObservation,
    rule: CompiledRule,
    subtype: str,
    direction: str,
) -> _PredicateResult:
    items = (
        ("obi_touch_now", "obi_broad")
        if subtype == "book_space_and_time_divergence"
        else ("price_move_fast", "price_move_slow")
    )
    raw_ready, _ = _all_valid(observation, items)
    if not raw_ready:
        return _PredicateResult(
            Truth.UNAVAILABLE,
            raw_values=_raw_values(observation, items),
            status="RAW_UNAVAILABLE",
        )
    if subtype == "book_space_and_time_divergence":
        touch = float(observation.raw["obi_touch_now"].value)
        broad = float(observation.raw["obi_broad"].value)
        minimum = float(rule.thresholds["book_min_abs"])
        if direction == "buy":
            predicate = touch > 0 and broad < 0 and abs(touch) >= minimum and abs(broad) >= minimum
        else:
            predicate = touch < 0 and broad > 0 and abs(touch) >= minimum and abs(broad) >= minimum
        raw_values = {"obi_touch_now": touch, "obi_broad": broad}
    else:
        fast = float(observation.raw["price_move_fast"].value)
        slow = float(observation.raw["price_move_slow"].value)
        fast_min = float(rule.thresholds["price_fast_min_abs"])
        slow_min = float(rule.thresholds["price_slow_min_abs"])
        if direction == "buy":
            predicate = fast > 0 and slow < 0 and abs(fast) >= fast_min and abs(slow) >= slow_min
        else:
            predicate = fast < 0 and slow > 0 and abs(fast) >= fast_min and abs(slow) >= slow_min
        raw_values = {"price_move_fast": fast, "price_move_slow": slow}
    return _PredicateResult(
        Truth.TRUE if predicate else Truth.FALSE,
        supporting_items=items,
        evidence_refs=_input_refs(observation, items),
        raw_values=raw_values,
        deviation_directions={
            key: _value_sign(float(value)) for key, value in raw_values.items()
        },
        raw_ready=True,
        candidate_baselines=_baseline_snapshot(observation, items),
        status="EVALUATED",
    )


def _evaluate_activity(
    observation: CompositeObservation,
    rule: CompiledRule,
    direction: str,
) -> _PredicateResult:
    item = "quote_interval_now"
    raw_ready, _ = _all_valid(observation, (item,))
    if not raw_ready:
        return _PredicateResult(
            Truth.UNAVAILABLE,
            raw_values={item: None},
            status="RAW_UNAVAILABLE",
        )
    base = observation.base.get(item)
    if base is None or not base.valid:
        return _PredicateResult(
            Truth.UNAVAILABLE,
            raw_values=_raw_values(observation, (item,)),
            raw_ready=True,
            status="BASE_UNAVAILABLE",
        )
    supported = base.direction == direction and (
        base.point_active or base.discrete_active or base.cusum_active
    )
    items = (item,)
    return _PredicateResult(
        Truth.TRUE if supported else Truth.FALSE,
        supporting_items=items,
        evidence_refs=_input_refs(observation, items),
        raw_values=_raw_values(observation, items),
        deviation_directions={item: direction if supported else "neutral"},
        base_ready=True,
        raw_ready=True,
        candidate_baselines=_baseline_snapshot(observation, items),
        status="EVALUATED",
    )


def _liquidity_group_state(
    observation: CompositeObservation,
    members: Sequence[tuple[str, str]],
) -> tuple[Truth, tuple[str, ...]]:
    supporting: list[str] = []
    unavailable = False
    for item_id, expected_direction in members:
        base = observation.base.get(item_id)
        raw = observation.raw.get(item_id)
        if base is None or not base.valid or raw is None or not raw.is_valid:
            unavailable = True
            continue
        if base.supports(expected_direction):
            supporting.append(item_id)
    if supporting:
        # A valid support in the group is sufficient; simultaneous unavailable
        # non-contributors do not invalidate an otherwise supported group.
        return Truth.TRUE, tuple(supporting)
    return (Truth.UNAVAILABLE if unavailable else Truth.FALSE), ()


def _evaluate_liquidity(
    observation: CompositeObservation,
    rule: CompiledRule,
) -> _PredicateResult:
    items = tuple(rule.required_inputs)
    raw_ready, missing_raw = _all_valid(observation, items)
    group_results = {
        group: _liquidity_group_state(observation, members)
        for group, members in rule.evidence_groups.items()
    }
    support = tuple(sorted({
        item_id
        for _, group_items in group_results.values()
        for item_id in group_items
    }))
    if raw_ready and support:
        raw_ready = all(observation.raw[item_id].is_valid for item_id in support)
    group_truths = [truth for truth, _ in group_results.values()]
    if Truth.FALSE in group_truths:
        truth = Truth.FALSE
    elif Truth.UNAVAILABLE in group_truths or not raw_ready:
        truth = Truth.UNAVAILABLE
    elif all(value == Truth.TRUE for value in group_truths):
        truth = Truth.TRUE
    else:
        truth = Truth.FALSE
    base_ready = all(
        observation.base.get(item_id) is not None
        and observation.base[item_id].valid
        for item_id in items
    )
    return _PredicateResult(
        truth,
        supporting_items=support,
        evidence_refs=_input_refs(observation, tuple(dict.fromkeys((*items, *support)))),
        raw_values=_raw_values(observation, items),
        deviation_directions={
            item_id: direction
            for members in rule.evidence_groups.values()
            for item_id, direction in members
        },
        base_ready=base_ready,
        raw_ready=all(observation.raw[item_id].is_valid for item_id in support)
        if support else False,
        candidate_baselines=_baseline_snapshot(observation, items),
        status=(
            "EVALUATED"
            if truth != Truth.UNAVAILABLE
            else ("RAW_UNAVAILABLE" if missing_raw else "BASE_UNAVAILABLE")
        ),
    )


def _recovered_value(
    item_id: str,
    direction: str,
    current: float,
    baseline_median: float | None,
    baseline_mad: float | None,
    multiplier: float,
) -> bool | None:
    if baseline_median is None or baseline_mad is None:
        return None
    if baseline_mad == 0:
        return current >= baseline_median if direction == "lower" else current <= baseline_median
    lower_bound = baseline_median - multiplier * baseline_mad
    upper_bound = baseline_median + multiplier * baseline_mad
    return current >= lower_bound if direction == "lower" else current <= upper_bound


def _evaluate_recovery(
    observation: CompositeObservation,
    rule: CompiledRule,
    parent: _LiquidityParent | None,
    parent_age: timedelta | None,
) -> _PredicateResult:
    if parent is None:
        return _PredicateResult(Truth.FALSE, status="NO_PARENT")
    if parent.expired:
        return _PredicateResult(
            Truth.FALSE,
            parent_event_id=parent.event_id,
            status="PARENT_EXPIRED",
        )
    if (
        rule.maximum_parent_age is not None
        and parent_age is not None
        and parent_age > rule.maximum_parent_age
    ):
        return _PredicateResult(
            Truth.FALSE,
            parent_event_id=parent.event_id,
            status="PARENT_EXPIRED",
        )
    contributor_items = tuple(sorted({
        item_id for items in parent.contributors.values() for item_id in items
    }))
    raw_ready, _ = _all_valid(observation, contributor_items)
    if not raw_ready:
        return _PredicateResult(
            Truth.UNAVAILABLE,
            supporting_items=contributor_items,
            raw_values=_raw_values(observation, contributor_items),
            parent_event_id=parent.event_id,
            status="RAW_UNAVAILABLE",
        )
    for item_id in contributor_items:
        base = observation.base.get(item_id)
        if base is None or not base.valid:
            return _PredicateResult(
                Truth.UNAVAILABLE,
                supporting_items=contributor_items,
                raw_values=_raw_values(observation, contributor_items),
                parent_event_id=parent.event_id,
                status="ORIGINAL_BASE_UNAVAILABLE",
            )
        configured_direction = next(
            direction
            for members in rule_group_directions(rule)
            for candidate, direction in members
            if candidate == item_id
        )
        if base.supports(configured_direction):
            return _PredicateResult(
                Truth.FALSE,
                supporting_items=contributor_items,
                evidence_refs=_input_refs(observation, contributor_items),
                raw_values=_raw_values(observation, contributor_items),
                parent_event_id=parent.event_id,
                status="ORIGINAL_STRESS_ACTIVE",
            )
    recovered_groups: set[str] = set()
    unknown = False
    for group, items in parent.contributors.items():
        group_recovered = bool(items)
        for item_id in items:
            direction = _liquidity_item_direction(rule, item_id)
            median, mad = parent.frozen_baselines.get(item_id, (None, None))
            result = _recovered_value(
                item_id,
                direction,
                float(observation.raw[item_id].value),
                median,
                mad,
                float(rule.thresholds["scale_multiplier"]),
            )
            if result is None:
                unknown = True
                group_recovered = False
            elif not result:
                group_recovered = False
        if group_recovered:
            recovered_groups.add(group)
    truth = (
        Truth.UNAVAILABLE
        if unknown
        else Truth.TRUE
        if recovered_groups == {"capacity", "cost"}
        else Truth.FALSE
    )
    return _PredicateResult(
        truth,
        supporting_items=contributor_items,
        evidence_refs=_input_refs(observation, contributor_items),
        raw_values=_raw_values(observation, contributor_items),
        deviation_directions={item_id: "recovered" for item_id in contributor_items},
        raw_ready=True,
        parent_event_id=parent.event_id,
        candidate_baselines=parent.frozen_baselines,
        status="EVALUATED" if truth != Truth.UNAVAILABLE else "BASELINE_UNAVAILABLE",
    )


def rule_group_directions(
    rule: CompiledRule,
) -> tuple[tuple[tuple[str, str], ...], ...]:
    """Return the liquidity group memberships used by recovery evaluation."""
    if rule.rule_type == "visible_liquidity_recovery_proxy":
        return (
            (
                ("depth_level_now", "lower"),
                ("coverage_stress", "lower"),
            ),
            (
                ("size_cost", "upper"),
                ("spread_now", "upper"),
            ),
        )
    return tuple(rule.evidence_groups.values())


def _liquidity_item_direction(rule: CompiledRule, item_id: str) -> str:
    liquidity = rule
    if rule.rule_type == "visible_liquidity_recovery_proxy":
        # Recovery carries the parent's configured stress direction.
        return "lower" if item_id in {"depth_level_now", "coverage_stress"} else "upper"
    for members in rule_group_directions(liquidity):
        for candidate, direction in members:
            if candidate == item_id:
                return direction
    raise CompositeConfigError(f"unknown liquidity recovery item: {item_id}")


def _json_safe(value: Any) -> Any:
    if isinstance(value, datetime):
        return time_text(value)
    if isinstance(value, timedelta):
        return int(value.total_seconds() * 1_000_000)
    if isinstance(value, Mapping):
        return {str(key): _json_safe(item) for key, item in value.items()}
    if is_dataclass(value) and not isinstance(value, type):
        return _json_safe(value.__dict__)
    if isinstance(value, (list, tuple, set)):
        return [_json_safe(item) for item in value]
    if isinstance(value, Truth):
        return value.value
    return value


def _parse_time(value: Any, path: str) -> datetime | None:
    if value is None:
        return None
    return iso_time(value, path)


def _availability(
    observation: CompositeObservation,
    items: Sequence[str],
) -> tuple[datetime | None, datetime | None]:
    available: list[datetime] = []
    for item_id in items:
        raw = observation.raw.get(item_id)
        if raw is None or raw.available_time is None:
            return None, None
        available.append(raw.available_time.astimezone(UTC))
        base = observation.base.get(item_id)
        if base is not None:
            if base.available_time is None:
                return None, None
            available.append(base.available_time.astimezone(UTC))
            for event in base.new_events:
                if event.available_time is None:
                    return None, None
                available.append(event.available_time.astimezone(UTC))
    known = max(available, default=None)
    if known is None:
        return None, None
    return max(known, observation.grid_time.astimezone(UTC)), known


class CompositeProcessor:
    """Deterministic, side-effect-free state machine for one partition."""

    def __init__(
        self,
        *,
        resolved: ResolvedCompositeConfig,
        compiled: CompiledRules,
        run_identity_hash: str,
        instrument_id: str,
        trade_date: str,
        session_id: str,
        split_id: str,
        scope_start: datetime,
        scope_end: datetime,
        pre_scope_replay_start: datetime | None = None,
    ):
        if _HASH_RE.fullmatch(run_identity_hash) is None:
            raise CompositeConfigError("run_identity_hash must be sha256:<64 hex>")
        if scope_start.tzinfo is None or scope_end.tzinfo is None or scope_start >= scope_end:
            raise CompositeConfigError("scope_start must precede timezone-aware scope_end")
        self.resolved = resolved
        self.compiled = compiled
        self.run_identity_hash = run_identity_hash
        self.instrument_id = instrument_id
        self.trade_date = trade_date
        self.session_id = session_id
        self.split_id = split_id
        self.scope_start = scope_start.astimezone(UTC)
        self.scope_end = scope_end.astimezone(UTC)
        self.pre_scope_replay_start = (
            pre_scope_replay_start.astimezone(UTC)
            if pre_scope_replay_start is not None
            else self.scope_start
        )
        self.specs = _signal_specs(compiled)
        self.states = {spec.key: _SignalState() for spec in self.specs}
        self.last_grid_time: datetime | None = None
        self.parent: _LiquidityParent | None = None
        self.resolved_parent_ids: set[str] = set()
        self.seen_base_episodes: set[str] = set()
        self.seen_base_events: set[str] = set()
        self.impacts: dict[str, _ImpactState] = {}
        self.active_impact_ids: dict[str, str] = {}
        self.decision_count = 0
        self.trigger_count = 0
        self.opened_count = 0
        self.closed_count = 0
        self.expired_parent_count = 0
        self.unavailable_count = 0
        self.scope_entered = False

    def _flags(
        self,
        observation: CompositeObservation,
        items: Sequence[str] = (),
    ) -> tuple[str, ...]:
        flags = set(observation.quality_flags)
        unknown_availability = False
        for item_id in items:
            raw = observation.raw.get(item_id)
            if raw is not None:
                flags.update(raw.quality_flags)
                unknown_availability = unknown_availability or raw.available_time is None
            base = observation.base.get(item_id)
            if base is not None:
                flags.update(base.quality_flags)
                unknown_availability = unknown_availability or base.available_time is None
                for event in base.new_events:
                    flags.update(event.quality_flags)
                    unknown_availability = (
                        unknown_availability or event.available_time is None
                    )
        if unknown_availability:
            flags.update({"availability_unverified", "event_time_assumed_replay"})
        return tuple(sorted(flags))

    def _event_id(
        self,
        *,
        rule_type: str,
        subtype: str,
        direction: str,
        logical_start: str,
    ) -> str:
        digest = canonical_hash({
            "schema_version": COMPOSITE_IDENTITY_SCHEMA_VERSION,
            "rule_version": self.compiled.rule_version,
            "profile": self.compiled.profile,
            "base_input_identity": self.run_identity_hash,
            "instrument_id": self.instrument_id,
            "session_id": self.session_id,
            "split_id": self.split_id,
            "rule_type": rule_type,
            "subtype": subtype,
            "direction": direction,
            "logical_start": logical_start,
        }).removeprefix("sha256:")
        return f"comp_event_{digest[:32]}"

    def _trigger_id(
        self,
        *,
        event_id: str,
        trigger_kind: str,
        confirmed_time: datetime,
    ) -> str:
        digest = canonical_hash({
            "schema_version": COMPOSITE_IDENTITY_SCHEMA_VERSION,
            "event_id": event_id,
            "trigger_kind": trigger_kind,
            "confirmed_time": time_text(confirmed_time),
        }).removeprefix("sha256:")
        return f"comp_trigger_{digest[:32]}"

    def _decision_id(
        self,
        *,
        rule_type: str,
        subtype: str,
        direction: str,
        grid_time: datetime,
    ) -> str:
        digest = canonical_hash({
            "schema_version": COMPOSITE_IDENTITY_SCHEMA_VERSION,
            "run_identity_hash": self.run_identity_hash,
            "instrument_id": self.instrument_id,
            "session_id": self.session_id,
            "split_id": self.split_id,
            "rule_type": rule_type,
            "subtype": subtype,
            "direction": direction,
            "grid_time": time_text(grid_time),
        }).removeprefix("sha256:")
        return f"comp_decision_{digest[:32]}"

    def _step7_ref(self, observation: CompositeObservation) -> str | None:
        return observation.step7.asof_ref if observation.step7 is not None else None

    def _decision(
        self,
        *,
        observation: CompositeObservation,
        spec: _SignalSpec,
        predicate: _PredicateResult,
        status: str,
        candidate_start: datetime | None,
        candidate_grids: int,
    ) -> dict[str, Any]:
        available_time, _ = _availability(observation, predicate.supporting_items)
        elapsed = (
            int((observation.grid_time - candidate_start).total_seconds() * 1000)
            if candidate_start is not None else None
        )
        return {
            "decision_id": self._decision_id(
                rule_type=spec.rule_type,
                subtype=spec.subtype,
                direction=spec.direction,
                grid_time=observation.grid_time,
            ),
            "run_identity_hash": self.run_identity_hash,
            "rule_version": self.compiled.rule_version,
            "profile": self.compiled.profile,
            "instrument_id": self.instrument_id,
            "trade_date": self.trade_date,
            "session_id": self.session_id,
            "split_id": self.split_id,
            "rule_type": spec.rule_type,
            "subtype": spec.subtype,
            "direction": spec.direction,
            "event_time": observation.grid_time,
            "available_time": available_time,
            "detected_time": available_time,
            "parent_event_id": predicate.parent_event_id,
            "predicate": predicate.truth.value,
            "status": status,
            "candidate_start": candidate_start,
            "confirmation_elapsed_ms": elapsed,
            "consecutive_valid_grids": candidate_grids,
            "supporting_items": list(predicate.supporting_items),
            "member_evidence_refs": list(predicate.evidence_refs),
            "raw_values_json": canonical_json(predicate.raw_values),
            "deviation_directions_json": canonical_json(
                predicate.deviation_directions
            ),
            "base_ready": predicate.base_ready,
            "raw_ready": predicate.raw_ready,
            "step7_asof_ref": self._step7_ref(observation),
            "quality_flags": list(
                self._flags(observation, predicate.supporting_items)
            ),
        }

    def _episode_row(
        self,
        active: Mapping[str, Any],
        *,
        end_time: datetime | None = None,
        first_false_time: datetime | None = None,
        censor_time: datetime | None = None,
        last_valid_time: datetime | None = None,
        end_reason: str | None = None,
        right_censored: bool = False,
    ) -> dict[str, Any]:
        confirmed = active["confirmed_time"]
        observed_end = end_time or censor_time or last_valid_time or confirmed
        observed_duration_ms = max(
            0, int((observed_end - confirmed).total_seconds() * 1000)
        )
        duration_ms = (
            int((end_time - confirmed).total_seconds() * 1000)
            if end_time is not None
            else None
        )
        row = {
            "event_id": active["event_id"],
            "parent_event_id": active.get("parent_event_id"),
            "base_episode_id": active.get("base_episode_id"),
            "run_identity_hash": self.run_identity_hash,
            "rule_version": self.compiled.rule_version,
            "profile": self.compiled.profile,
            "instrument_id": self.instrument_id,
            "trade_date": self.trade_date,
            "session_id": self.session_id,
            "split_id": self.split_id,
            "rule_type": active["rule_type"],
            "subtype": active["subtype"],
            "direction": active["direction"],
            "candidate_start": active.get("candidate_start"),
            "confirmed_time": confirmed,
            "event_time": confirmed,
            "available_time": active.get("available_time"),
            "detected_time": active.get("detected_time"),
            "end_time": end_time,
            "first_false_time": first_false_time,
            "censor_time": censor_time,
            "last_valid_time": last_valid_time,
            "end_reason": end_reason,
            "observed_duration_ms": observed_duration_ms,
            "duration_ms": duration_ms,
            "left_truncated": bool(active.get("left_truncated", False)),
            "right_censored": right_censored,
            "new_start_in_scope": confirmed >= self.scope_start,
            "supporting_items": list(active.get("supporting_items", ())),
            "frozen_baseline_refs": list(active.get("frozen_baseline_refs", ())),
            "member_evidence_refs": list(active.get("member_evidence_refs", ())),
            "step7_asof_ref": active.get("step7_asof_ref"),
            "confidence": None,
            "quality_flags": list(active.get("quality_flags", ())),
        }
        return row

    def _trigger_row(
        self,
        active: Mapping[str, Any],
        *,
        trigger_kind: str,
        confirmed_time: datetime,
    ) -> dict[str, Any]:
        trigger_id = self._trigger_id(
            event_id=active["event_id"],
            trigger_kind=trigger_kind,
            confirmed_time=confirmed_time,
        )
        return {
            "trigger_id": trigger_id,
            "event_id": active["event_id"],
            "parent_event_id": active.get("parent_event_id"),
            "trigger_kind": trigger_kind,
            "run_identity_hash": self.run_identity_hash,
            "rule_version": self.compiled.rule_version,
            "profile": self.compiled.profile,
            "instrument_id": self.instrument_id,
            "trade_date": self.trade_date,
            "session_id": self.session_id,
            "split_id": self.split_id,
            "rule_type": active["rule_type"],
            "subtype": active["subtype"],
            "direction": active["direction"],
            "candidate_start": active.get("candidate_start"),
            "confirmed_time": confirmed_time,
            "trigger_time": confirmed_time,
            "available_time": active.get("available_time"),
            "detected_time": active.get("detected_time"),
            "supporting_items": list(active.get("supporting_items", ())),
            "member_evidence_refs": list(active.get("member_evidence_refs", ())),
            "step7_asof_ref": active.get("step7_asof_ref"),
            "confidence": None,
            "quality_flags": list(active.get("quality_flags", ())),
        }

    def _evidence_rows(
        self,
        *,
        observation: CompositeObservation,
        decision_id: str,
        event_id: str,
        trigger_id: str | None,
        predicate: _PredicateResult,
    ) -> tuple[dict[str, Any], ...]:
        rows = []
        for item_id in predicate.supporting_items:
            raw = observation.raw.get(item_id)
            base = observation.base.get(item_id)
            base_event = (
                base.new_events[-1]
                if base is not None and base.new_events else None
            )
            digest = canonical_hash({
                "run_identity_hash": self.run_identity_hash,
                "event_id": event_id,
                "trigger_id": trigger_id,
                "item_id": item_id,
                "role": "raw_and_base",
            }).removeprefix("sha256:")
            rows.append({
                "evidence_id": f"comp_evidence_{digest[:32]}",
                "run_identity_hash": self.run_identity_hash,
                "composite_event_id": event_id,
                "composite_trigger_id": trigger_id,
                "decision_id": decision_id,
                "evidence_role": "raw_and_base",
                "item_id": item_id,
                "feature_ref": raw.feature_ref if raw is not None else None,
                "value_hash": raw.value_hash if raw is not None else None,
                "audit_hash": raw.audit_hash if raw is not None else None,
                "base_detector_id": base.detector_id if base is not None else None,
                "base_event_id": (
                    base_event.event_id if base_event is not None else None
                ),
                "base_trigger_id": (
                    base_event.trigger_id if base_event is not None else None
                ),
                "evidence_time": (
                    base_event.trigger_time
                    if base_event is not None
                    else observation.grid_time
                ),
                "available_time": _availability(observation, (item_id,))[0],
                "raw_value": raw.value if raw is not None else None,
                "robust_z": (
                    base_event.robust_z if base_event is not None else None
                ),
                "cusum_positive": (
                    base_event.cusum_positive if base_event is not None else None
                ),
                "cusum_negative": (
                    base_event.cusum_negative if base_event is not None else None
                ),
                "baseline_median": base.baseline_median if base is not None else None,
                "baseline_mad": base.baseline_mad if base is not None else None,
                "baseline_scale": (
                    1.4826 * base.baseline_mad
                    if base is not None and base.baseline_mad is not None else None
                ),
                "detector_direction": base.direction if base is not None else None,
                "status": observation.raw.get(item_id).status
                if item_id in observation.raw else "MISSING",
                "quality_flags": list(self._flags(observation, (item_id,))),
            })
        return tuple(rows)

    def _baseline_evidence_rows(
        self,
        *,
        observation: CompositeObservation,
        decision_id: str,
        event_id: str,
        trigger_id: str,
        baselines: Mapping[str, tuple[float | None, float | None]],
    ) -> tuple[dict[str, Any], ...]:
        rows = []
        for item_id, (median, mad) in sorted(baselines.items()):
            evidence_id = self._baseline_evidence_ref(
                event_id=event_id, item_id=item_id,
            )
            raw = observation.raw.get(item_id)
            base = observation.base.get(item_id)
            rows.append({
                "evidence_id": evidence_id,
                "run_identity_hash": self.run_identity_hash,
                "composite_event_id": event_id,
                "composite_trigger_id": trigger_id,
                "decision_id": decision_id,
                "evidence_role": "frozen_baseline",
                "item_id": item_id,
                "feature_ref": raw.feature_ref if raw is not None else None,
                "value_hash": raw.value_hash if raw is not None else None,
                "audit_hash": raw.audit_hash if raw is not None else None,
                "base_detector_id": base.detector_id if base is not None else None,
                "base_event_id": None,
                "base_trigger_id": None,
                "evidence_time": observation.grid_time,
                "available_time": _availability(observation, (item_id,))[0],
                "raw_value": raw.value if raw is not None else None,
                "robust_z": None,
                "cusum_positive": None,
                "cusum_negative": None,
                "baseline_median": median,
                "baseline_mad": mad,
                "baseline_scale": 1.4826 * mad if mad is not None else None,
                "detector_direction": (
                    base.direction if base is not None else None
                ),
                "status": (
                    "AVAILABLE" if median is not None and mad is not None
                    else "BASELINE_UNAVAILABLE"
                ),
                "quality_flags": list(self._flags(observation, (item_id,))),
            })
        return tuple(rows)

    def _baseline_evidence_ref(self, *, event_id: str, item_id: str) -> str:
        digest = canonical_hash({
            "event_id": event_id,
            "item_id": item_id,
            "role": "frozen_baseline",
        }).removeprefix("sha256:")
        return f"comp_evidence_{digest[:32]}"

    def _confirm_event(
        self,
        *,
        observation: CompositeObservation,
        spec: _SignalSpec,
        predicate: _PredicateResult,
        state: _SignalState,
    ) -> DecisionDeltas:
        assert state.candidate_start is not None
        logical_start = (
            predicate.parent_event_id
            if spec.rule_type == "visible_liquidity_recovery_proxy"
            and predicate.parent_event_id is not None
            else time_text(state.candidate_start)
        )
        event_id = self._event_id(
            rule_type=spec.rule_type,
            subtype=spec.subtype,
            direction=spec.direction,
            logical_start=logical_start,
        )
        available_time, detected_time = _availability(
            observation, predicate.supporting_items
        )
        candidate_baselines = dict(state.candidate_baselines)
        frozen_refs = []
        contributors: dict[str, tuple[str, ...]] = {}
        if spec.rule_type == "liquidity_contraction":
            rule = self.compiled.rules[spec.rule_type]
            for group, members in rule.evidence_groups.items():
                contributors[group] = tuple(
                    item_id
                    for item_id, _ in members
                    if item_id in predicate.supporting_items
                )
            frozen_refs = [
                self._baseline_evidence_ref(event_id=event_id, item_id=item_id)
                for item_id in sorted(candidate_baselines)
            ]
        elif (
            spec.rule_type == "visible_liquidity_recovery_proxy"
            and self.parent is not None
        ):
            frozen_refs = [
                self._baseline_evidence_ref(
                    event_id=self.parent.event_id, item_id=item_id,
                )
                for item_id in sorted(self.parent.frozen_baselines)
            ]
        active = {
            "event_id": event_id,
            "parent_event_id": predicate.parent_event_id,
            "base_episode_id": None,
            "rule_type": spec.rule_type,
            "subtype": spec.subtype,
            "direction": spec.direction,
            "candidate_start": state.candidate_start,
            "confirmed_time": observation.grid_time,
            "available_time": available_time,
            "detected_time": detected_time,
            "supporting_items": predicate.supporting_items,
            "member_evidence_refs": predicate.evidence_refs,
            "frozen_baseline_refs": frozen_refs,
            "step7_asof_ref": self._step7_ref(observation),
            "quality_flags": self._flags(observation, predicate.supporting_items),
            "left_truncated": (
                state.candidate_start < self.scope_start
                and observation.grid_time >= self.scope_start
            ),
            "contributors": contributors,
            "candidate_baselines": candidate_baselines,
        }
        state.active_event_id = event_id
        state.active = active
        state.candidate_start = None
        state.candidate_grids = 0
        state.candidate_baselines = {}
        state.first_false_time = None
        state.false_grids = 0
        state.last_valid_time = observation.grid_time
        trigger = self._trigger_row(
            active,
            trigger_kind="confirmed",
            confirmed_time=observation.grid_time,
        )
        decision_id = self._decision_id(
            rule_type=spec.rule_type,
            subtype=spec.subtype,
            direction=spec.direction,
            grid_time=observation.grid_time,
        )
        evidence = self._evidence_rows(
            observation=observation,
            decision_id=decision_id,
            event_id=event_id,
            trigger_id=trigger["trigger_id"],
            predicate=predicate,
        )
        if spec.rule_type == "liquidity_contraction":
            evidence = (
                *evidence,
                *self._baseline_evidence_rows(
                    observation=observation,
                    decision_id=decision_id,
                    event_id=event_id,
                    trigger_id=trigger["trigger_id"],
                    baselines=candidate_baselines,
                ),
            )
        if spec.rule_type == "liquidity_contraction":
            if self.parent is not None and not self.parent.resolved:
                self.parent.censored = True
            self.parent = _LiquidityParent(
                event_id=event_id,
                confirmed_time=observation.grid_time,
                contributors=contributors,
                frozen_baselines=candidate_baselines,
                supporting_items=predicate.supporting_items,
            )
        if (
            spec.rule_type == "visible_liquidity_recovery_proxy"
            and self.parent is not None
        ):
            self.parent.resolved = True
            self.resolved_parent_ids.add(self.parent.event_id)
        self.trigger_count += 1
        self.opened_count += 1
        return DecisionDeltas(
            decisions=(),
            opened_episodes=(self._episode_row(active),),
            triggers=(trigger,),
            evidence=evidence,
        )

    def _close_event(
        self,
        *,
        observation: CompositeObservation,
        state: _SignalState,
        reason: str,
    ) -> DecisionDeltas:
        if state.active is None:
            return DecisionDeltas()
        active = state.active
        censored = reason in {
            "invalid_input", "gap", "session_boundary", "split_boundary", "scope_end",
        }
        row = self._episode_row(
            active,
            end_time=None if censored else observation.grid_time,
            first_false_time=state.first_false_time,
            censor_time=observation.grid_time if censored else None,
            last_valid_time=state.last_valid_time,
            end_reason=reason,
            right_censored=censored,
        )
        if (
            active["rule_type"] == "liquidity_contraction"
            and self.parent is not None
            and self.parent.event_id == active["event_id"]
        ):
            self.parent.censored = censored
            if censored:
                self.parent = None
        state.active = None
        state.active_event_id = None
        state.first_false_time = None
        state.false_grids = 0
        self.closed_count += 1
        return DecisionDeltas(closed_episodes=(row,))

    def _censor_all(self, observation: CompositeObservation, reason: str) -> DecisionDeltas:
        episodes = []
        evidence = []
        for spec in self.specs:
            state = self.states[spec.key]
            state.candidate_start = None
            state.candidate_grids = 0
            state.candidate_baselines = {}
            state.first_false_time = None
            state.false_grids = 0
            if state.active is not None:
                delta = self._close_event(
                    observation=observation, state=state, reason=reason,
                )
                episodes.extend(delta.closed_episodes)
        for event_id in list(self.active_impact_ids):
            impact = self.impacts[event_id]
            active = {
                "event_id": impact.event_id,
                "parent_event_id": None,
                "base_episode_id": impact.base_episode_id,
                "rule_type": "price_impact",
                "subtype": impact.subtype,
                "direction": impact.direction,
                "candidate_start": None,
                "confirmed_time": impact.confirmed_time,
                "available_time": None,
                "detected_time": None,
                "supporting_items": ("price_move_fast",),
                "member_evidence_refs": (),
                "frozen_baseline_refs": (),
                "step7_asof_ref": None,
                "quality_flags": (),
                "left_truncated": False,
            }
            episodes.append(self._episode_row(
                active,
                censor_time=observation.grid_time,
                last_valid_time=observation.grid_time,
                end_reason=reason,
                right_censored=True,
            ))
            del self.active_impact_ids[event_id]
        if self.parent is not None and not self.parent.resolved:
            self.parent.censored = True
        self.parent = None
        self.impacts.clear()
        self.active_impact_ids.clear()
        self.seen_base_episodes.clear()
        self.seen_base_events.clear()
        return DecisionDeltas(closed_episodes=tuple(episodes), evidence=tuple(evidence))

    def _evaluate(
        self,
        observation: CompositeObservation,
        spec: _SignalSpec,
    ) -> _PredicateResult:
        if not observation.audit_valid:
            return _PredicateResult(Truth.UNAVAILABLE, status="AUDIT_UNAVAILABLE")
        rule = self.compiled.rules[spec.rule_type]
        if spec.rule_type == "directional_pressure":
            return _evaluate_directional(observation, rule, spec.direction)
        if spec.rule_type == "pressure_price_divergence_proxy":
            return _evaluate_divergence(observation, rule, spec.direction)
        if spec.rule_type == "cross_scale_divergence":
            return _evaluate_cross_scale(
                observation, rule, spec.subtype, spec.direction,
            )
        if spec.rule_type == "activity_change":
            return _evaluate_activity(observation, rule, spec.direction)
        if spec.rule_type == "liquidity_contraction":
            return _evaluate_liquidity(observation, rule)
        if spec.rule_type == "visible_liquidity_recovery_proxy":
            parent_age = (
                observation.grid_time - self.parent.confirmed_time
                if self.parent is not None else None
            )
            return _evaluate_recovery(
                observation, rule, self.parent, parent_age,
            )
        raise CompositeConfigError(f"unsupported pure-state rule: {spec.rule_type}")

    def _update_regular_signal(
        self,
        observation: CompositeObservation,
        spec: _SignalSpec,
        predicate: _PredicateResult,
    ) -> DecisionDeltas:
        state = self.states[spec.key]
        rule = self.compiled.rules[spec.rule_type]
        decisions = []
        opened = []
        closed = []
        triggers = []
        evidence = []
        status = "INACTIVE"

        if state.active is not None:
            state.last_valid_time = observation.grid_time
            if predicate.truth == Truth.UNAVAILABLE:
                delta = self._close_event(
                    observation=observation,
                    state=state,
                    reason="invalid_input",
                )
                closed.extend(delta.closed_episodes)
                status = "CENSORED"
            elif predicate.truth == Truth.TRUE:
                state.first_false_time = None
                state.false_grids = 0
                status = "ACTIVE"
            else:
                if state.first_false_time is None:
                    state.first_false_time = observation.grid_time
                state.false_grids += 1
                if (
                    observation.grid_time - state.first_false_time
                    >= rule.end_persistence
                ):
                    delta = self._close_event(
                        observation=observation,
                        state=state,
                        reason="natural_end",
                    )
                    closed.extend(delta.closed_episodes)
                    status = "ENDED"
                else:
                    status = "END_PENDING"
        else:
            if predicate.truth == Truth.TRUE:
                if state.candidate_start is None:
                    state.candidate_start = observation.grid_time
                    state.candidate_grids = 0
                    state.candidate_baselines = dict(
                        predicate.candidate_baselines
                    )
                state.candidate_grids += 1
                elapsed = observation.grid_time - state.candidate_start
                if (
                    state.candidate_grids >= rule.minimum_valid_grids
                    and elapsed >= rule.confirmation
                ):
                    delta = self._confirm_event(
                        observation=observation,
                        spec=spec,
                        predicate=predicate,
                        state=state,
                    )
                    opened.extend(delta.opened_episodes)
                    triggers.extend(delta.triggers)
                    evidence.extend(delta.evidence)
                    status = "CONFIRMED"
                else:
                    status = "CANDIDATE"
            elif predicate.truth == Truth.FALSE:
                state.candidate_start = None
                state.candidate_grids = 0
                state.candidate_baselines = {}
                status = "FALSE"
            else:
                state.candidate_start = None
                state.candidate_grids = 0
                state.candidate_baselines = {}
                status = "UNAVAILABLE"
                self.unavailable_count += 1

        decisions.append(self._decision(
            observation=observation,
            spec=spec,
            predicate=predicate,
            status=status,
            candidate_start=state.candidate_start,
            candidate_grids=state.candidate_grids,
        ))
        self.decision_count += 1
        return DecisionDeltas(
            decisions=tuple(decisions),
            opened_episodes=tuple(opened),
            closed_episodes=tuple(closed),
            triggers=tuple(triggers),
            evidence=tuple(evidence),
        )

    def _impact_active_row(
        self,
        impact: _ImpactState,
        *,
        observation: CompositeObservation | None = None,
        left_truncated: bool = False,
    ) -> dict[str, Any]:
        return {
            "event_id": impact.event_id,
            "parent_event_id": None,
            "base_episode_id": impact.base_episode_id,
            "rule_type": "price_impact",
            "subtype": impact.subtype,
            "direction": impact.direction,
            "candidate_start": None,
            "confirmed_time": impact.confirmed_time,
            "available_time": (
                observation.grid_time
                if observation is not None and observation.audit_valid else None
            ),
            "detected_time": (
                observation.grid_time
                if observation is not None and observation.audit_valid else None
            ),
            "supporting_items": ("price_move_fast",),
            "member_evidence_refs": (),
            "frozen_baseline_refs": (),
            "step7_asof_ref": (
                self._step7_ref(observation) if observation is not None else None
            ),
            "quality_flags": (
                self._flags(observation, ("price_move_fast",))
                if observation is not None else ()
            ),
            "left_truncated": left_truncated,
        }

    def _scope_carry_rows(
        self,
        observation: CompositeObservation,
    ) -> tuple[dict[str, Any], ...]:
        rows = []
        for state in self.states.values():
            if state.active is not None:
                active = dict(state.active)
                active["left_truncated"] = True
                rows.append(self._episode_row(active))
        for event_id in self.active_impact_ids:
            impact = self.impacts.get(event_id)
            if impact is not None:
                rows.append(self._episode_row(
                    self._impact_active_row(
                        impact, observation=observation, left_truncated=True,
                    )
                ))
        return tuple(rows)

    def _base_market_direction(self, direction: str) -> str:
        if direction in {"buy", "sell"}:
            return direction
        if direction == "upper":
            return "buy"
        if direction == "lower":
            return "sell"
        raise CompositeConfigError(f"base event direction is unsupported: {direction}")

    def _active_impact_flags(
        self,
        snapshot: BaseEvidenceSnapshot,
        subtype: str,
    ) -> tuple[bool, tuple[str, ...]]:
        if subtype == "persistent_shift":
            return snapshot.cusum_active, ("cusum",)
        if subtype == "point_shock":
            return snapshot.point_active, ("point",)
        return snapshot.discrete_active, ("discrete",)

    def _open_impact(
        self,
        observation: CompositeObservation,
        event: BaseEventEvidence,
        subtype: str,
    ) -> DecisionDeltas:
        base_episode_id = event.episode_id or event.event_id
        if base_episode_id in self.seen_base_episodes:
            return DecisionDeltas()
        self.seen_base_episodes.add(base_episode_id)
        direction = self._base_market_direction(event.direction)
        event_id = self._event_id(
            rule_type="price_impact",
            subtype=subtype,
            direction=direction,
            logical_start=base_episode_id,
        )
        snapshot = observation.base.get("price_move_fast", BaseEvidenceSnapshot())
        _, active_flags = self._active_impact_flags(snapshot, subtype)
        available_time, detected_time = _availability(
            observation, ("price_move_fast",)
        )
        active = {
            "event_id": event_id,
            "parent_event_id": None,
            "base_episode_id": base_episode_id,
            "rule_type": "price_impact",
            "subtype": subtype,
            "direction": direction,
            "candidate_start": None,
            "confirmed_time": observation.grid_time,
            "available_time": available_time,
            "detected_time": detected_time,
            "supporting_items": ("price_move_fast",),
            "member_evidence_refs": (event.evidence_ref,),
            "frozen_baseline_refs": (),
            "step7_asof_ref": self._step7_ref(observation),
            "quality_flags": self._flags(observation, ("price_move_fast",)),
            "left_truncated": False,
        }
        self.impacts[event_id] = _ImpactState(
            event_id=event_id,
            base_episode_id=base_episode_id,
            subtype=subtype,
            direction=direction,
            confirmed_time=observation.grid_time,
            active_flags=active_flags,
        )
        self.active_impact_ids[event_id] = base_episode_id
        trigger = self._trigger_row(
            active,
            trigger_kind="confirmed",
            confirmed_time=observation.grid_time,
        )
        decision_spec = _SignalSpec("price_impact", subtype, direction)
        predicate = _PredicateResult(
            Truth.TRUE,
            supporting_items=("price_move_fast",),
            evidence_refs=(event.evidence_ref,),
            raw_values={"price_move_fast": observation.raw.get(
                "price_move_fast", InputSignal(None)
            ).value},
            deviation_directions={"price_move_fast": direction},
            base_ready=True,
            raw_ready=True,
            status="BASE_EVENT",
        )
        decision = self._decision(
            observation=observation,
            spec=decision_spec,
            predicate=predicate,
            status="CONFIRMED",
            candidate_start=None,
            candidate_grids=1,
        )
        self.decision_count += 1
        evidence = self._evidence_rows(
            observation=observation,
            decision_id=decision["decision_id"],
            event_id=event_id,
            trigger_id=trigger["trigger_id"],
            predicate=predicate,
        )
        self.trigger_count += 1
        self.opened_count += 1
        return DecisionDeltas(
            decisions=(decision,),
            opened_episodes=(self._episode_row(active),),
            triggers=(trigger,),
            evidence=evidence,
        )

    def _impact_followup(
        self,
        observation: CompositeObservation,
        rule: CompiledRule,
        impact: _ImpactState,
    ) -> DecisionDeltas:
        if impact.subtype == "persistent_shift" or impact.persistence_confirmed:
            return DecisionDeltas()
        if observation.grid_time - impact.confirmed_time > rule.maximum_wait:
            return DecisionDeltas()
        slow = observation.raw.get("price_move_slow")
        if slow is None or not slow.is_valid:
            impact.persistence_candidate_start = None
            impact.persistence_grids = 0
            return DecisionDeltas()
        same_sign = (
            float(slow.value) > 0
            if impact.direction == "buy"
            else float(slow.value) < 0
        )
        ticks = (
            float(rule.thresholds["fast_ticks"])
            if self.compiled.profile == "fast"
            else float(rule.thresholds["holding_1h_ticks"])
        )
        follows = same_sign and abs(float(slow.value)) >= ticks
        if not follows:
            impact.persistence_candidate_start = None
            impact.persistence_grids = 0
            return DecisionDeltas()
        if impact.persistence_candidate_start is None:
            impact.persistence_candidate_start = observation.grid_time
        impact.persistence_grids += 1
        confirmation = rule.thresholds["followup_confirmation"]
        if (
            impact.persistence_grids < rule.minimum_valid_grids
            or observation.grid_time - impact.persistence_candidate_start
            < confirmation
        ):
            return DecisionDeltas()

        persistence_event_id = self._event_id(
            rule_type="price_impact",
            subtype="persistence_confirmation",
            direction=impact.direction,
            logical_start=impact.event_id,
        )
        available_time, detected_time = _availability(
            observation, ("price_move_slow",)
        )
        persistence_active = {
            "event_id": persistence_event_id,
            "parent_event_id": impact.event_id,
            "base_episode_id": impact.base_episode_id,
            "rule_type": "price_impact",
            "subtype": "persistence_confirmation",
            "direction": impact.direction,
            "candidate_start": impact.persistence_candidate_start,
            "confirmed_time": observation.grid_time,
            "available_time": available_time,
            "detected_time": detected_time,
            "supporting_items": ("price_move_slow",),
            "member_evidence_refs": (),
            "frozen_baseline_refs": (),
            "step7_asof_ref": self._step7_ref(observation),
            "quality_flags": self._flags(observation, ("price_move_slow",)),
            "left_truncated": False,
        }
        persistence_trigger = self._trigger_row(
            persistence_active,
            trigger_kind="persistence_confirmed",
            confirmed_time=observation.grid_time,
        )
        spec = _SignalSpec(
            "price_impact", "persistence_confirmation", impact.direction,
        )
        predicate = _PredicateResult(
            Truth.TRUE,
            supporting_items=("price_move_slow",),
            evidence_refs=_input_refs(observation, ("price_move_slow",)),
            raw_values={"price_move_slow": slow.value},
            deviation_directions={"price_move_slow": impact.direction},
            raw_ready=True,
            status="CONFIRMED",
        )
        decision = self._decision(
            observation=observation,
            spec=spec,
            predicate=predicate,
            status="CONFIRMED",
            candidate_start=impact.persistence_candidate_start,
            candidate_grids=impact.persistence_grids,
        )
        evidence = self._evidence_rows(
            observation=observation,
            decision_id=decision["decision_id"],
            event_id=persistence_event_id,
            trigger_id=persistence_trigger["trigger_id"],
            predicate=predicate,
        )
        impact.persistence_confirmed = True
        self.decision_count += 1
        self.trigger_count += 1
        persistence_episode = self._episode_row(
            persistence_active,
            end_time=observation.grid_time,
            end_reason="confirmation_complete",
        )
        self.closed_count += 1
        return DecisionDeltas(
            decisions=(decision,),
            closed_episodes=(persistence_episode,),
            triggers=(persistence_trigger,),
            evidence=evidence,
        )

    def _update_impacts(self, observation: CompositeObservation) -> DecisionDeltas:
        snapshot = observation.base.get("price_move_fast")
        opened = []
        closed = []
        decisions = []
        triggers = []
        evidence = []
        if snapshot is None or not snapshot.valid:
            return DecisionDeltas()
        for event in snapshot.new_events:
            event_key = event.trigger_id or event.event_id
            if event_key in self.seen_base_events:
                continue
            self.seen_base_events.add(event_key)
            subtype = (
                "point_shock"
                if event.event_type in {"POINT_SHOCK", "STRONG_STRUCTURAL_EVENT"}
                else "discrete_change"
                if event.event_type == "DISCRETE_CHANGE"
                else "persistent_shift"
                if event.event_type == "PERSISTENT_SHIFT"
                else None
            )
            if subtype is None:
                continue
            delta = self._open_impact(observation, event, subtype)
            opened.extend(delta.opened_episodes)
            decisions.extend(delta.decisions)
            triggers.extend(delta.triggers)
            evidence.extend(delta.evidence)

        rule = self.compiled.rules.get("price_impact")
        if rule is None:
            return DecisionDeltas(
                decisions=tuple(decisions),
                opened_episodes=tuple(opened),
                triggers=tuple(triggers),
                evidence=tuple(evidence),
            )
        active_ids = set(snapshot.active_episode_ids)
        for event_id, base_episode_id in list(self.active_impact_ids.items()):
            if base_episode_id not in active_ids:
                impact = self.impacts[event_id]
                active = {
                    "event_id": impact.event_id,
                    "parent_event_id": None,
                    "base_episode_id": impact.base_episode_id,
                    "rule_type": "price_impact",
                    "subtype": impact.subtype,
                    "direction": impact.direction,
                    "candidate_start": None,
                    "confirmed_time": impact.confirmed_time,
                    "available_time": snapshot.available_time,
                    "detected_time": snapshot.available_time,
                    "supporting_items": ("price_move_fast",),
                    "member_evidence_refs": (),
                    "frozen_baseline_refs": (),
                    "step7_asof_ref": self._step7_ref(observation),
                    "quality_flags": self._flags(observation, ("price_move_fast",)),
                    "left_truncated": False,
                }
                closed.append(self._episode_row(
                    active,
                    end_time=observation.grid_time,
                    end_reason="base_episode_ended",
                ))
                del self.active_impact_ids[event_id]
        for impact in self.impacts.values():
            delta = self._impact_followup(observation, rule, impact)
            decisions.extend(delta.decisions)
            opened.extend(delta.opened_episodes)
            closed.extend(delta.closed_episodes)
            triggers.extend(delta.triggers)
            evidence.extend(delta.evidence)
        return DecisionDeltas(
            decisions=tuple(decisions),
            opened_episodes=tuple(opened),
            closed_episodes=tuple(closed),
            triggers=tuple(triggers),
            evidence=tuple(evidence),
        )

    def update(self, observation: CompositeObservation) -> DecisionDeltas:
        """Advance every rule by exactly one grid."""
        if (
            observation.instrument_id != self.instrument_id
            or observation.trade_date != self.trade_date
            or observation.session_id != self.session_id
            or observation.split_id != self.split_id
        ):
            raise CompositeConfigError("observation partition does not match processor")
        grid_time = observation.grid_time.astimezone(UTC)
        in_replay_range = self.pre_scope_replay_start <= grid_time < self.scope_end
        at_scope_end = (
            observation.boundary_reason == "scope_end"
            and grid_time == self.scope_end
        )
        if not in_replay_range and not at_scope_end:
            raise CompositeConfigError(
                "observation grid is outside the authorized replay range"
            )
        if self.last_grid_time is not None and grid_time <= self.last_grid_time:
            raise CompositeConfigError("observation grids must increase strictly")
        self.last_grid_time = grid_time
        carry_rows = ()
        if not self.scope_entered and grid_time >= self.scope_start:
            self.scope_entered = True
            carry_rows = self._scope_carry_rows(observation)
        if observation.boundary_reason is not None:
            censored = self._censor_all(observation, observation.boundary_reason)
            return DecisionDeltas(
                decisions=censored.decisions,
                opened_episodes=carry_rows,
                closed_episodes=censored.closed_episodes,
                triggers=censored.triggers,
                evidence=censored.evidence,
                expired_parent_refs=censored.expired_parent_refs,
            )
        just_expired = None
        if self.parent is not None and not self.parent.resolved:
            recovery_rule = self.compiled.rules.get(
                "visible_liquidity_recovery_proxy"
            )
            if (
                recovery_rule is not None
                and recovery_rule.maximum_parent_age is not None
                and grid_time - self.parent.confirmed_time
                > recovery_rule.maximum_parent_age
                and not self.parent.expired
            ):
                self.parent.expired = True
                just_expired = self.parent.event_id
                self.expired_parent_count += 1

        predicates = {
            spec.key: self._evaluate(observation, spec)
            for spec in self.specs
        }
        deltas: list[DecisionDeltas] = []
        # A valid opposite condition ends an active direction immediately; its
        # replacement still has to earn a complete confirmation.
        for spec in self.specs:
            state = self.states[spec.key]
            if state.active is None:
                continue
            opposite = _opposite_direction(spec.direction)
            if opposite is None:
                continue
            opposite_spec = _SignalSpec(spec.rule_type, spec.subtype, opposite)
            if predicates[opposite_spec.key].truth == Truth.TRUE:
                deltas.append(self._close_event(
                    observation=observation,
                    state=state,
                    reason="direction_changed",
                ))
        for spec in self.specs:
            deltas.append(self._update_regular_signal(
                observation, spec, predicates[spec.key],
            ))
        deltas.append(self._update_impacts(observation))
        grid_opened = tuple(
            row for delta in deltas for row in delta.opened_episodes
        )
        expired = (just_expired,) if just_expired is not None else ()
        return DecisionDeltas(
            decisions=tuple(
                row for delta in deltas for row in delta.decisions
            ),
            opened_episodes=(*carry_rows, *grid_opened),
            closed_episodes=tuple(
                row for delta in deltas for row in delta.closed_episodes
            ),
            triggers=tuple(
                row for delta in deltas for row in delta.triggers
            ),
            evidence=tuple(
                row for delta in deltas for row in delta.evidence
            ),
            expired_parent_refs=expired,
        )

    def snapshot(self) -> dict[str, Any]:
        """Return a JSON-safe checkpoint for exact continuation."""
        return _json_safe({
            "schema_version": COMPOSITE_STATE_SCHEMA_VERSION,
            "checkpoint_schema_version": COMPOSITE_CHECKPOINT_SCHEMA_VERSION,
            "run_identity_hash": self.run_identity_hash,
            "config_hash": self.resolved.config_hash,
            "rules_hash": self.compiled.rules_hash,
            "profile": self.compiled.profile,
            "instrument_id": self.instrument_id,
            "trade_date": self.trade_date,
            "session_id": self.session_id,
            "split_id": self.split_id,
            "scope_start": self.scope_start,
            "scope_end": self.scope_end,
            "pre_scope_replay_start": self.pre_scope_replay_start,
            "last_grid_time": self.last_grid_time,
            "states": {
                canonical_json(list(key)): state
                for key, state in self.states.items()
            },
            "parent": self.parent,
            "resolved_parent_ids": self.resolved_parent_ids,
            "seen_base_episodes": self.seen_base_episodes,
            "seen_base_events": self.seen_base_events,
            "impacts": self.impacts,
            "active_impact_ids": self.active_impact_ids,
            "scope_entered": self.scope_entered,
            "counts": {
                "decisions": self.decision_count,
                "triggers": self.trigger_count,
                "opened": self.opened_count,
                "closed": self.closed_count,
                "expired_parents": self.expired_parent_count,
                "unavailable": self.unavailable_count,
            },
        })

    @classmethod
    def restore(
        cls,
        state: Mapping[str, Any],
        *,
        resolved: ResolvedCompositeConfig,
        compiled: CompiledRules,
    ) -> CompositeProcessor:
        if state.get("schema_version") != COMPOSITE_STATE_SCHEMA_VERSION:
            raise CompositeCheckpointError("unsupported composite processor state schema")
        if state.get("checkpoint_schema_version") != COMPOSITE_CHECKPOINT_SCHEMA_VERSION:
            raise CompositeCheckpointError("unsupported composite checkpoint schema")
        if state.get("config_hash") != resolved.config_hash:
            raise CompositeCheckpointError("composite checkpoint config hash changed")
        if state.get("rules_hash") != resolved.rules_hash:
            raise CompositeCheckpointError("composite checkpoint rules hash changed")
        if state.get("profile") != compiled.profile:
            raise CompositeCheckpointError("composite checkpoint profile changed")
        processor = cls(
            resolved=resolved,
            compiled=compiled,
            run_identity_hash=required_text(
                state.get("run_identity_hash"), "checkpoint.run_identity_hash"
            ),
            instrument_id=required_text(
                state.get("instrument_id"), "checkpoint.instrument_id"
            ),
            trade_date=required_text(state.get("trade_date"), "checkpoint.trade_date"),
            session_id=required_text(state.get("session_id"), "checkpoint.session_id"),
            split_id=required_text(state.get("split_id"), "checkpoint.split_id"),
            scope_start=iso_time(state.get("scope_start"), "checkpoint.scope_start"),
            scope_end=iso_time(state.get("scope_end"), "checkpoint.scope_end"),
            pre_scope_replay_start=iso_time(
                state.get("pre_scope_replay_start"),
                "checkpoint.pre_scope_replay_start",
            ),
        )
        processor.last_grid_time = _parse_time(
            state.get("last_grid_time"), "checkpoint.last_grid_time"
        )
        raw_states = state.get("states")
        if not isinstance(raw_states, Mapping):
            raise CompositeCheckpointError("checkpoint.states must be an object")
        restored_states: dict[tuple[str, str, str], _SignalState] = {}
        for raw_key, raw_value in raw_states.items():
            if isinstance(raw_key, str):
                try:
                    key = tuple(json.loads(raw_key))
                except json.JSONDecodeError as exc:
                    raise CompositeCheckpointError(
                        "checkpoint signal key is invalid"
                    ) from exc
            else:
                key = tuple(raw_key)
            if len(key) != 3 or not isinstance(raw_value, Mapping):
                raise CompositeCheckpointError("checkpoint signal state is invalid")
            signal_state = _SignalState(
                candidate_start=_parse_time(
                    raw_value.get("candidate_start"),
                    "checkpoint.candidate_start",
                ),
                candidate_grids=int(raw_value.get("candidate_grids", 0)),
                candidate_baselines={
                    str(item): (value[0], value[1])
                    for item, value in raw_value.get(
                        "candidate_baselines", {}
                    ).items()
                },
                first_false_time=_parse_time(
                    raw_value.get("first_false_time"),
                    "checkpoint.first_false_time",
                ),
                false_grids=int(raw_value.get("false_grids", 0)),
                active_event_id=raw_value.get("active_event_id"),
                active=_restore_active_event(raw_value.get("active")),
                last_valid_time=_parse_time(
                    raw_value.get("last_valid_time"),
                    "checkpoint.last_valid_time",
                ),
                left_truncated=bool(raw_value.get("left_truncated", False)),
            )
            restored_states[tuple(str(item) for item in key)] = signal_state
        missing = set(processor.states) - set(restored_states)
        unknown = set(restored_states) - set(processor.states)
        if missing or unknown:
            raise CompositeCheckpointError(
                f"checkpoint signal set mismatch; missing={sorted(missing)}, "
                f"unknown={sorted(unknown)}"
            )
        processor.states = restored_states
        raw_parent = state.get("parent")
        if raw_parent is not None:
            if not isinstance(raw_parent, Mapping):
                raise CompositeCheckpointError("checkpoint.parent must be an object")
            processor.parent = _LiquidityParent(
                event_id=required_text(
                    raw_parent.get("event_id"), "checkpoint.parent.event_id"
                ),
                confirmed_time=iso_time(
                    raw_parent.get("confirmed_time"),
                    "checkpoint.parent.confirmed_time",
                ),
                contributors={
                    str(group): tuple(str(item) for item in items)
                    for group, items in raw_parent.get("contributors", {}).items()
                },
                frozen_baselines={
                    str(item): (value[0], value[1])
                    for item, value in raw_parent.get(
                        "frozen_baselines", {}
                    ).items()
                },
                supporting_items=tuple(
                    str(item) for item in raw_parent.get("supporting_items", [])
                ),
                resolved=bool(raw_parent.get("resolved", False)),
                censored=bool(raw_parent.get("censored", False)),
                expired=bool(raw_parent.get("expired", False)),
            )
        processor.resolved_parent_ids = {
            str(item) for item in state.get("resolved_parent_ids", [])
        }
        processor.seen_base_episodes = {
            str(item) for item in state.get("seen_base_episodes", [])
        }
        processor.seen_base_events = {
            str(item) for item in state.get("seen_base_events", [])
        }
        raw_impacts = state.get("impacts", {})
        if not isinstance(raw_impacts, Mapping):
            raise CompositeCheckpointError("checkpoint.impacts must be an object")
        processor.impacts = {
            str(event_id): _ImpactState(
                event_id=required_text(
                    value.get("event_id"), "checkpoint.impact.event_id"
                ),
                base_episode_id=required_text(
                    value.get("base_episode_id"),
                    "checkpoint.impact.base_episode_id",
                ),
                subtype=required_text(
                    value.get("subtype"), "checkpoint.impact.subtype"
                ),
                direction=required_text(
                    value.get("direction"), "checkpoint.impact.direction"
                ),
                confirmed_time=iso_time(
                    value.get("confirmed_time"),
                    "checkpoint.impact.confirmed_time",
                ),
                active_flags=tuple(
                    str(item) for item in value.get("active_flags", [])
                ),
                persistence_candidate_start=_parse_time(
                    value.get("persistence_candidate_start"),
                    "checkpoint.impact.persistence_candidate_start",
                ),
                persistence_grids=int(value.get("persistence_grids", 0)),
                persistence_confirmed=bool(
                    value.get("persistence_confirmed", False)
                ),
            )
            for event_id, value in raw_impacts.items()
            if isinstance(value, Mapping)
        }
        processor.active_impact_ids = {
            str(key): str(value)
            for key, value in state.get("active_impact_ids", {}).items()
        }
        processor.scope_entered = bool(state.get("scope_entered", False))
        counts = state.get("counts", {})
        processor.decision_count = int(counts.get("decisions", 0))
        processor.trigger_count = int(counts.get("triggers", 0))
        processor.opened_count = int(counts.get("opened", 0))
        processor.closed_count = int(counts.get("closed", 0))
        processor.expired_parent_count = int(counts.get("expired_parents", 0))
        processor.unavailable_count = int(counts.get("unavailable", 0))
        return processor


def _restore_active_event(value: Any) -> dict[str, Any] | None:
    if value is None:
        return None
    if not isinstance(value, Mapping):
        raise CompositeCheckpointError("checkpoint active event must be an object or null")
    restored = dict(value)
    for key in ("candidate_start", "confirmed_time"):
        restored[key] = _parse_time(value.get(key), f"checkpoint.active.{key}")
    for key in ("available_time", "detected_time"):
        restored[key] = _parse_time(value.get(key), f"checkpoint.active.{key}")
    restored["last_valid_time"] = _parse_time(
        value.get("last_valid_time"), "checkpoint.active.last_valid_time"
    )
    for key in (
        "supporting_items",
        "member_evidence_refs",
        "frozen_baseline_refs",
        "quality_flags",
    ):
        restored[key] = tuple(str(item) for item in value.get(key, []))
    return restored
