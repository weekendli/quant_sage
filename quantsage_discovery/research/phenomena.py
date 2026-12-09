"""Label-free phenomenon discovery over causal feature, event and regime facts."""

from __future__ import annotations

import argparse
import hashlib
import json
import math
from bisect import bisect_right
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

from .detectors.common import (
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
from .phenomenon_schemas import (
    PHENOMENON_EVIDENCE_SCHEMA,
    PHENOMENON_EVIDENCE_SCHEMA_VERSION,
    PHENOMENON_MANIFEST_SCHEMA_VERSION,
    PHENOMENON_QUALITY_SCHEMA_VERSION,
    PHENOMENON_REGISTRY_SCHEMA_VERSION,
    empty_phenomenon_evidence,
)

SCHEMA_VERSION = "phenomenon_discovery_v1"
CARD_SCHEMA_VERSION = "phenomenon_card_v1"
CODE_REVISION = "phenomenon_discovery_v1"
DETECTOR_KINDS = {
    "tail_anomaly",
    "divergence",
    "conditional_contrast",
    "residual_structure",
}
OBSERVABLE_ROLES = {"feature", "event", "regime"}
_FEATURE_SCHEMA_VERSION = "feature_values_v1"
_EVENT_SCHEMA_VERSION = "event_episode_table_v1"
_REGIME_SCHEMA_VERSION = "regime_state_table_v1"


class PhenomenonConfigError(DetectorConfigError):
    code = "INVALID_PHENOMENON_CONFIG"


class PhenomenonDependencyError(DetectorConfigError):
    code = "PHENOMENON_DEPENDENCY_MISSING"


class PhenomenonResourceError(DetectorConfigError):
    code = "PHENOMENON_RESOURCE_BUDGET_EXCEEDED"


def _runtime_code_revision() -> str:
    digest = hashlib.sha256()
    for path in sorted((
        Path(__file__),
        Path(__file__).with_name("phenomenon_schemas.py"),
    )):
        digest.update(path.name.encode("utf-8"))
        digest.update(b"\0")
        digest.update(path.read_bytes())
        digest.update(b"\0")
    return f"{CODE_REVISION}+source:{digest.hexdigest()[:16]}"


@dataclass(frozen=True)
class ObservableInput:
    observable_id: str
    role: str
    artifact: ArtifactRef
    item_id: str | None
    value_column: str | None
    state_column: str | None


@dataclass(frozen=True)
class DetectorSpec:
    detector_id: str
    kind: str
    parameters: Mapping[str, Any]


@dataclass(frozen=True)
class ResolvedPhenomenonConfig:
    config: Mapping[str, Any]
    inputs: Mapping[str, ObservableInput]
    detectors: tuple[DetectorSpec, ...]
    config_hash: str


@dataclass(frozen=True)
class ObservableFact:
    fact_id: str
    observable_id: str
    observable_role: str
    instrument_id: str
    trade_date: str
    session_id: str
    event_time: datetime
    available_time: datetime | None
    detected_time: datetime | None
    value: float | None
    state: str | None
    source_artifact_id: str
    source_content_hash: str
    quality_flags: tuple[str, ...]
    details: Mapping[str, Any]

    @property
    def partition(self) -> tuple[str, str, str]:
        return self.instrument_id, self.trade_date, self.session_id


@dataclass
class CandidateWindow:
    kind: str
    detector_ids: set[str]
    observable_ids: tuple[str, ...]
    partition: tuple[str, str, str]
    start: datetime
    end: datetime
    facts: list[ObservableFact]
    controls: list[ObservableFact]
    summary: dict[str, Any]
    seasonal: bool = False


def _strict_hash(value: Any, path: str) -> str:
    text = required_text(value, path)
    if len(text) != 71 or not text.startswith("sha256:"):
        raise PhenomenonConfigError(f"{path} must be sha256:<64 lowercase hex>")
    if any(char not in "0123456789abcdef" for char in text.removeprefix("sha256:")):
        raise PhenomenonConfigError(f"{path} must be sha256:<64 lowercase hex>")
    return text


def _verify_split_ref(split_ref: Mapping[str, str]) -> None:
    path = artifact_path(split_ref["uri"])
    if not path.is_file():
        raise PhenomenonDependencyError(f"frozen split artifact is missing: {path}")
    if hash_path(path) != split_ref["content_hash"]:
        raise PhenomenonDependencyError("frozen split artifact hash changed")
    try:
        document = json.loads(path.read_text(encoding="utf-8"))
    except (OSError, json.JSONDecodeError) as exc:
        raise PhenomenonDependencyError(f"frozen split artifact is invalid: {exc}") from exc
    if document.get("split_id") != split_ref["split_id"]:
        raise PhenomenonDependencyError(
            "split_ref.split_id disagrees with the frozen split artifact"
        )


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
    try:
        ref = ArtifactRef.from_dict(document)
    except ValueError as exc:
        raise PhenomenonConfigError(f"{path} is invalid: {exc}") from exc
    _strict_hash(ref.content_hash, f"{path}.content_hash")
    return ref


def _resolve_input(value: Any, path: str) -> ObservableInput:
    document = require_object(
        value,
        required={"observable_id", "role", "artifact_ref"},
        optional={"item_id", "value_column", "state_column"},
        path=path,
    )
    role = required_text(document["role"], f"{path}.role")
    if role not in OBSERVABLE_ROLES:
        raise PhenomenonConfigError(
            f"{path}.role must be one of {sorted(OBSERVABLE_ROLES)}"
        )
    ref = _artifact_ref(document["artifact_ref"], f"{path}.artifact_ref")
    expected = {
        "feature": {"feature_values"},
        "event": {"event_episode_table", "event_trigger_table"},
        "regime": {"regime_state_table"},
    }[role]
    if ref.artifact_type not in expected:
        raise PhenomenonConfigError(
            f"{path}.artifact_ref.artifact_type must be one of {sorted(expected)}"
        )
    expected_schema = {
        "feature_values": "feature_values_v1",
        "event_episode_table": "event_episode_table_v1",
        "event_trigger_table": "event_trigger_table_v1",
        "regime_state_table": "regime_state_table_v1",
    }[ref.artifact_type]
    if ref.schema_version != expected_schema:
        raise PhenomenonConfigError(
            f"{path}.artifact_ref.schema_version must be {expected_schema}"
        )
    return ObservableInput(
        observable_id=required_text(document["observable_id"], f"{path}.observable_id"),
        role=role,
        artifact=ref,
        item_id=(
            required_text(document["item_id"], f"{path}.item_id")
            if "item_id" in document else None
        ),
        value_column=(
            required_text(document["value_column"], f"{path}.value_column")
            if "value_column" in document else None
        ),
        state_column=(
            required_text(document["state_column"], f"{path}.state_column")
            if "state_column" in document else None
        ),
    )


def _resolve_detector(value: Any, path: str) -> DetectorSpec:
    base = {
        "detector_id",
        "kind",
    }
    if not isinstance(value, Mapping):
        raise PhenomenonConfigError(f"{path} must be an object")
    kind = required_text(value.get("kind"), f"{path}.kind")
    if kind not in DETECTOR_KINDS:
        raise PhenomenonConfigError(
            f"{path}.kind must be one of {sorted(DETECTOR_KINDS)}"
        )
    allowed = {
        "tail_anomaly": {
            "observable", "direction", "threshold",
            "min_consecutive_grids", "max_gap",
        },
        "divergence": {
            "left_observable", "right_observable", "left_operator",
            "left_threshold", "right_abs_max", "min_consecutive_grids",
            "max_alignment_gap", "max_gap",
        },
        "conditional_contrast": {
            "condition_observable", "condition_operator", "condition_threshold",
            "outcome_observable", "direction", "minimum_group_size",
            "minimum_effect",
        },
        "residual_structure": {
            "observable", "abs_threshold", "min_consecutive_grids", "max_gap",
        },
    }[kind]
    document = require_object(
        value,
        required=base | (allowed & value.keys()),
        optional=allowed - value.keys(),
        path=path,
    )
    for required in allowed:
        if required not in document:
            raise PhenomenonConfigError(f"{path} is missing fields: {required}")
    normalized = dict(document)
    normalized["detector_id"] = required_text(
        normalized["detector_id"], f"{path}.detector_id"
    )
    for name in (
        "observable", "left_observable", "right_observable",
        "condition_observable", "outcome_observable",
    ):
        if name in normalized:
            normalized[name] = required_text(normalized[name], f"{path}.{name}")
    for name in ("min_consecutive_grids", "minimum_group_size"):
        if name in normalized:
            normalized[name] = strict_int(normalized[name], f"{path}.{name}", minimum=1)
    for name in (
        "threshold", "left_threshold", "right_abs_max",
        "condition_threshold", "minimum_effect", "abs_threshold",
    ):
        if name in normalized:
            normalized[name] = _finite_number(normalized[name], f"{path}.{name}")
    for name in ("max_gap", "max_alignment_gap"):
        if name in normalized:
            value = normalized[name]
            if type(value) is int and value > 0:
                normalized[name] = timedelta(microseconds=value)
            else:
                normalized[name] = normalize_duration(value, f"{path}.{name}")
    if kind == "tail_anomaly" and normalized["direction"] not in {"lower", "upper"}:
        raise PhenomenonConfigError(f"{path}.direction must be lower or upper")
    if kind == "conditional_contrast":
        if normalized["direction"] not in {"higher", "lower"}:
            raise PhenomenonConfigError(f"{path}.direction must be higher or lower")
        if normalized["condition_operator"] not in {"lt", "le", "gt", "ge", "eq", "ne"}:
            raise PhenomenonConfigError(f"{path}.condition_operator is unsupported")
    if kind == "divergence" and normalized["left_operator"] not in {
        "lt", "le", "gt", "ge",
    }:
        raise PhenomenonConfigError(f"{path}.left_operator is unsupported")
    return DetectorSpec(
        detector_id=normalized["detector_id"],
        kind=kind,
        parameters=normalized,
    )


def _finite_number(value: Any, path: str) -> float:
    if isinstance(value, bool) or not isinstance(value, (int, float)):
        raise PhenomenonConfigError(f"{path} must be a finite number")
    number = float(value)
    if not math.isfinite(number):
        raise PhenomenonConfigError(f"{path} must be a finite number")
    return number


def _resolve_phenomenon_config(
    document: Mapping[str, Any],
) -> ResolvedPhenomenonConfig:
    """Resolve the strict `phenomenon_discovery_v1` configuration."""
    if not isinstance(document, Mapping):
        raise PhenomenonConfigError("phenomenon config must be an object")
    if "phenomenon_discovery" in document and set(document) != {"phenomenon_discovery"}:
        raise PhenomenonConfigError(
            "phenomenon_discovery must be the only root configuration field"
        )
    raw = document.get("phenomenon_discovery", document)
    raw = require_object(
        raw,
        required={
            "schema_version", "enabled", "split_ref", "scope", "inputs",
            "detectors", "deduplication", "availability_mode",
            "unknown_availability_policy", "missing_dependencies", "resource_budget",
        },
        optional={"minimum_independent_days"},
        path="phenomenon_discovery",
    )
    if raw["schema_version"] != SCHEMA_VERSION:
        raise PhenomenonConfigError(
            f"phenomenon_discovery.schema_version must be {SCHEMA_VERSION}"
        )
    if not strict_bool(raw["enabled"], "phenomenon_discovery.enabled"):
        raise PhenomenonConfigError("phenomenon_discovery.enabled must be true")
    if raw["availability_mode"] != "research_only":
        raise PhenomenonConfigError("availability_mode must be research_only")
    if raw["unknown_availability_policy"] != "event_time_replay":
        raise PhenomenonConfigError(
            "unknown_availability_policy must be event_time_replay"
        )
    if raw["missing_dependencies"] != "error":
        raise PhenomenonConfigError("missing_dependencies must be error")
    split_ref = require_object(
        raw["split_ref"],
        required={"uri", "content_hash", "split_id"},
        path="phenomenon_discovery.split_ref",
    )
    split_ref = {
        "uri": required_text(split_ref["uri"], "split_ref.uri"),
        "content_hash": _strict_hash(split_ref["content_hash"], "split_ref.content_hash"),
        "split_id": required_text(split_ref["split_id"], "split_ref.split_id"),
    }
    _verify_split_ref(split_ref)
    scope = normalize_scope(raw["scope"], path="phenomenon_discovery.scope")
    inputs_raw = raw["inputs"]
    if not isinstance(inputs_raw, list) or not inputs_raw:
        raise PhenomenonConfigError("phenomenon_discovery.inputs must be non-empty")
    inputs = [
        _resolve_input(item, f"phenomenon_discovery.inputs[{index}]")
        for index, item in enumerate(inputs_raw)
    ]
    if len({item.observable_id for item in inputs}) != len(inputs):
        raise PhenomenonConfigError("observable_id values must be unique")
    input_ids = {item.observable_id for item in inputs}
    detectors_raw = raw["detectors"]
    if not isinstance(detectors_raw, list) or not detectors_raw:
        raise PhenomenonConfigError("phenomenon_discovery.detectors must be non-empty")
    detectors = [
        _resolve_detector(item, f"phenomenon_discovery.detectors[{index}]")
        for index, item in enumerate(detectors_raw)
    ]
    if len({item.detector_id for item in detectors}) != len(detectors):
        raise PhenomenonConfigError("detector_id values must be unique")
    for detector in detectors:
        referenced = {
            detector.parameters[name]
            for name in (
                "observable", "left_observable", "right_observable",
                "condition_observable", "outcome_observable",
            )
            if name in detector.parameters
        }
        missing = referenced - input_ids
        if missing:
            raise PhenomenonDependencyError(
                f"detector {detector.detector_id} references unknown observables: "
                f"{sorted(missing)}"
            )
    dedup = require_object(
        raw["deduplication"],
        required={"overlap_fraction"},
        optional={"merge_gap", "merge_gap_us"},
        path="phenomenon_discovery.deduplication",
    )
    overlap = _finite_number(
        dedup["overlap_fraction"], "deduplication.overlap_fraction"
    )
    if not 0 < overlap <= 1:
        raise PhenomenonConfigError("deduplication.overlap_fraction must be in (0,1]")
    if ("merge_gap" in dedup) == ("merge_gap_us" in dedup):
        raise PhenomenonConfigError(
            "deduplication must contain exactly one of merge_gap or merge_gap_us"
        )
    merge_gap = (
        normalize_duration(dedup["merge_gap"], "deduplication.merge_gap")
        if "merge_gap" in dedup
        else timedelta(
            microseconds=strict_int(
                dedup["merge_gap_us"],
                "deduplication.merge_gap_us",
                minimum=1,
            )
        )
    )
    budget = require_object(
        raw["resource_budget"],
        required={"max_rows", "max_candidates", "max_evidence_members"},
        path="phenomenon_discovery.resource_budget",
    )
    resource_budget = {
        name: strict_int(value, f"resource_budget.{name}", minimum=1)
        for name, value in budget.items()
    }
    minimum_days = strict_int(
        raw.get("minimum_independent_days", 1),
        "phenomenon_discovery.minimum_independent_days",
        minimum=1,
    )
    normalized = {
        "schema_version": SCHEMA_VERSION,
        "enabled": True,
        "split_ref": split_ref,
        "scope": scope,
        "inputs": [
            {
                "observable_id": item.observable_id,
                "role": item.role,
                "artifact_ref": item.artifact.to_dict(),
                **({
                    "item_id": item.item_id,
                } if item.item_id is not None else {}),
                **({
                    "value_column": item.value_column,
                } if item.value_column is not None else {}),
                **({
                    "state_column": item.state_column,
                } if item.state_column is not None else {}),
            }
            for item in inputs
        ],
        "detectors": [
            {
                **dict(item.parameters),
                **({
                    "max_gap": (
                        int(item.parameters["max_gap"].total_seconds() * 1_000_000)
                    )
                } if "max_gap" in item.parameters else {}),
                **({
                    "max_alignment_gap": (
                        int(
                            item.parameters[
                                "max_alignment_gap"
                            ].total_seconds() * 1_000_000
                        )
                    )
                } if "max_alignment_gap" in item.parameters else {}),
            }
            for item in detectors
        ],
        "deduplication": {
            "overlap_fraction": dedup["overlap_fraction"],
            "merge_gap_us": int(merge_gap.total_seconds() * 1_000_000),
        },
        "minimum_independent_days": minimum_days,
        "availability_mode": "research_only",
        "unknown_availability_policy": "event_time_replay",
        "missing_dependencies": "error",
        "resource_budget": resource_budget,
    }
    return ResolvedPhenomenonConfig(
        config=normalized,
        inputs={item.observable_id: item for item in inputs},
        detectors=tuple(detectors),
        config_hash=canonical_hash(normalized),
    )


def resolve_phenomenon_config(
    document: Mapping[str, Any],
) -> ResolvedPhenomenonConfig:
    try:
        return _resolve_phenomenon_config(document)
    except PhenomenonConfigError:
        raise
    except DetectorConfigError as exc:
        raise PhenomenonConfigError(str(exc)) from exc


def _verify_artifact(ref: ArtifactRef) -> ArtifactManifest:
    payload = artifact_path(ref.uri)
    if not payload.is_file():
        raise PhenomenonDependencyError(f"input artifact payload is missing: {payload}")
    if hash_path(payload) != ref.content_hash:
        raise PhenomenonDependencyError(
            f"input artifact content hash changed: {ref.artifact_id}"
        )
    if not ref.manifest_uri:
        raise PhenomenonDependencyError(
            f"input artifact has no manifest URI: {ref.artifact_id}"
        )
    manifest_path = artifact_path(ref.manifest_uri)
    if not manifest_path.is_file():
        raise PhenomenonDependencyError(
            f"input artifact manifest is missing: {manifest_path}"
        )
    try:
        manifest = ArtifactManifest.from_dict(
            json.loads(manifest_path.read_text(encoding="utf-8"))
        )
    except Exception as exc:
        raise PhenomenonDependencyError(
            f"input artifact manifest is invalid: {exc}"
        ) from exc
    for name, expected in (
        ("artifact_id", ref.artifact_id),
        ("artifact_type", ref.artifact_type),
        ("schema_version", ref.schema_version),
        ("uri", ref.uri),
        ("content_hash", ref.content_hash),
    ):
        if getattr(manifest, name) != expected:
            raise PhenomenonDependencyError(
                f"input artifact manifest {name} disagrees with artifact_ref"
            )
    return manifest


def _parquet_columns(path: Path) -> set[str]:
    try:
        return set(pq.read_schema(path).names)
    except Exception as exc:
        raise PhenomenonDependencyError(
            f"cannot read input Parquet schema: {exc}"
        ) from exc


def _fact_id(
    *,
    observable_id: str,
    partition: tuple[str, str, str],
    event_time: datetime,
    value: float | None,
    state: str | None,
) -> str:
    digest = canonical_hash({
        "observable_id": observable_id,
        "partition": partition,
        "event_time": time_text(event_time),
        "value": value,
        "state": state,
    }).removeprefix("sha256:")
    return f"fact_{digest[:32]}"


def _in_scope(
    row: Mapping[str, Any],
    *,
    instrument: str,
    session_id: str,
    start: datetime,
    end: datetime,
    sessions: set[str] | None,
) -> bool:
    event_time = row.get("event_time")
    return (
        isinstance(event_time, datetime)
        and start <= event_time.astimezone(UTC) < end
        and str(row.get("instrument_id")) == instrument
        and (sessions is None or session_id in sessions)
    )


def load_observable_facts(
    resolved: ResolvedPhenomenonConfig,
) -> tuple[ObservableFact, ...]:
    """Load only whitelisted causal fields; future labels are never read."""
    scope = resolved.config["scope"]
    start = iso_time(scope["start"], "scope.start")
    end = iso_time(scope["end"], "scope.end")
    instruments = set(scope["instruments"])
    sessions = set(scope.get("session_filter", [])) or None
    max_rows = int(resolved.config["resource_budget"]["max_rows"])
    facts: list[ObservableFact] = []
    for observable_id, item in resolved.inputs.items():
        _verify_artifact(item.artifact)
        path = artifact_path(item.artifact.uri)
        columns = _parquet_columns(path)
        required = {"instrument_id", "trade_date", "session_id"}
        if item.role == "feature":
            required |= {"event_time", "value"}
        elif item.role == "event":
            if "event_time" not in columns and not (
                {"start_time", "trigger_time"} & columns
            ):
                raise PhenomenonDependencyError(
                    f"observable {observable_id} event input needs event_time, "
                    "start_time or trigger_time"
                )
            required |= {"event_type"}
        else:
            required |= {"event_time"}
            required |= {item.state_column or "confirmed_state"}
        missing = required - columns
        if missing:
            raise PhenomenonDependencyError(
                f"observable {observable_id} input is missing columns: {sorted(missing)}"
            )
        selected_columns = sorted(
            column
            for column in (
                "event_time", "start_time", "trigger_time", "available_time",
                "detected_time", "instrument_id", "trade_date", "session_id",
                item.value_column, item.state_column, "value", "event_type",
                "direction", "item_id", "confirmed_state", "raw_state",
                "quality_flags",
            )
            if column is not None and column in columns
        )
        parquet = pq.ParquetFile(path)
        for batch in parquet.iter_batches(batch_size=65_536, columns=selected_columns):
            for raw_row in batch.to_pylist():
                row = dict(raw_row)
                if item.role == "event":
                    event_time = row.get("start_time") or row.get("trigger_time")
                    if event_time is not None:
                        row["event_time"] = event_time
                instrument = str(row.get("instrument_id", ""))
                session_id = str(row.get("session_id", ""))
                if instrument not in instruments or not _in_scope(
                    row,
                    instrument=instrument,
                    session_id=session_id,
                    start=start,
                    end=end,
                    sessions=sessions,
                ):
                    continue
                event_time = row["event_time"]
                if not isinstance(event_time, datetime):
                    raise PhenomenonDependencyError(
                        f"observable {observable_id} event_time must be a timestamp"
                    )
                event_time = event_time.astimezone(UTC)
                available = row.get("available_time")
                available_time = (
                    available.astimezone(UTC) if isinstance(available, datetime) else None
                )
                detected = row.get("detected_time")
                detected_time = (
                    detected.astimezone(UTC) if isinstance(detected, datetime) else None
                )
                if item.role == "feature":
                    value = row.get(item.value_column or "value")
                    if value is not None:
                        value = float(value)
                        if not math.isfinite(value):
                            raise PhenomenonDependencyError(
                                f"observable {observable_id} contains a non-finite value"
                            )
                    state = None
                elif item.role == "event":
                    value = row.get(item.value_column or "value")
                    value = float(value) if isinstance(value, (int, float)) else 1.0
                    state = str(
                        row.get(item.state_column)
                        or row.get("event_type")
                        or "event"
                    )
                else:
                    value = row.get(item.value_column) if item.value_column else None
                    value = (
                        float(value)
                        if isinstance(value, (int, float)) and not isinstance(value, bool)
                        else None
                    )
                    state = row.get(item.state_column or "confirmed_state")
                    state = None if state is None else str(state)
                flags = {
                    str(flag)
                    for flag in (row.get("quality_flags") or [])
                    if isinstance(flag, str)
                }
                if available_time is None:
                    flags.update({"availability_unverified", "event_time_assumed_replay"})
                partition = (
                    instrument,
                    str(row.get("trade_date", "")),
                    session_id,
                )
                details = {
                    name: (
                        time_text(value)
                        if isinstance(value, datetime)
                        else value
                    )
                    for name, value in row.items()
                    if name not in {
                        "event_time", "available_time", "detected_time",
                        "instrument_id", "trade_date", "session_id",
                    }
                    and isinstance(value, (str, int, float, bool, type(None)))
                }
                facts.append(ObservableFact(
                    fact_id=_fact_id(
                        observable_id=observable_id,
                        partition=partition,
                        event_time=event_time,
                        value=value,
                        state=state,
                    ),
                    observable_id=observable_id,
                    observable_role=item.role,
                    instrument_id=partition[0],
                    trade_date=partition[1],
                    session_id=partition[2],
                    event_time=event_time,
                    available_time=available_time,
                    detected_time=detected_time,
                    value=value,
                    state=state,
                    source_artifact_id=item.artifact.artifact_id,
                    source_content_hash=item.artifact.content_hash,
                    quality_flags=tuple(sorted(flags)),
                    details=details,
                ))
                if len(facts) > max_rows:
                    raise PhenomenonResourceError(
                        f"phenomenon input rows exceed max_rows={max_rows}"
                    )
    facts.sort(key=lambda fact: (
        fact.partition, fact.observable_id, fact.event_time, fact.fact_id,
    ))
    return tuple(facts)


def _operator(value: float, operator: str, threshold: float) -> bool:
    if operator == "lt":
        return value < threshold
    if operator == "le":
        return value <= threshold
    if operator == "gt":
        return value > threshold
    if operator == "ge":
        return value >= threshold
    if operator == "eq":
        return value == threshold
    if operator == "ne":
        return value != threshold
    raise PhenomenonConfigError(f"unsupported operator: {operator}")


def _grouped_facts(
    facts: Sequence[ObservableFact],
) -> dict[tuple[str, str, str], dict[str, list[ObservableFact]]]:
    grouped: dict[
        tuple[str, str, str], dict[str, list[ObservableFact]]
    ] = defaultdict(lambda: defaultdict(list))
    for fact in facts:
        grouped[fact.partition][fact.observable_id].append(fact)
    for by_observable in grouped.values():
        for rows in by_observable.values():
            rows.sort(key=lambda fact: (fact.event_time, fact.fact_id))
    return grouped


def _consecutive_windows(
    rows: Sequence[ObservableFact],
    eligible,
    *,
    min_grids: int,
    max_gap: timedelta,
) -> list[list[ObservableFact]]:
    windows: list[list[ObservableFact]] = []
    current: list[ObservableFact] = []
    for row in rows:
        if not eligible(row):
            if len(current) >= min_grids:
                windows.append(current)
            current = []
            continue
        if current and row.event_time - current[-1].event_time > max_gap:
            if len(current) >= min_grids:
                windows.append(current)
            current = []
        current.append(row)
    if len(current) >= min_grids:
        windows.append(current)
    return windows


def _nearest_controls(
    *,
    partition_rows: Mapping[str, Sequence[ObservableFact]],
    observable_ids: Sequence[str],
    start: datetime,
    end: datetime,
    limit: int = 3,
) -> list[ObservableFact]:
    controls: list[ObservableFact] = []
    for observable_id in observable_ids:
        rows = partition_rows.get(observable_id, ())
        before = [row for row in rows if row.event_time < start]
        after = [row for row in rows if row.event_time >= end]
        if before:
            controls.append(before[-1])
        if after:
            controls.append(after[0])
    controls.sort(key=lambda row: (row.event_time, row.observable_id))
    return controls[:limit]


def _paired_facts(
    left: Sequence[ObservableFact],
    right: Sequence[ObservableFact],
    *,
    max_alignment_gap: timedelta,
) -> list[tuple[ObservableFact, ObservableFact]]:
    right_times = [row.event_time for row in right]
    pairs = []
    for row in left:
        index = bisect_right(right_times, row.event_time) - 1
        if index < 0:
            continue
        candidate = right[index]
        if row.event_time - candidate.event_time <= max_alignment_gap:
            pairs.append((row, candidate))
    return pairs


def _detect_windows(
    resolved: ResolvedPhenomenonConfig,
    facts: Sequence[ObservableFact],
) -> list[CandidateWindow]:
    grouped = _grouped_facts(facts)
    candidates: list[CandidateWindow] = []
    for detector in resolved.detectors:
        params = detector.parameters
        if detector.kind == "divergence":
            left_id = str(params["left_observable"])
            right_id = str(params["right_observable"])
            alignment_gap = params["max_alignment_gap"]
            max_gap = params["max_gap"]
            for partition, by_observable in grouped.items():
                pairs = _paired_facts(
                    by_observable.get(left_id, ()),
                    by_observable.get(right_id, ()),
                    max_alignment_gap=timedelta(
                        microseconds=int(alignment_gap.total_seconds() * 1_000_000)
                    ),
                )
                if not pairs:
                    continue

                def eligible(pair, params=params):
                    left, right = pair
                    return (
                        left.value is not None
                        and right.value is not None
                        and _operator(
                            float(left.value),
                            str(params["left_operator"]),
                            float(params["left_threshold"]),
                        )
                        and abs(float(right.value)) <= float(params["right_abs_max"])
                    )

                windows: list[list[tuple[ObservableFact, ObservableFact]]] = []
                current: list[tuple[ObservableFact, ObservableFact]] = []
                for pair in pairs:
                    left = pair[0]
                    if not eligible(pair):
                        if len(current) >= int(params["min_consecutive_grids"]):
                            windows.append(current)
                        current = []
                        continue
                    if current and left.event_time - current[-1][0].event_time > max_gap:
                        if len(current) >= int(params["min_consecutive_grids"]):
                            windows.append(current)
                        current = []
                    current.append(pair)
                if len(current) >= int(params["min_consecutive_grids"]):
                    windows.append(current)
                for window in windows:
                    window_facts = [fact for pair in window for fact in pair]
                    start = min(fact.event_time for fact in window_facts)
                    end = max(fact.event_time for fact in window_facts)
                    candidates.append(CandidateWindow(
                        kind=detector.kind,
                        detector_ids={detector.detector_id},
                        observable_ids=tuple(sorted((left_id, right_id))),
                        partition=partition,
                        start=start,
                        end=end,
                        facts=window_facts,
                        controls=_nearest_controls(
                            partition_rows=by_observable,
                            observable_ids=(left_id, right_id),
                            start=start,
                            end=end,
                        ),
                        summary={
                            "left_mean": mean(float(pair[0].value) for pair in window),
                            "right_mean": mean(float(pair[1].value) for pair in window),
                            "n_observed_grids": len(window),
                        },
                    ))
        elif detector.kind in {"tail_anomaly", "residual_structure"}:
            observable_id = str(
                params.get("observable")
            )
            max_gap = params["max_gap"]

            def eligible(row, detector=detector):
                if row.value is None:
                    return False
                value = float(row.value)
                if detector.kind == "residual_structure":
                    return abs(value) >= float(detector.parameters["abs_threshold"])
                if detector.parameters["direction"] == "lower":
                    return value <= float(detector.parameters["threshold"])
                return value >= float(detector.parameters["threshold"])

            for partition, by_observable in grouped.items():
                rows = by_observable.get(observable_id, ())
                for window in _consecutive_windows(
                    rows,
                    eligible,
                    min_grids=int(params["min_consecutive_grids"]),
                    max_gap=max_gap,
                ):
                    values = [float(row.value) for row in window if row.value is not None]
                    candidates.append(CandidateWindow(
                        kind=detector.kind,
                        detector_ids={detector.detector_id},
                        observable_ids=(observable_id,),
                        partition=partition,
                        start=window[0].event_time,
                        end=window[-1].event_time,
                        facts=window,
                        controls=_nearest_controls(
                            partition_rows=by_observable,
                            observable_ids=(observable_id,),
                            start=window[0].event_time,
                            end=window[-1].event_time,
                        ),
                        summary={
                            "mean": mean(values),
                            "min": min(values),
                            "max": max(values),
                            "n_observed_grids": len(values),
                        },
                    ))
        else:
            condition_id = str(params["condition_observable"])
            outcome_id = str(params["outcome_observable"])
            for partition, by_observable in grouped.items():
                pairs = _paired_facts(
                    by_observable.get(condition_id, ()),
                    by_observable.get(outcome_id, ()),
                    max_alignment_gap=timedelta(seconds=1),
                )
                active = [
                    (condition, outcome)
                    for condition, outcome in pairs
                    if condition.value is not None
                    and outcome.value is not None
                    and _operator(
                        float(condition.value),
                        str(params["condition_operator"]),
                        float(params["condition_threshold"]),
                    )
                ]
                inactive = [
                    (condition, outcome)
                    for condition, outcome in pairs
                    if condition.value is not None
                    and outcome.value is not None
                    and not _operator(
                        float(condition.value),
                        str(params["condition_operator"]),
                        float(params["condition_threshold"]),
                    )
                ]
                if (
                    len(active) < int(params["minimum_group_size"])
                    or len(inactive) < int(params["minimum_group_size"])
                ):
                    continue
                active_mean = mean(float(outcome.value) for _, outcome in active)
                inactive_mean = mean(float(outcome.value) for _, outcome in inactive)
                effect = active_mean - inactive_mean
                qualifies = (
                    effect >= float(params["minimum_effect"])
                    if params["direction"] == "higher"
                    else effect <= -float(params["minimum_effect"])
                )
                if not qualifies:
                    continue
                active_facts = [fact for pair in active for fact in pair]
                inactive_facts = [fact for pair in inactive for fact in pair]
                candidates.append(CandidateWindow(
                    kind=detector.kind,
                    detector_ids={detector.detector_id},
                    observable_ids=tuple(sorted((condition_id, outcome_id))),
                    partition=partition,
                    start=min(fact.event_time for fact in active_facts),
                    end=max(fact.event_time for fact in active_facts),
                    facts=active_facts,
                    controls=inactive_facts,
                    summary={
                        "active_mean": active_mean,
                        "inactive_mean": inactive_mean,
                        "effect": effect,
                        "n_active": len(active),
                        "n_inactive": len(inactive),
                    },
                ))
    return candidates


def _overlap_fraction(left: CandidateWindow, right: CandidateWindow) -> float:
    start = max(left.start, right.start)
    end = min(left.end, right.end)
    if end < start:
        return 0.0
    overlap = (end - start).total_seconds()
    shortest = min(
        (left.end - left.start).total_seconds(),
        (right.end - right.start).total_seconds(),
    )
    return 1.0 if shortest == 0 else overlap / shortest


def _deduplicate_candidates(
    candidates: Sequence[CandidateWindow],
    *,
    overlap_threshold: float,
    merge_gap: timedelta,
) -> list[CandidateWindow]:
    merged: list[CandidateWindow] = []
    for candidate in sorted(
        candidates,
        key=lambda item: (
            item.kind, item.observable_ids, item.partition, item.start, item.end
        ),
    ):
        destination = None
        for existing in merged:
            if (
                existing.kind == candidate.kind
                and existing.observable_ids == candidate.observable_ids
                and existing.partition == candidate.partition
                and (
                    _overlap_fraction(existing, candidate) >= overlap_threshold
                    or (
                        candidate.start - existing.end <= merge_gap
                        and existing.start - candidate.end <= merge_gap
                    )
                )
            ):
                destination = existing
                break
        if destination is None:
            merged.append(candidate)
            continue
        destination.detector_ids.update(candidate.detector_ids)
        destination.start = min(destination.start, candidate.start)
        destination.end = max(destination.end, candidate.end)
        destination.facts = _merge_facts(destination.facts, candidate.facts)
        destination.controls = _merge_facts(destination.controls, candidate.controls)
        destination.summary = {
            "merged_summaries": [
                dict(destination.summary),
                dict(candidate.summary),
            ],
            "n_observed_grids": len(destination.facts),
        }
    return merged


def _merge_facts(
    left: Sequence[ObservableFact],
    right: Sequence[ObservableFact],
) -> list[ObservableFact]:
    by_id = {fact.fact_id: fact for fact in (*left, *right)}
    return sorted(
        by_id.values(),
        key=lambda fact: (fact.event_time, fact.observable_id, fact.fact_id),
    )


def _minute_of_day(value: datetime) -> int:
    utc = value.astimezone(UTC)
    return utc.hour * 60 + utc.minute


def _seasonality_merge(
    candidates: Sequence[CandidateWindow],
) -> list[CandidateWindow]:
    groups: dict[
        tuple[str, tuple[str, ...], int], list[CandidateWindow]
    ] = defaultdict(list)
    for candidate in candidates:
        groups[(
            candidate.kind,
            candidate.observable_ids,
            _minute_of_day(candidate.start),
        )].append(candidate)
    output: list[CandidateWindow] = []
    consumed: set[int] = set()
    for key, group in groups.items():
        days = {candidate.partition[1] for candidate in group}
        if len(days) >= 3:
            facts = [
                fact
                for candidate in group
                for fact in candidate.facts
            ]
            controls = [
                fact
                for candidate in group
                for fact in candidate.controls
            ]
            output.append(CandidateWindow(
                kind=key[0],
                detector_ids={
                    detector_id
                    for candidate in group
                    for detector_id in candidate.detector_ids
                },
                observable_ids=key[1],
                partition=group[0].partition,
                start=min(candidate.start for candidate in group),
                end=max(candidate.end for candidate in group),
                facts=_merge_facts([], facts),
                controls=_merge_facts([], controls),
                summary={
                    "seasonal_days": len(days),
                    "clock_minute_utc": key[2],
                    "n_observed_grids": len(facts),
                },
                seasonal=True,
            ))
            consumed.update(id(candidate) for candidate in group)
    output.extend(
        candidate for candidate in candidates if id(candidate) not in consumed
    )
    return output


def _statement(candidate: CandidateWindow) -> str:
    if candidate.kind == "divergence":
        return (
            f"{candidate.observable_ids[0]} reaches an extreme while "
            f"{candidate.observable_ids[1]} remains near neutral"
        )
    if candidate.kind == "tail_anomaly":
        return f"{candidate.observable_ids[0]} repeatedly reaches a configured tail"
    if candidate.kind == "residual_structure":
        return f"{candidate.observable_ids[0]} contains a repeatable residual excursion"
    return (
        f"{candidate.observable_ids[1]} differs when "
        f"{candidate.observable_ids[0]} enters the configured condition"
    )


def _phenomenon_id(candidate: CandidateWindow) -> str:
    digest = canonical_hash({
        "schema_version": CARD_SCHEMA_VERSION,
        "kind": candidate.kind,
        "observables": candidate.observable_ids,
        "instrument_id": candidate.partition[0],
        "trade_date": candidate.partition[1] if not candidate.seasonal else None,
        "session_id": candidate.partition[2] if not candidate.seasonal else None,
        "start": time_text(candidate.start),
        "end": time_text(candidate.end),
        "fact_ids": sorted(fact.fact_id for fact in candidate.facts),
    }).removeprefix("sha256:")
    return f"P-{digest[:12]}"


def discover_phenomena(
    resolved: ResolvedPhenomenonConfig,
    facts: Sequence[ObservableFact],
) -> tuple[list[dict[str, Any]], dict[str, Any], list[dict[str, Any]]]:
    """Discover label-free candidates, controls and deterministic Cards."""
    raw_candidates = _detect_windows(resolved, facts)
    max_candidates = int(resolved.config["resource_budget"]["max_candidates"])
    if len(raw_candidates) > max_candidates:
        raise PhenomenonResourceError(
            f"candidate count exceeds max_candidates={max_candidates}"
        )
    dedup = resolved.config["deduplication"]
    candidates = _deduplicate_candidates(
        raw_candidates,
        overlap_threshold=float(dedup["overlap_fraction"]),
        merge_gap=timedelta(microseconds=int(dedup["merge_gap_us"])),
    )
    candidates = _seasonality_merge(candidates)
    cards: list[dict[str, Any]] = []
    evidence_rows: list[dict[str, Any]] = []
    max_evidence = int(resolved.config["resource_budget"]["max_evidence_members"])
    for candidate in candidates:
        independent_days = (
            int(candidate.summary.get("seasonal_days", 0))
            if candidate.seasonal
            else 1
        )
        if independent_days < int(resolved.config["minimum_independent_days"]):
            continue
        phenomenon_id = _phenomenon_id(candidate)
        flags = {
            flag
            for fact in (*candidate.facts, *candidate.controls)
            for flag in fact.quality_flags
        }
        if candidate.seasonal:
            flags.add("SEASONAL_BACKGROUND_SUSPECTED")
        if not candidate.controls:
            flags.add("NO_MATCHED_CONTROL")
        for role, rows in (("trigger", candidate.facts), ("control", candidate.controls)):
            if len(rows) > max_evidence:
                raise PhenomenonResourceError(
                    f"evidence members exceed max_evidence_members={max_evidence}"
                )
            for fact in rows:
                digest = canonical_hash({
                    "phenomenon_id": phenomenon_id,
                    "fact_id": fact.fact_id,
                    "role": role,
                    "detectors": sorted(candidate.detector_ids),
                }).removeprefix("sha256:")
                evidence_rows.append({
                    "evidence_id": f"phen_evidence_{digest[:32]}",
                    "phenomenon_id": phenomenon_id,
                    "evidence_role": role,
                    "detector_id": ",".join(sorted(candidate.detector_ids)),
                    "kind": candidate.kind,
                    "observable_id": fact.observable_id,
                    "observable_role": fact.observable_role,
                    "instrument_id": fact.instrument_id,
                    "trade_date": fact.trade_date,
                    "session_id": fact.session_id,
                    "event_time": fact.event_time,
                    "available_time": fact.available_time,
                    "detected_time": fact.detected_time,
                    "value": fact.value,
                    "state": fact.state,
                    "source_artifact_id": fact.source_artifact_id,
                    "source_content_hash": fact.source_content_hash,
                    "quality_flags": list(fact.quality_flags),
                    "details_json": canonical_json(dict(fact.details)),
                })
        card = {
            "schema_version": CARD_SCHEMA_VERSION,
            "phenomenon_id": phenomenon_id,
            "kind": candidate.kind,
            "statement": _statement(candidate),
            "what": _statement(candidate),
            "where": {
                "instrument_id": candidate.partition[0],
                "trade_date": candidate.partition[1],
                "session_id": candidate.partition[2],
            },
            "when": {
                "start": time_text(candidate.start),
                "end": time_text(candidate.end),
            },
            "compared_with_what": {
                "benchmark": "matched_non_trigger_facts",
                "n_controls": len(candidate.controls),
            },
            "observables": list(candidate.observable_ids),
            "context": {
                "split_id": resolved.config["split_ref"]["split_id"],
                "time_basis": "clock_time",
                "seasonal_recurrence": candidate.seasonal,
            },
            "evidence": {
                "n_episodes": (
                    int(candidate.summary.get("seasonal_days", 0))
                    if candidate.seasonal else 1
                ),
                "detector_ids": sorted(candidate.detector_ids),
                "n_observed_grids": len(candidate.facts),
                "n_controls": len(candidate.controls),
                "n_independent_days": independent_days,
                "summary": candidate.summary,
                "uncertainty": {
                    "status": "not_estimated",
                    "reason": "No future labels or block resampling are used in Step08 v1.",
                },
            },
            "provenance": {
                "feature_refs": sorted({
                    fact.source_artifact_id
                    for fact in candidate.facts
                    if fact.observable_role == "feature"
                }),
                "event_refs": sorted({
                    fact.source_artifact_id
                    for fact in candidate.facts
                    if fact.observable_role == "event"
                }),
                "regime_refs": sorted({
                    fact.source_artifact_id
                    for fact in candidate.facts
                    if fact.observable_role == "regime"
                }),
                "source_artifact_ids": sorted({
                    fact.source_artifact_id
                    for fact in (*candidate.facts, *candidate.controls)
                }),
            },
            "counterexamples": [
                {
                    "evidence_id": row["evidence_id"],
                    "fact_id": fact.fact_id,
                    "event_time": time_text(fact.event_time),
                    "reason": "matched_non_trigger",
                }
                for row, fact in zip(
                    [row for row in evidence_rows if row["phenomenon_id"] == phenomenon_id and row["evidence_role"] == "control"],
                    candidate.controls,
                    strict=False,
                )
            ],
            "open_questions": [
                "Could this be explained by session timing or ordinary seasonality?",
                "Could stale, missing or cross-session data create the contrast?",
                "Does a simpler control observable explain the same interval?",
            ],
            "confounders": [
                "stale_quote",
                "session_boundary",
                "contract_change",
                "asof_alignment",
            ],
            "status": "observed_unverified",
            "quality_flags": sorted(flags),
            "score": {
                "value": (
                    independent_days
                    + min(len(candidate.controls), 5)
                    + (0 if candidate.seasonal else 1)
                ),
                "components": {
                    "independent_days": independent_days,
                    "matched_controls": len(candidate.controls),
                    "seasonal_background": candidate.seasonal,
                },
            },
        }
        cards.append(card)
    quality = {
        "schema_version": PHENOMENON_QUALITY_SCHEMA_VERSION,
        "inputs": {
            observable_id: {
                "artifact_id": item.artifact.artifact_id,
                "content_hash": item.artifact.content_hash,
                "role": item.role,
            }
            for observable_id, item in sorted(resolved.inputs.items())
        },
        "counts": {
            "facts": len(facts),
            "candidates": len(raw_candidates),
            "deduplicated_candidates": len(candidates),
            "phenomena": len(cards),
            "evidence_rows": len(evidence_rows),
        },
        "detectors": {
            detector.kind: sum(
                1 for candidate in candidates if candidate.kind == detector.kind
            )
            for detector in resolved.detectors
        },
        "reason": (
            None if cards else "NO_QUALIFYING_PHENOMENON"
        ),
        "search_policy": {
            "label_free": True,
            "future_outcomes_used": False,
            "ranking": "support_and_controls_not_p_value",
        },
        "quality_flags": sorted({
            flag for card in cards for flag in card["quality_flags"]
        }),
    }
    return cards, quality, evidence_rows


def _json_validator(expected_schema: str):
    def validate(path: Path) -> None:
        try:
            value = json.loads(path.read_text(encoding="utf-8"))
        except (OSError, json.JSONDecodeError) as exc:
            raise ArtifactValidationError(f"invalid phenomenon JSON: {exc}") from exc
        if not isinstance(value, dict) or value.get("schema_version") != expected_schema:
            raise ArtifactValidationError(
                f"phenomenon JSON must use schema {expected_schema}"
            )

    return validate


def _parquet_validator(schema: pa.Schema):
    def validate(path: Path) -> None:
        try:
            actual = pq.read_schema(path)
        except Exception as exc:
            raise ArtifactValidationError(
                f"cannot read phenomenon evidence Parquet: {exc}"
            ) from exc
        if not actual.equals(schema, check_metadata=False):
            raise ArtifactValidationError(
                "phenomenon evidence Parquet schema does not match its contract"
            )

    return validate


def _store(root: Path) -> ArtifactStore:
    store = ArtifactStore(root)
    store.register_validator(
        "phenomenon_registry",
        PHENOMENON_REGISTRY_SCHEMA_VERSION,
        _json_validator(PHENOMENON_REGISTRY_SCHEMA_VERSION),
    )
    store.register_validator(
        "phenomenon_evidence_table",
        PHENOMENON_EVIDENCE_SCHEMA_VERSION,
        _parquet_validator(PHENOMENON_EVIDENCE_SCHEMA),
    )
    store.register_validator(
        "phenomenon_quality_report",
        PHENOMENON_QUALITY_SCHEMA_VERSION,
        _json_validator(PHENOMENON_QUALITY_SCHEMA_VERSION),
    )
    store.register_validator(
        "phenomenon_manifest",
        PHENOMENON_MANIFEST_SCHEMA_VERSION,
        _json_validator(PHENOMENON_MANIFEST_SCHEMA_VERSION),
    )
    return store


def _existing_bundle(
    *,
    store: ArtifactStore,
    run_id: str,
    stage_run_id: str,
) -> dict[str, Any] | None:
    root = store.root / "runs" / run_id / "stages" / stage_run_id / "artifacts"
    aliases = ("registry", "evidence", "quality", "manifest")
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
    except (ArtifactError, ArtifactValidationError, OSError, ValueError, json.JSONDecodeError):
        return None
    registry = json.loads(artifact_path(refs["registry"].uri).read_text(encoding="utf-8"))
    quality = json.loads(artifact_path(refs["quality"].uri).read_text(encoding="utf-8"))
    return {
        "schema_version": "phenomenon_run_result_v1",
        "status": "COMPLETE",
        "cached": True,
        "run_id": run_id,
        "stage_run_id": stage_run_id,
        "registry": registry,
        "quality": quality,
        "artifacts": {alias: ref.to_dict() for alias, ref in refs.items()},
    }


def write_phenomenon_bundle(
    document: Mapping[str, Any],
    facts: Sequence[ObservableFact],
    *,
    root: Path | str,
    code_revision: str | None = None,
    fault_hook=None,
) -> dict[str, Any]:
    """Run Step08 detection and publish a schema-complete immutable bundle."""
    code_revision = code_revision or _runtime_code_revision()
    resolved = resolve_phenomenon_config(document)
    cards, quality, evidence_rows = discover_phenomena(resolved, facts)
    input_hashes = {
        observable_id: item.artifact.content_hash
        for observable_id, item in sorted(resolved.inputs.items())
    }
    fact_hash = canonical_hash(sorted(fact.fact_id for fact in facts))
    run_seed = canonical_hash({
        "config_hash": resolved.config_hash,
        "input_hashes": input_hashes,
        "fact_ids": fact_hash,
        "code_revision": code_revision,
    }).removeprefix("sha256:")
    run_id = f"run_phenomenon_{run_seed[:32]}"
    stage_run_id = f"stage_phenomenon_{run_seed[:32]}"
    store = _store(Path(root))
    existing = _existing_bundle(
        store=store, run_id=run_id, stage_run_id=stage_run_id,
    )
    if existing is not None:
        return existing
    registry = {
        "schema_version": PHENOMENON_REGISTRY_SCHEMA_VERSION,
        "run_identity_hash": canonical_hash({
            "config_hash": resolved.config_hash,
            "input_hashes": input_hashes,
            "fact_hash": fact_hash,
            "code_revision": code_revision,
        }),
        "split_id": resolved.config["split_ref"]["split_id"],
        "scope": resolved.config["scope"],
        "cards": cards,
    }
    time_values = [fact.event_time for fact in facts]
    time_min = time_text(min(time_values)) if time_values else None
    time_max = time_text(max(time_values)) if time_values else None
    table = (
        pa.Table.from_pylist(evidence_rows, schema=PHENOMENON_EVIDENCE_SCHEMA)
        if evidence_rows else empty_phenomenon_evidence()
    )
    context = RunContext(
        run_id=run_id,
        config_hash=resolved.config_hash,
        split_id=resolved.config["split_ref"]["split_id"],
        data_snapshot_id=canonical_hash(input_hashes),
        as_of_cutoff=resolved.config["scope"]["end"],
        artifact_store=store,
        artifact_transaction=None,
        rng_seed=0,
        logger=SimpleNamespace(emit=lambda *args, **kwargs: None),
        resource_budget=ResourceBudget(),
        config=resolved.config,
        stage_config=resolved.config,
        stage_run_id=stage_run_id,
        stage_name="phenomenon_discovery",
        partition_keys={
            "instruments": ",".join(resolved.config["scope"]["instruments"]),
            "start": resolved.config["scope"]["start"],
            "end": resolved.config["scope"]["end"],
        },
        code_revision=code_revision,
    )
    inputs = {
        observable_id: item.artifact
        for observable_id, item in resolved.inputs.items()
    }
    transaction = store.begin(
        context,
        "phenomenon_discovery",
        "phenomenon_discovery_v1",
        canonical_hash({
            "config_hash": resolved.config_hash,
            "input_hashes": input_hashes,
        }),
        inputs,
        publication_id=stage_run_id,
    )
    try:
        registry_ref = transaction.write_json(
            "registry",
            registry,
            artifact_type="phenomenon_registry",
            schema_version=PHENOMENON_REGISTRY_SCHEMA_VERSION,
            row_count=len(cards),
            time_min=time_min,
            time_max=time_max,
            quality_flags=quality["quality_flags"],
        )
        evidence_path = transaction.reserve_output(
            "evidence",
            artifact_type="phenomenon_evidence_table",
            schema_version=PHENOMENON_EVIDENCE_SCHEMA_VERSION,
            row_count=len(evidence_rows),
            time_min=time_min,
            time_max=time_max,
            quality_flags=quality["quality_flags"],
        )
        pq.write_table(table, evidence_path, compression="zstd")
        evidence_ref = transaction.register_output("evidence")
        quality_ref = transaction.write_json(
            "quality",
            quality,
            artifact_type="phenomenon_quality_report",
            schema_version=PHENOMENON_QUALITY_SCHEMA_VERSION,
            row_count=len(quality["detectors"]),
            quality_flags=quality["quality_flags"],
        )
        if fault_hook is not None:
            fault_hook("after_core_outputs", {"run_id": run_id})
        final_refs = {
            "registry": transaction.final_ref(registry_ref),
            "evidence": transaction.final_ref(evidence_ref),
            "quality": transaction.final_ref(quality_ref),
        }
        manifest = {
            "schema_version": PHENOMENON_MANIFEST_SCHEMA_VERSION,
            "engine": "phenomenon_discovery",
            "engine_version": "phenomenon_discovery_v1",
            "run_id": run_id,
            "stage_run_id": stage_run_id,
            "config": resolved.config,
            "config_hash": resolved.config_hash,
            "input_hashes": input_hashes,
            "code_revision": code_revision,
            "cards": len(cards),
            "evidence_rows": len(evidence_rows),
            "artifacts": {
                alias: ref.to_dict() for alias, ref in final_refs.items()
            },
            "quality_reason": quality["reason"],
        }
        manifest_ref = transaction.write_json(
            "manifest",
            manifest,
            artifact_type="phenomenon_manifest",
            schema_version=PHENOMENON_MANIFEST_SCHEMA_VERSION,
            row_count=1,
            quality_flags=quality["quality_flags"],
        )
        transaction.prepare(
            StageResult(
                artifacts={
                    "registry": registry_ref,
                    "evidence": evidence_ref,
                    "quality": quality_ref,
                    "manifest": manifest_ref,
                },
                metrics={
                    "cards": len(cards),
                    "evidence_rows": len(evidence_rows),
                },
            ),
            code_revision,
        )
        published = transaction.publish()
        return {
            "schema_version": "phenomenon_run_result_v1",
            "status": "COMPLETE",
            "run_id": run_id,
            "stage_run_id": stage_run_id,
            "registry": registry,
            "quality": quality,
            "artifacts": {
                alias: ref.to_dict() for alias, ref in published.items()
            },
        }
    except Exception:
        transaction.abort()
        raise


def main(argv: Sequence[str] | None = None) -> int:
    parser = argparse.ArgumentParser(
        description="Discover label-free phenomena from serialized causal artifacts."
    )
    parser.add_argument("--config", required=True, type=Path)
    parser.add_argument("--artifacts-root", required=True, type=Path)
    parser.add_argument("--code-revision", default=None)
    args = parser.parse_args(argv)
    document = json.loads(args.config.read_text(encoding="utf-8"))
    resolved = resolve_phenomenon_config(document)
    facts = load_observable_facts(resolved)
    result = write_phenomenon_bundle(
        document,
        facts,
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
