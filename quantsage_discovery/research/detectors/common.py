"""Shared strict inputs, identity, quality, and artifact helpers for detectors."""

from __future__ import annotations

import hashlib
import json
import math
import re
from bisect import bisect_left, bisect_right
from collections.abc import Iterable, Mapping, Sequence
from dataclasses import dataclass
from datetime import UTC, date, datetime, timedelta
from pathlib import Path
from typing import Any
from urllib.parse import unquote, urlparse

import pyarrow as pa
import pyarrow.parquet as pq

from quantsage_discovery.core.artifacts import hash_path
from quantsage_discovery.core.types import ArtifactRef
from quantsage_discovery.core.utils import canonical_json
from quantsage_discovery.research.catalog import FeatureCatalog
from quantsage_discovery.research.errors import (
    ResearchValidationError,
    UnknownReferenceError,
)


class DetectorConfigError(ResearchValidationError):
    """A detector configuration or preflight contract is invalid."""

    code = "INVALID_CONFIG"
    retryable = False


_HASH_RE = re.compile(r"^sha256:[0-9a-f]{64}$")
_DURATION_RE = re.compile(r"^(?P<value>[1-9][0-9]*)(?P<unit>ns|us|ms|s|m|h)$")
_DURATION_NS_RE = re.compile(r"^(?P<value>[1-9][0-9]*)ns$")
_DEFAULT_DURATIONS_NS = {
    "ns": 1,
    "us": 1_000,
    "ms": 1_000_000,
    "s": 1_000_000_000,
    "m": 60_000_000_000,
    "h": 3_600_000_000_000,
}


def canonical_hash(value: Any) -> str:
    return "sha256:" + hashlib.sha256(canonical_json(value).encode("utf-8")).hexdigest()


def require_object(
    value: Any,
    *,
    required: set[str],
    optional: set[str] | None = None,
    path: str,
) -> dict[str, Any]:
    optional = optional or set()
    if not isinstance(value, Mapping):
        raise DetectorConfigError(f"{path} must be an object")
    if any(not isinstance(key, str) for key in value):
        raise DetectorConfigError(f"{path} keys must be strings")
    missing = required - value.keys()
    unknown = value.keys() - required - optional
    if missing:
        raise DetectorConfigError(
            f"{path} is missing fields: {', '.join(sorted(missing))}"
        )
    if unknown:
        raise DetectorConfigError(
            f"{path} has unknown fields: {', '.join(sorted(unknown))}"
        )
    return dict(value)


def required_text(value: Any, path: str) -> str:
    if not isinstance(value, str) or not value.strip() or value != value.strip():
        raise DetectorConfigError(f"{path} must be a non-empty, trimmed string")
    return value


def strict_bool(value: Any, path: str) -> bool:
    if type(value) is not bool:
        raise DetectorConfigError(f"{path} must be a boolean")
    return value


def strict_int(
    value: Any,
    path: str,
    *,
    minimum: int | None = None,
) -> int:
    if type(value) is not int:
        raise DetectorConfigError(f"{path} must be an integer")
    if minimum is not None and value < minimum:
        raise DetectorConfigError(f"{path} must be >= {minimum}")
    return value


def strict_number(
    value: Any,
    path: str,
    *,
    minimum: float | None = None,
    exclusive_minimum: bool = False,
    maximum: float | None = None,
) -> float:
    if isinstance(value, bool) or not isinstance(value, (int, float)):
        raise DetectorConfigError(f"{path} must be a finite number")
    normalized = float(value)
    if not math.isfinite(normalized):
        raise DetectorConfigError(f"{path} must be a finite number")
    if minimum is not None:
        invalid = normalized <= minimum if exclusive_minimum else normalized < minimum
        if invalid:
            operator = ">" if exclusive_minimum else ">="
            raise DetectorConfigError(f"{path} must be {operator} {minimum}")
    if maximum is not None and normalized > maximum:
        raise DetectorConfigError(f"{path} must be <= {maximum}")
    return normalized


def normalize_duration(value: Any, path: str) -> timedelta:
    if isinstance(value, timedelta):
        duration = value
    elif isinstance(value, str):
        match = _DURATION_NS_RE.fullmatch(value)
        if match is not None:
            duration = timedelta(microseconds=(int(match.group("value")) + 999) // 1000)
        else:
            match = _DURATION_RE.fullmatch(value)
            if match is None:
                raise DetectorConfigError(
                    f"{path} must be a positive duration such as 1s, 500ms, or 300000000ns"
                )
            duration = timedelta(
                microseconds=(
                    int(match.group("value")) * _DEFAULT_DURATIONS_NS[match.group("unit")] + 999
                ) // 1000
            )
    else:
        raise DetectorConfigError(f"{path} must be a duration string")
    if duration <= timedelta(0):
        raise DetectorConfigError(f"{path} must be positive")
    return duration


def duration_ns(value: timedelta) -> str:
    microseconds = value.days * 86_400_000_000 + value.seconds * 1_000_000 + value.microseconds
    return f"{microseconds * 1000}ns"


def iso_time(value: Any, path: str) -> datetime:
    if isinstance(value, datetime):
        parsed = value
    elif isinstance(value, str):
        try:
            parsed = datetime.fromisoformat(value)
        except ValueError as exc:
            raise DetectorConfigError(f"{path} must be a timezone-aware ISO timestamp") from exc
    else:
        raise DetectorConfigError(f"{path} must be a timezone-aware ISO timestamp")
    if parsed.tzinfo is None or parsed.utcoffset() is None:
        raise DetectorConfigError(f"{path} must include a timezone")
    return parsed.astimezone(UTC)


def time_text(value: datetime) -> str:
    return value.astimezone(UTC).isoformat(timespec="microseconds")


def normalize_scope(
    value: Mapping[str, Any],
    *,
    path: str = "scope",
    require_instruments: bool = True,
) -> dict[str, Any]:
    scope = require_object(
        value,
        required={"instruments", "start", "end"},
        optional={"session_filter", "session_starts"},
        path=path,
    )
    instruments = scope["instruments"]
    if not isinstance(instruments, list) or not instruments:
        raise DetectorConfigError(f"{path}.instruments must be a non-empty array")
    instruments = [required_text(item, f"{path}.instruments[]") for item in instruments]
    if len(set(instruments)) != len(instruments):
        raise DetectorConfigError(f"{path}.instruments must be unique")
    start = iso_time(scope["start"], f"{path}.start")
    end = iso_time(scope["end"], f"{path}.end")
    if start >= end:
        raise DetectorConfigError(f"{path}.start must be earlier than {path}.end")
    normalized: dict[str, Any] = {
        "instruments": instruments,
        "start": time_text(start),
        "end": time_text(end),
    }
    if "session_filter" in scope:
        sessions = scope["session_filter"]
        if not isinstance(sessions, list) or not sessions:
            raise DetectorConfigError(f"{path}.session_filter must be a non-empty array")
        sessions = [required_text(item, f"{path}.session_filter[]") for item in sessions]
        if len(set(sessions)) != len(sessions):
            raise DetectorConfigError(f"{path}.session_filter must be unique")
        normalized["session_filter"] = sessions
    if "session_starts" in scope:
        starts = scope["session_starts"]
        if not isinstance(starts, Mapping) or not starts:
            raise DetectorConfigError(f"{path}.session_starts must be a non-empty object")
        normalized["session_starts"] = {
            required_text(key, f"{path}.session_starts key"): time_text(
                iso_time(item, f"{path}.session_starts.{key}")
            )
            for key, item in starts.items()
        }
    return normalized


def local_file_path(uri: Any, path: str) -> Path:
    if not isinstance(uri, str):
        raise DetectorConfigError(f"{path} must be a file URI")
    parsed = urlparse(uri)
    if parsed.scheme != "file" or parsed.netloc not in {"", "localhost"}:
        raise DetectorConfigError(f"{path} must use a local file:// URI")
    target = Path(unquote(parsed.path))
    if not target.is_absolute():
        raise DetectorConfigError(f"{path} must resolve to an absolute path")
    return target


@dataclass(frozen=True)
class SelectedResult:
    item_id: str
    output_name: str
    feature_ref: str
    definition_hash: str
    feature: dict[str, Any]
    result: dict[str, Any]
    value_ref: ArtifactRef
    audit_ref: ArtifactRef
    value_hash: str
    audit_hash: str
    audit_schema: str
    audit_has_available_time: bool
    n_total: int
    n_valid: int
    quality_flags: tuple[str, ...]


@dataclass(frozen=True)
class DetectorInput:
    feature_set_ref: str
    feature_set_hash: str
    split_ref: dict[str, Any]
    results: tuple[SelectedResult, ...]
    selected_items: tuple[str, ...]
    unselected_items: tuple[str, ...]
    audit_availability_known: bool
    quality_flags: tuple[str, ...]

    @property
    def result_ids(self) -> list[str]:
        return sorted({item.result["result_id"] for item in self.results})


def _artifact_descriptors(result: Mapping[str, Any]) -> list[dict[str, Any]]:
    descriptors = result.get("artifacts")
    if not isinstance(descriptors, list) or not descriptors:
        raise DetectorConfigError("FeatureResult must contain artifact descriptors")
    normalized = []
    for index, descriptor in enumerate(descriptors):
        if not isinstance(descriptor, Mapping) or not isinstance(
            descriptor.get("artifact_ref"), Mapping
        ):
            raise DetectorConfigError(
                f"FeatureResult.artifacts[{index}] must contain an artifact_ref object"
            )
        normalized.append(dict(descriptor))
    return normalized


def _verify_ref(descriptor: Mapping[str, Any], role: str) -> tuple[ArtifactRef, str]:
    try:
        ref = ArtifactRef.from_dict(descriptor["artifact_ref"])
    except (TypeError, ValueError) as exc:
        raise DetectorConfigError(f"{role} artifact_ref is invalid: {exc}") from exc
    if not _HASH_RE.fullmatch(ref.content_hash):
        raise DetectorConfigError(f"{role} content_hash must be sha256:<64 hex>")
    payload = local_file_path(ref.uri, f"{role}.uri")
    if not payload.is_file():
        raise DetectorConfigError(f"{role} artifact is missing: {payload}")
    actual = hash_path(payload)
    if actual != ref.content_hash:
        raise DetectorConfigError(
            f"{role} content hash changed: expected {ref.content_hash}, found {actual}"
        )
    if descriptor.get("hash") not in {None, actual}:
        raise DetectorConfigError(f"{role} descriptor hash disagrees with artifact bytes")
    if descriptor.get("schema") not in {None, ref.schema_version}:
        raise DetectorConfigError(f"{role} descriptor schema disagrees with artifact ref")
    manifest_uri = ref.manifest_uri
    if manifest_uri:
        manifest_path = local_file_path(manifest_uri, f"{role}.manifest_uri")
        if not manifest_path.is_file():
            raise DetectorConfigError(f"{role} artifact manifest is missing: {manifest_path}")
        try:
            manifest = json.loads(manifest_path.read_text(encoding="utf-8"))
        except (OSError, json.JSONDecodeError) as exc:
            raise DetectorConfigError(f"{role} artifact manifest is invalid: {exc}") from exc
        for key, expected in (
            ("artifact_id", ref.artifact_id),
            ("uri", ref.uri),
            ("content_hash", ref.content_hash),
            ("artifact_type", ref.artifact_type),
            ("schema_version", ref.schema_version),
        ):
            if manifest.get(key) != expected:
                raise DetectorConfigError(f"{role} manifest {key} does not match artifact_ref")
    return ref, actual


def _scan_feature_values(
    ref: ArtifactRef,
    result: Mapping[str, Any],
) -> tuple[int, int]:
    payload = local_file_path(ref.uri, "feature_values.uri")
    scope = result.get("scope")
    if not isinstance(scope, Mapping):
        raise DetectorConfigError("FeatureResult.scope must be an object")
    start = iso_time(scope["start"], "FeatureResult.scope.start")
    end = iso_time(scope["end"], "FeatureResult.scope.end")
    required = {"event_time", "available_time", "instrument_id", "trade_date", "session_id", "value"}
    total = valid = 0
    previous: datetime | None = None
    try:
        parquet = pq.ParquetFile(payload)
        missing = required - set(parquet.schema_arrow.names)
        if missing:
            raise DetectorConfigError(
                "feature_values artifact is missing columns: " + ", ".join(sorted(missing))
            )
        for batch in parquet.iter_batches(batch_size=65_536, columns=sorted(required)):
            rows = batch.to_pylist()
            for row in rows:
                event_value = row["event_time"]
                if event_value is None:
                    raise DetectorConfigError("feature event_time cannot be null")
                if not start <= event_value < end:
                    raise DetectorConfigError("feature values fall outside their declared scope")
                for key in ("instrument_id", "trade_date", "session_id"):
                    if row[key] != scope.get(key):
                        raise DetectorConfigError(
                            f"feature value {key} disagrees with FeatureResult scope"
                        )
                if previous is not None and event_value < previous:
                    raise DetectorConfigError(
                        "feature_values must be time-sorted for bounded causal streaming"
                    )
                previous = event_value
                available = row["available_time"]
                if available is not None and available < event_value:
                    raise DetectorConfigError(
                        "feature available_time cannot precede its event_time"
                    )
                value = row["value"]
                if value is not None and not math.isfinite(float(value)):
                    raise DetectorConfigError("feature values must be finite or null")
                total += 1
                valid += value is not None
    except DetectorConfigError:
        raise
    except Exception as exc:
        raise DetectorConfigError(f"cannot validate feature_values artifact: {exc}") from exc
    quality = result.get("quality")
    if not isinstance(quality, Mapping):
        raise DetectorConfigError("FeatureResult.quality must be an object")
    if quality.get("n_total") != total or quality.get("n_valid") != valid:
        raise DetectorConfigError(
            "FeatureResult quality counts do not match the persisted value artifact"
        )
    return total, valid


def validate_result_artifacts(result: Mapping[str, Any]) -> tuple[
    ArtifactRef, ArtifactRef, str, str, bool, int, int, tuple[str, ...]
]:
    """Verify one persisted FeatureResult value/audit bundle and its quality counts."""
    value_descriptors = [
        descriptor
        for descriptor in _artifact_descriptors(result)
        if descriptor.get("artifact_role") == "feature_values"
        or descriptor.get("artifact_ref", {}).get("artifact_type") == "feature_values"
    ]
    if len(value_descriptors) != 1:
        raise DetectorConfigError(
            "each selected FeatureResult must contain exactly one feature_values artifact"
        )
    audit_roles = {"window_audit", "statistical_audit", "primitive_audit"}
    audit_descriptors = [
        descriptor
        for descriptor in _artifact_descriptors(result)
        if descriptor.get("artifact_role") in audit_roles
        or str(descriptor.get("artifact_ref", {}).get("artifact_type", "")).endswith("_audit")
    ]
    if len(audit_descriptors) != 1:
        raise DetectorConfigError(
            "each selected FeatureResult must contain exactly one compatible audit artifact"
        )
    value_ref, value_hash = _verify_ref(value_descriptors[0], "feature_values")
    audit_ref, audit_hash = _verify_ref(audit_descriptors[0], "audit")
    try:
        audit_schema = pq.read_schema(local_file_path(audit_ref.uri, "audit.uri"))
    except Exception as exc:
        raise DetectorConfigError(f"cannot read audit Parquet schema: {exc}") from exc
    required_audit = {"event_time", "instrument_id", "trade_date", "session_id"}
    if not required_audit.issubset(audit_schema.names):
        raise DetectorConfigError(
            "audit artifact is missing required lineage columns: "
            + ", ".join(sorted(required_audit - set(audit_schema.names)))
        )
    audit_has_available_time = "available_time" in audit_schema.names
    total, valid = _scan_feature_values(value_ref, result)
    quality = result["quality"]
    flags = {
        str(flag)
        for flag in quality.get("flags", [])
        if isinstance(flag, str)
    }
    if not audit_has_available_time:
        flags.update({"availability_unverified", "event_time_assumed_replay"})
    return (
        value_ref,
        audit_ref,
        value_hash,
        audit_hash,
        audit_has_available_time,
        total,
        valid,
        tuple(sorted(flags)),
    )


def _item_output(
    item: Mapping[str, Any],
    *,
    output_name: str | None,
) -> dict[str, Any]:
    outputs = item.get("outputs")
    if not isinstance(outputs, list) or not outputs:
        raise DetectorConfigError(f"selected FeatureSet item {item.get('item_id')} has no outputs")
    if len(outputs) == 1:
        output = outputs[0]
        if output_name is not None and output_name not in {
            output.get("output_id"),
            output.get("output_name"),
        }:
            raise DetectorConfigError(
                f"selected output {output_name!r} does not exist for item {item['item_id']}"
            )
        return dict(output)
    if output_name is None:
        raise DetectorConfigError(
            f"multi-output item {item['item_id']} requires an exact output_name"
        )
    matches = [
        dict(output)
        for output in outputs
        if output_name in {output.get("output_id"), output.get("output_name")}
    ]
    if len(matches) != 1:
        raise DetectorConfigError(
            f"output_name {output_name!r} must identify exactly one output of {item['item_id']}"
        )
    return matches[0]


def load_registry_inputs(
    registry: Any,
    *,
    feature_set_ref: str,
    input_run_refs: Sequence[str],
    items: Sequence[Mapping[str, Any]],
    split_ref: Mapping[str, Any] | None = None,
    scope: Mapping[str, Any] | None = None,
) -> DetectorInput:
    """Resolve only explicit frozen items from completed persisted runs."""
    if not isinstance(input_run_refs, Sequence) or isinstance(input_run_refs, (str, bytes)):
        raise DetectorConfigError("input_run_refs must be an array")
    run_refs = [required_text(item, "input_run_refs[]") for item in input_run_refs]
    if not run_refs or len(set(run_refs)) != len(run_refs):
        raise DetectorConfigError("input_run_refs must be a non-empty unique array")
    catalog = FeatureCatalog(registry)
    feature_set = catalog.get_feature_set(feature_set_ref)
    if feature_set.get("status") != "frozen":
        raise DetectorConfigError("feature_set_ref must identify a frozen FeatureSet")
    resolved = {
        item["item_id"]: item
        for item in feature_set.get("resolved_items", [])
        if isinstance(item, Mapping) and isinstance(item.get("item_id"), str)
    }
    selected_ids = [required_text(item["item_id"], "items[].item_id") for item in items]
    if not selected_ids or len(set(selected_ids)) != len(selected_ids):
        raise DetectorConfigError("selected items must be non-empty and unique")
    unknown = set(selected_ids) - resolved.keys()
    if unknown:
        raise UnknownReferenceError(
            "selected items are absent from the frozen FeatureSet",
            details={"item_ids": sorted(unknown)},
        )
    unselected = sorted(resolved.keys() - set(selected_ids))

    linked_results: list[dict[str, Any]] = []
    seen_links: set[tuple[str, str]] = set()
    for run_id in run_refs:
        run = registry.get_run(run_id)
        if run is None:
            raise UnknownReferenceError(
                "input_run_refs contains an unknown Run", details={"run_id": run_id}
            )
        for link in registry.list_run_result_links(run_id):
            result = link.get("result")
            if not isinstance(result, Mapping):
                continue
            key = (result.get("result_id"), run_id)
            if key in seen_links:
                continue
            seen_links.add(key)
            linked_results.append(dict(result))

    chosen: list[SelectedResult] = []
    for selection in items:
        item_id = selection["item_id"]
        output = _item_output(resolved[item_id], output_name=selection.get("output_name"))
        feature_ref = required_text(output.get("feature_ref"), f"items.{item_id}.feature_ref")
        definition_hash = required_text(
            output.get("definition_hash"), f"items.{item_id}.definition_hash"
        )
        matches = [
            result for result in linked_results
            if result.get("feature_ref") == feature_ref
        ]
        if scope is not None:
            scope_start = iso_time(scope["start"], "scope.start")
            scope_end = iso_time(scope["end"], "scope.end")
            instruments = set(scope["instruments"])
            sessions = set(scope.get("session_filter", [])) or None
            selected_matches = []
            for result in matches:
                result_scope = result.get("scope")
                if not isinstance(result_scope, Mapping):
                    continue
                result_start = iso_time(
                    result_scope["start"], "result.scope.start",
                )
                result_end = iso_time(result_scope["end"], "result.scope.end")
                if max(scope_start, result_start) >= min(scope_end, result_end):
                    continue
                if result_scope.get("instrument_id") not in instruments:
                    continue
                if sessions is not None and result_scope.get("session_id") not in sessions:
                    continue
                selected_matches.append(result)
            matches = selected_matches
        if not matches:
            raise DetectorConfigError(
                f"selected FeatureResult is missing for item {item_id} ({feature_ref})"
            )
        scope_keys: dict[str, dict[str, Any]] = {}
        for result in matches:
            scope_key = canonical_json(result.get("scope"))
            previous = scope_keys.get(scope_key)
            if previous is not None and previous["result_id"] != result["result_id"]:
                raise DetectorConfigError(
                    f"conflicting persisted results for item {item_id} and the same scope"
                )
            scope_keys[scope_key] = result
        ordered = sorted(
            scope_keys.values(),
            key=lambda result: (
                str(result.get("scope", {}).get("instrument_id", "")),
                str(result.get("scope", {}).get("trade_date", "")),
                str(result.get("scope", {}).get("session_id", "")),
                str(result.get("scope", {}).get("start", "")),
            ),
        )
        feature = catalog.get_feature(feature_ref)
        if feature.get("definition_hash") != definition_hash:
            raise DetectorConfigError(f"Feature definition hash changed for {feature_ref}")
        if feature.get("status") != "ready":
            raise DetectorConfigError(f"selected Feature is not executable/ready: {feature_ref}")
        if feature.get("step") not in {3, 4, 5}:
            raise DetectorConfigError(f"selected Feature has unsupported upstream step: {feature_ref}")
        if feature.get("kind") == "statistical" and (
            feature.get("time_policy", {}).get("retrospective_only")
            or feature.get("retrospective_only")
        ):
            raise DetectorConfigError(f"retrospective Feature cannot be consumed online: {feature_ref}")
        for result in ordered:
            if result.get("definition_hash") != definition_hash:
                raise DetectorConfigError(f"FeatureResult definition hash changed for {feature_ref}")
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
            chosen.append(
                SelectedResult(
                    item_id=item_id,
                    output_name=str(
                        selection.get("output_name")
                        or output.get("output_name")
                        or output.get("output_id")
                    ),
                    feature_ref=feature_ref,
                    definition_hash=definition_hash,
                    feature=feature,
                    result=result,
                    value_ref=value_ref,
                    audit_ref=audit_ref,
                    value_hash=value_hash,
                    audit_hash=audit_hash,
                    audit_schema=audit_ref.schema_version,
                    audit_has_available_time=audit_known,
                    n_total=n_total,
                    n_valid=n_valid,
                    quality_flags=flags,
                )
            )

    audit_known = all(item.audit_has_available_time for item in chosen)
    flags = {
        flag for item in chosen for flag in item.quality_flags
    }
    if not audit_known:
        flags.update({"research_only", "availability_unverified", "event_time_assumed_replay"})
    effective_split = dict(split_ref or chosen[0].result.get("split_ref") or {})
    if not effective_split:
        raise DetectorConfigError("a frozen split_ref is required")
    return DetectorInput(
        feature_set_ref=feature_set_ref,
        feature_set_hash=required_text(feature_set.get("config_hash"), "FeatureSet.config_hash"),
        split_ref=effective_split,
        results=tuple(chosen),
        selected_items=tuple(selected_ids),
        unselected_items=tuple(unselected),
        audit_availability_known=audit_known,
        quality_flags=tuple(sorted(flags)),
    )


def freeze_detector_inputs(inputs: DetectorInput) -> dict[str, Any]:
    """Serialize the exact persisted value/audit bundle selected during preparation."""
    return {
        "schema_version": "detector_frozen_inputs_v1",
        "feature_set_ref": inputs.feature_set_ref,
        "feature_set_hash": inputs.feature_set_hash,
        "split_ref": dict(inputs.split_ref),
        "selected_items": list(inputs.selected_items),
        "unselected_items": list(inputs.unselected_items),
        "audit_availability_known": inputs.audit_availability_known,
        "quality_flags": list(inputs.quality_flags),
        "results": [
            {
                "item_id": item.item_id,
                "output_name": item.output_name,
                "feature_ref": item.feature_ref,
                "definition_hash": item.definition_hash,
                "feature": dict(item.feature),
                "result": dict(item.result),
                "value_ref": item.value_ref.to_dict(),
                "audit_ref": item.audit_ref.to_dict(),
                "value_hash": item.value_hash,
                "audit_hash": item.audit_hash,
                "audit_schema": item.audit_schema,
                "audit_has_available_time": item.audit_has_available_time,
                "n_total": item.n_total,
                "n_valid": item.n_valid,
                "quality_flags": list(item.quality_flags),
            }
            for item in inputs.results
        ],
    }


def restore_detector_inputs(
    frozen: Mapping[str, Any],
    *,
    registry: Any | None = None,
) -> DetectorInput:
    """Reconstruct frozen inputs without selecting replacement or newer results."""
    document = require_object(
        frozen,
        required={
            "schema_version", "feature_set_ref", "feature_set_hash", "split_ref",
            "selected_items", "unselected_items", "audit_availability_known",
            "quality_flags", "results",
        },
        path="frozen_inputs",
    )
    if document["schema_version"] != "detector_frozen_inputs_v1":
        raise DetectorConfigError("frozen_inputs.schema_version is unsupported")
    raw_results = document["results"]
    if not isinstance(raw_results, list) or not raw_results:
        raise DetectorConfigError("frozen_inputs.results must be a non-empty array")
    restored: list[SelectedResult] = []
    seen: set[tuple[str, str]] = set()
    for index, raw in enumerate(raw_results):
        item = require_object(
            raw,
            required={
                "item_id", "output_name", "feature_ref", "definition_hash", "feature",
                "result", "value_ref", "audit_ref", "value_hash", "audit_hash",
                "audit_schema", "audit_has_available_time", "n_total", "n_valid",
                "quality_flags",
            },
            path=f"frozen_inputs.results[{index}]",
        )
        result = item["result"]
        if not isinstance(result, Mapping):
            raise DetectorConfigError("frozen result must be an object")
        if registry is not None:
            current = registry.get_feature_result(str(result.get("result_id", "")))
            if current is None:
                raise DetectorConfigError("frozen input FeatureResult is no longer registered")
            for key in ("result_id", "feature_ref", "definition_hash", "scope"):
                if current.get(key) != result.get(key):
                    raise DetectorConfigError(
                        f"frozen input FeatureResult identity changed for {key}"
                    )
            health = current.get("health_checks") or []
            latest_health = health[-1].get("status") if health else None
            if latest_health in {"missing", "invalid"}:
                raise DetectorConfigError(
                    f"frozen input FeatureResult is unavailable: {latest_health}"
                )
        try:
            value_ref = ArtifactRef.from_dict(item["value_ref"])
            audit_ref = ArtifactRef.from_dict(item["audit_ref"])
        except (TypeError, ValueError) as exc:
            raise DetectorConfigError(f"frozen input artifact ref is invalid: {exc}") from exc
        (
            actual_value_ref,
            actual_audit_ref,
            actual_value_hash,
            actual_audit_hash,
            actual_audit_known,
            actual_total,
            actual_valid,
            actual_flags,
        ) = validate_result_artifacts(result)
        expected = {
            "value_ref": value_ref,
            "audit_ref": audit_ref,
            "value_hash": item["value_hash"],
            "audit_hash": item["audit_hash"],
            "audit_schema": item["audit_schema"],
            "audit_has_available_time": item["audit_has_available_time"],
            "n_total": item["n_total"],
            "n_valid": item["n_valid"],
            "quality_flags": tuple(item["quality_flags"]),
        }
        actual = {
            "value_ref": actual_value_ref,
            "audit_ref": actual_audit_ref,
            "value_hash": actual_value_hash,
            "audit_hash": actual_audit_hash,
            "audit_schema": audit_ref.schema_version,
            "audit_has_available_time": actual_audit_known,
            "n_total": actual_total,
            "n_valid": actual_valid,
            "quality_flags": actual_flags,
        }
        if expected != actual:
            raise DetectorConfigError("frozen input artifact or quality identity changed")
        key = (str(item["item_id"]), str(result["result_id"]))
        if key in seen:
            raise DetectorConfigError("frozen inputs contain duplicate item/result selection")
        seen.add(key)
        feature = item["feature"]
        if not isinstance(feature, Mapping):
            raise DetectorConfigError("frozen input feature must be an object")
        restored.append(SelectedResult(
            item_id=str(item["item_id"]),
            output_name=str(item["output_name"]),
            feature_ref=str(item["feature_ref"]),
            definition_hash=str(item["definition_hash"]),
            feature=dict(feature),
            result=dict(result),
            value_ref=actual_value_ref,
            audit_ref=actual_audit_ref,
            value_hash=actual_value_hash,
            audit_hash=actual_audit_hash,
            audit_schema=actual_audit_ref.schema_version,
            audit_has_available_time=actual_audit_known,
            n_total=actual_total,
            n_valid=actual_valid,
            quality_flags=actual_flags,
        ))
    return DetectorInput(
        feature_set_ref=str(document["feature_set_ref"]),
        feature_set_hash=str(document["feature_set_hash"]),
        split_ref=dict(document["split_ref"]),
        results=tuple(restored),
        selected_items=tuple(str(item) for item in document["selected_items"]),
        unselected_items=tuple(str(item) for item in document["unselected_items"]),
        audit_availability_known=bool(document["audit_availability_known"]),
        quality_flags=tuple(str(item) for item in document["quality_flags"]),
    )


@dataclass(frozen=True)
class QualityEvent:
    event_time: datetime
    available_time: datetime | None
    reason: str
    event_id: str | None
    evidence_id: str | None
    warning_flags: tuple[str, ...]


def iter_audit_quality_events(ref: ArtifactRef) -> Iterable[QualityEvent]:
    """Read only existing audit rows; no audit fields or history are created."""
    payload = local_file_path(ref.uri, "audit.uri")
    try:
        parquet = pq.ParquetFile(payload)
    except Exception as exc:
        raise DetectorConfigError(f"cannot open audit artifact: {exc}") from exc
    columns = {
        name
        for name in (
            "event_time",
            "available_time",
            "is_valid",
            "invalid_reason",
            "source_gap_event_ids",
            "source_gap_evidence_record_ids",
            "warning_flags",
        )
        if name in parquet.schema_arrow.names
    }
    for batch in parquet.iter_batches(batch_size=65_536, columns=sorted(columns)):
        for row in batch.to_pylist():
            is_valid = row.get("is_valid")
            invalid_reason = row.get("invalid_reason")
            if is_valid is not False and invalid_reason is None:
                continue
            event_time = row.get("event_time")
            if not isinstance(event_time, datetime):
                raise DetectorConfigError("audit event_time must be a timezone-aware timestamp")
            event_time = event_time.astimezone(UTC)
            available = row.get("available_time")
            available_time = available.astimezone(UTC) if isinstance(available, datetime) else None
            gap_ids = row.get("source_gap_event_ids") or []
            evidence_ids = row.get("source_gap_evidence_record_ids") or []
            reasons = row.get("warning_flags") or []
            yield QualityEvent(
                event_time=event_time,
                available_time=available_time,
                reason=str(
                    invalid_reason
                    or ("INVALID_AUDIT_ROW" if is_valid is False else "AUDIT_QUALITY_FLAG")
                ),
                event_id=str(gap_ids[0]) if gap_ids else None,
                evidence_id=str(evidence_ids[0]) if evidence_ids else None,
                warning_flags=tuple(sorted(str(flag) for flag in reasons)),
            )


def finite_or_none(value: Any) -> float | None:
    if value is None:
        return None
    normalized = float(value)
    return normalized if math.isfinite(normalized) else None


def timestamp_from_arrow(value: Any) -> datetime | None:
    if isinstance(value, datetime):
        return value.astimezone(UTC)
    if isinstance(value, date):
        return datetime.combine(value, datetime.min.time(), tzinfo=UTC)
    return None


def nearest_median(values: Sequence[float]) -> float:
    ordered = sorted(values)
    middle = len(ordered) // 2
    if len(ordered) % 2:
        return float(ordered[middle])
    return (float(ordered[middle - 1]) + float(ordered[middle])) / 2.0


def median_absolute_deviation(values: Sequence[float], median: float) -> float:
    return nearest_median([abs(value - median) for value in values])


def empty_table(schema: pa.Schema) -> pa.Table:
    return pa.Table.from_arrays(
        [pa.array([], type=field.type) for field in schema],
        schema=schema,
    )


def sorted_unique_ints(values: Iterable[int]) -> list[int]:
    return sorted({int(value) for value in values})


def bisect_contains(values: Sequence[Any], target: Any) -> bool:
    index = bisect_left(values, target)
    return index < len(values) and values[index] == target


def bisect_count(values: Sequence[Any], left: Any, right: Any) -> int:
    return bisect_right(values, right) - bisect_left(values, left)
