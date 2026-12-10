"""Causal Robust Z/MAD and directional CUSUM event detector (Step 06)."""

from __future__ import annotations

import heapq
import json
from collections import Counter, deque
from collections.abc import Iterable, Iterator, Mapping, Sequence
from dataclasses import dataclass, field
from datetime import UTC, datetime
from statistics import median
from typing import Any

import pyarrow as pa

from .common import (
    DetectorConfigError,
    DetectorInput,
    QualityEvent,
    SelectedResult,
    canonical_hash,
    duration_ns,
    finite_or_none,
    iso_time,
    median_absolute_deviation,
    normalize_duration,
    normalize_scope,
    require_object,
    required_text,
    strict_bool,
    strict_int,
    strict_number,
    time_text,
)

SCHEMA_VERSION = "event_engine_v1"
DETECTOR_SCORE_SCHEMA_VERSION = "detector_score_table_v1"
EVENT_TRIGGER_SCHEMA_VERSION = "event_trigger_table_v1"
EVENT_EPISODE_SCHEMA_VERSION = "event_episode_table_v1"
EVENT_QUALITY_SCHEMA_VERSION = "event_quality_report_v1"
DETECTOR_MANIFEST_SCHEMA_VERSION = "detector_manifest_v1"
EVENT_CHECKPOINT_SCHEMA_VERSION = "event_checkpoint_v1"

DIRECTIONS = ("upper", "lower", "two_sided")
DETECTORS = ("robust_z", "cusum")


DETECTOR_SCORE_SCHEMA = pa.schema([
    pa.field("instrument_id", pa.string(), nullable=False),
    pa.field("trade_date", pa.string(), nullable=False),
    pa.field("session_id", pa.string(), nullable=False),
    pa.field("item_id", pa.string(), nullable=False),
    pa.field("output_name", pa.string(), nullable=False),
    pa.field("feature_ref", pa.string(), nullable=False),
    pa.field("event_time", pa.timestamp("us", tz="UTC"), nullable=False),
    pa.field("available_time", pa.timestamp("us", tz="UTC")),
    pa.field("detected_time", pa.timestamp("us", tz="UTC")),
    pa.field("value", pa.float64()),
    pa.field("baseline_median", pa.float64()),
    pa.field("baseline_mad", pa.float64()),
    pa.field("robust_z", pa.float64()),
    pa.field("cusum_positive", pa.float64()),
    pa.field("cusum_negative", pa.float64()),
    pa.field("point_flag", pa.bool_()),
    pa.field("strong_event_flag", pa.bool_()),
    pa.field("discrete_change_flag", pa.bool_()),
    pa.field("discrete_diagnostic", pa.bool_(), nullable=False),
    pa.field("trigger_direction", pa.string()),
    pa.field("event_state", pa.string()),
    pa.field("status", pa.string(), nullable=False),
    pa.field("baseline_count", pa.int64(), nullable=False),
    pa.field("input_event_time", pa.timestamp("us", tz="UTC")),
    pa.field("input_available_time", pa.timestamp("us", tz="UTC")),
    pa.field("input_age_ms", pa.int64()),
    pa.field("input_result_id", pa.string(), nullable=False),
    pa.field("input_artifact_hash", pa.string(), nullable=False),
    pa.field("input_row_ref", pa.string()),
    pa.field("quality_flags", pa.list_(pa.string()), nullable=False),
])


EVENT_TRIGGER_SCHEMA = pa.schema([
    pa.field("trigger_id", pa.string(), nullable=False),
    pa.field("episode_id", pa.string(), nullable=False),
    pa.field("detector_id", pa.string(), nullable=False),
    pa.field("event_type", pa.string(), nullable=False),
    pa.field("instrument_id", pa.string(), nullable=False),
    pa.field("trade_date", pa.string(), nullable=False),
    pa.field("session_id", pa.string(), nullable=False),
    pa.field("item_id", pa.string(), nullable=False),
    pa.field("output_name", pa.string(), nullable=False),
    pa.field("feature_ref", pa.string(), nullable=False),
    pa.field("direction", pa.string(), nullable=False),
    pa.field("trigger_time", pa.timestamp("us", tz="UTC"), nullable=False),
    pa.field("available_time", pa.timestamp("us", tz="UTC")),
    pa.field("detected_time", pa.timestamp("us", tz="UTC")),
    pa.field("robust_z", pa.float64()),
    pa.field("cusum_positive", pa.float64()),
    pa.field("cusum_negative", pa.float64()),
    pa.field("raw_strength", pa.float64()),
    pa.field("strength", pa.string(), nullable=False),
    pa.field("confidence", pa.float64()),
    pa.field("sampling_interval", pa.string(), nullable=False),
    pa.field("config_hash", pa.string(), nullable=False),
    pa.field("input_result_id", pa.string(), nullable=False),
    pa.field("input_artifact_hash", pa.string(), nullable=False),
    pa.field("input_row_ref", pa.string()),
    pa.field("quality_flags", pa.list_(pa.string()), nullable=False),
])


EVENT_EPISODE_SCHEMA = pa.schema([
    pa.field("episode_id", pa.string(), nullable=False),
    pa.field("detector_id", pa.string(), nullable=False),
    pa.field("event_type", pa.string(), nullable=False),
    pa.field("instrument_id", pa.string(), nullable=False),
    pa.field("trade_date", pa.string(), nullable=False),
    pa.field("session_id", pa.string(), nullable=False),
    pa.field("item_id", pa.string(), nullable=False),
    pa.field("output_name", pa.string(), nullable=False),
    pa.field("feature_ref", pa.string(), nullable=False),
    pa.field("direction", pa.string(), nullable=False),
    pa.field("start_time", pa.timestamp("us", tz="UTC"), nullable=False),
    pa.field("trigger_time", pa.timestamp("us", tz="UTC"), nullable=False),
    pa.field("detected_time", pa.timestamp("us", tz="UTC")),
    pa.field("end_time", pa.timestamp("us", tz="UTC")),
    pa.field("censor_time", pa.timestamp("us", tz="UTC")),
    pa.field("last_valid_time", pa.timestamp("us", tz="UTC")),
    pa.field("observed_duration_ms", pa.int64()),
    pa.field("duration_ms", pa.int64()),
    pa.field("peak_time", pa.timestamp("us", tz="UTC")),
    pa.field("robust_z_peak", pa.float64()),
    pa.field("cusum_peak", pa.float64()),
    pa.field("strength", pa.string(), nullable=False),
    pa.field("confidence", pa.float64()),
    pa.field("end_reason", pa.string()),
    pa.field("left_truncated", pa.bool_(), nullable=False),
    pa.field("right_censored", pa.bool_(), nullable=False),
    pa.field("new_start_in_scope", pa.bool_(), nullable=False),
    pa.field("member_trigger_ids", pa.list_(pa.string()), nullable=False),
    pa.field("boundary_evidence_json", pa.string()),
    pa.field("sampling_interval", pa.string(), nullable=False),
    pa.field("config_hash", pa.string(), nullable=False),
    pa.field("input_result_ids", pa.list_(pa.string()), nullable=False),
    pa.field("quality_flags", pa.list_(pa.string()), nullable=False),
])


def resolve_event_config(raw: Mapping[str, Any]) -> dict[str, Any]:
    """Apply versioned defaults and strict event_engine_v1 validation."""
    root = dict(raw)
    if "event_engine" in root:
        if set(root) != {"event_engine"}:
            raise DetectorConfigError("event_engine must be the only root configuration field")
        root = root["event_engine"]
        if not isinstance(root, Mapping):
            raise DetectorConfigError("event_engine must be an object")
        root = dict(root)
    config = require_object(
        root,
        required={
            "schema_version",
            "feature_set_ref",
            "input_run_refs",
            "split_ref",
            "scope",
            "sampling",
            "items",
        },
        optional={
            "enabled",
            "missing_dependencies",
            "availability_mode",
            "unknown_availability_policy",
            "robust_z",
            "cusum",
        },
        path="event_engine",
    )
    if config["schema_version"] != SCHEMA_VERSION:
        raise DetectorConfigError(f"event_engine.schema_version must be {SCHEMA_VERSION}")
    if not strict_bool(config.get("enabled", True), "event_engine.enabled"):
        raise DetectorConfigError("event_engine.enabled must be true for execution")
    if config.get("missing_dependencies", "error") != "error":
        raise DetectorConfigError("event_engine.missing_dependencies must be error")
    if config.get("availability_mode", "research_only") != "research_only":
        raise DetectorConfigError("event_engine.availability_mode must be research_only")
    if config.get("unknown_availability_policy", "event_time_replay") != "event_time_replay":
        raise DetectorConfigError(
            "event_engine.unknown_availability_policy must be event_time_replay"
        )
    feature_set_ref = required_text(config["feature_set_ref"], "event_engine.feature_set_ref")
    if not isinstance(config["input_run_refs"], list) or not config["input_run_refs"]:
        raise DetectorConfigError("event_engine.input_run_refs must be a non-empty array")
    input_run_refs = [
        required_text(item, "event_engine.input_run_refs[]")
        for item in config["input_run_refs"]
    ]
    if len(set(input_run_refs)) != len(input_run_refs):
        raise DetectorConfigError("event_engine.input_run_refs must be unique")
    split_ref = require_object(
        config["split_ref"],
        required={"uri", "content_hash", "split_id"},
        path="event_engine.split_ref",
    )
    scope = normalize_scope(config["scope"], path="event_engine.scope")

    sampling = require_object(
        config["sampling"],
        required={
            "interval",
            "grid_origin",
            "alignment",
            "max_feature_age",
            "on_gap",
            "on_session_boundary",
        },
        path="event_engine.sampling",
    )
    interval = normalize_duration(sampling["interval"], "event_engine.sampling.interval")
    max_age = normalize_duration(
        sampling["max_feature_age"], "event_engine.sampling.max_feature_age"
    )
    if sampling["grid_origin"] != "session_start":
        raise DetectorConfigError("sampling.grid_origin must be session_start")
    if sampling["alignment"] != "backward_asof":
        raise DetectorConfigError("sampling.alignment must be backward_asof")
    if sampling["on_gap"] != "reset":
        raise DetectorConfigError("sampling.on_gap must be reset")
    if sampling["on_session_boundary"] != "reset":
        raise DetectorConfigError("sampling.on_session_boundary must be reset")

    robust_raw = dict(config.get("robust_z", {}))
    robust_defaults = {
        "baseline_window": "5m",
        "min_obs": 100,
        "scale": "MAD",
        "scale_multiplier": 1.4826,
        "event_threshold": 3.0,
        "strong_event_threshold": 4.0,
        "mad_zero_policy": "discrete_change",
    }
    robust = require_object(
        {**robust_defaults, **robust_raw},
        required=set(robust_defaults),
        path="event_engine.robust_z",
    )
    window = normalize_duration(
        robust["baseline_window"], "event_engine.robust_z.baseline_window"
    )
    min_obs = strict_int(robust["min_obs"], "event_engine.robust_z.min_obs", minimum=1)
    capacity = int(window // interval)
    if capacity < min_obs:
        raise DetectorConfigError(
            "robust_z.min_obs exceeds the number of sampling slots in baseline_window"
        )
    if robust["scale"] != "MAD":
        raise DetectorConfigError("robust_z.scale must be MAD")
    if robust["mad_zero_policy"] != "discrete_change":
        raise DetectorConfigError("robust_z.mad_zero_policy must be discrete_change")
    scale_multiplier = strict_number(
        robust["scale_multiplier"],
        "event_engine.robust_z.scale_multiplier",
        minimum=0,
        exclusive_minimum=True,
    )
    event_threshold = strict_number(
        robust["event_threshold"],
        "event_engine.robust_z.event_threshold",
        minimum=0,
        exclusive_minimum=True,
    )
    strong_threshold = strict_number(
        robust["strong_event_threshold"],
        "event_engine.robust_z.strong_event_threshold",
        minimum=0,
        exclusive_minimum=True,
    )
    if strong_threshold < event_threshold:
        raise DetectorConfigError(
            "robust_z.strong_event_threshold must be >= event_threshold"
        )

    cusum_raw = dict(config.get("cusum", {}))
    cusum_defaults = {
        "input": "robust_z",
        "k": 0.5,
        "h": 5.0,
        "reset_threshold": 0.5,
        "reset_duration": "3s",
    }
    cusum = require_object(
        {**cusum_defaults, **cusum_raw},
        required=set(cusum_defaults),
        path="event_engine.cusum",
    )
    if cusum["input"] != "robust_z":
        raise DetectorConfigError("cusum.input must be robust_z")
    cusum_k = strict_number(cusum["k"], "event_engine.cusum.k", minimum=0)
    cusum_h = strict_number(
        cusum["h"], "event_engine.cusum.h", minimum=0, exclusive_minimum=True
    )
    reset_threshold = strict_number(
        cusum["reset_threshold"], "event_engine.cusum.reset_threshold", minimum=0
    )
    reset_duration = normalize_duration(
        cusum["reset_duration"], "event_engine.cusum.reset_duration"
    )

    if not isinstance(config["items"], list) or not config["items"]:
        raise DetectorConfigError("event_engine.items must be a non-empty array")
    items = []
    item_ids: set[str] = set()
    for index, raw_item in enumerate(config["items"]):
        item = require_object(
            raw_item,
            required={"item_id", "direction", "detectors"},
            optional={"output_name"},
            path=f"event_engine.items[{index}]",
        )
        item_id = required_text(item["item_id"], f"event_engine.items[{index}].item_id")
        if item_id in item_ids:
            raise DetectorConfigError("event_engine.items item_id values must be unique")
        item_ids.add(item_id)
        direction = item["direction"]
        if direction not in DIRECTIONS:
            raise DetectorConfigError(
                f"event_engine.items[{index}].direction must be one of {DIRECTIONS}"
            )
        detectors = item["detectors"]
        if not isinstance(detectors, list) or not detectors or len(set(detectors)) != len(detectors):
            raise DetectorConfigError(
                f"event_engine.items[{index}].detectors must be a non-empty unique array"
            )
        if any(detector not in DETECTORS for detector in detectors):
            raise DetectorConfigError(
                f"event_engine.items[{index}].detectors contains an unsupported detector"
            )
        normalized_item = {
            "item_id": item_id,
            "direction": direction,
            "detectors": list(detectors),
        }
        if "output_name" in item:
            normalized_item["output_name"] = required_text(
                item["output_name"], f"event_engine.items[{index}].output_name"
            )
        items.append(normalized_item)

    return {
        "schema_version": SCHEMA_VERSION,
        "enabled": True,
        "feature_set_ref": feature_set_ref,
        "input_run_refs": input_run_refs,
        "split_ref": split_ref,
        "scope": scope,
        "missing_dependencies": "error",
        "availability_mode": "research_only",
        "unknown_availability_policy": "event_time_replay",
        "sampling": {
            "interval": duration_ns(interval),
            "grid_origin": "session_start",
            "alignment": "backward_asof",
            "max_feature_age": duration_ns(max_age),
            "on_gap": "reset",
            "on_session_boundary": "reset",
        },
        "robust_z": {
            "baseline_window": duration_ns(window),
            "min_obs": min_obs,
            "scale": "MAD",
            "scale_multiplier": scale_multiplier,
            "event_threshold": event_threshold,
            "strong_event_threshold": strong_threshold,
            "mad_zero_policy": "discrete_change",
        },
        "cusum": {
            "input": "robust_z",
            "k": cusum_k,
            "h": cusum_h,
            "reset_threshold": reset_threshold,
            "reset_duration": duration_ns(reset_duration),
        },
        "items": items,
    }


def event_semantic_config(config: Mapping[str, Any]) -> dict[str, Any]:
    config_identity = {
        key: value for key, value in config.items() if key != "scope"
    }
    config_identity["split_ref"] = {
        "content_hash": config["split_ref"]["content_hash"],
        "split_id": config["split_ref"]["split_id"],
    }
    return config_identity


def event_config_hash(config: Mapping[str, Any]) -> str:
    return canonical_hash(event_semantic_config(config))


def event_identity(config: Mapping[str, Any], inputs: DetectorInput) -> dict[str, Any]:
    config_identity = event_semantic_config(config)
    return {
        "schema_version": "event_identity_v1",
        "config": config_identity,
        "feature_set_ref": inputs.feature_set_ref,
        "feature_set_hash": inputs.feature_set_hash,
        "input_results": sorted(
            (
                {
                    "result_id": result.result["result_id"],
                    "feature_ref": result.feature_ref,
                    "definition_hash": result.definition_hash,
                    "value_hash": result.value_hash,
                    "audit_hash": result.audit_hash,
                    "audit_schema": result.audit_schema,
                }
                for result in inputs.results
            ),
            key=lambda item: (
                item["feature_ref"],
                item["result_id"],
            ),
        ),
    }


def event_execution_identity(
    config: Mapping[str, Any],
    inputs: DetectorInput,
    *,
    code_revision: str,
) -> dict[str, Any]:
    """Bind one logical event identity to its exact publication boundary.

    Logical event/detector IDs deliberately exclude the publication scope.  The
    Run, stage, checkpoint, and artifact producer identity must not: two
    requests over different scopes are separate executions even when they
    describe the same event logic.
    """
    if not isinstance(code_revision, str) or not code_revision.strip():
        raise DetectorConfigError("code_revision must be a non-empty string")
    logical_identity_hash = canonical_hash(event_identity(config, inputs))
    return {
        "schema_version": "event_execution_identity_v1",
        "logical_identity_hash": logical_identity_hash,
        "scope": dict(config["scope"]),
        "split_ref": {
            "content_hash": config["split_ref"]["content_hash"],
            "split_id": config["split_ref"]["split_id"],
        },
        "code_revision": code_revision,
    }


@dataclass(frozen=True)
class EventRunContext:
    instrument_id: str
    trade_date: str
    session_id: str
    session_start: datetime
    authorized_start: datetime
    scope_start: datetime
    scope_end: datetime
    unknown_availability: bool
    base_quality_flags: tuple[str, ...]


@dataclass
class OpenEpisode:
    episode_id: str
    detector_id: str
    event_type: str
    direction: str
    start: datetime
    trigger_time: datetime
    available_time: datetime | None
    detected_time: datetime | None
    strength: str
    trigger_ids: list[str] = field(default_factory=list)
    peak_time: datetime | None = None
    robust_z_peak: float | None = None
    cusum_peak: float | None = None
    quality_flags: set[str] = field(default_factory=set)
    boundary_evidence: dict[str, Any] | None = None


@dataclass
class ClosedEpisode:
    episode: OpenEpisode
    end: datetime | None
    censor: datetime | None
    last_valid: datetime | None
    end_reason: str
    left_truncated: bool
    right_censored: bool


class _ValueFeed:
    """One-pass event-time input stream with availability-aware backward as-of."""

    def __init__(self, rows: Iterable[Mapping[str, Any]], replay_unknown: bool):
        self._iterator = iter(rows)
        self._replay_unknown = replay_unknown
        self._next: dict[str, Any] | None = None
        self._exhausted = False
        self._ready: list[tuple[float, int, dict[str, Any]]] = []
        self._pending: list[tuple[datetime, int, dict[str, Any]]] = []
        self._sequence = 0
        self.latest: dict[str, Any] | None = None

    def _advance(self) -> None:
        if self._exhausted:
            return
        try:
            self._next = dict(next(self._iterator))
        except StopIteration:
            self._next = None
            self._exhausted = True

    @staticmethod
    def _timestamp(value: Any) -> datetime:
        if not isinstance(value, datetime):
            raise DetectorConfigError("persisted feature event_time must be a timestamp")
        return value.astimezone(UTC)

    def advance(self, grid_time: datetime) -> None:
        if self._next is None and not self._exhausted:
            self._advance()
        while not self._exhausted and self._next is not None:
            event_time = self._timestamp(self._next["event_time"])
            if event_time > grid_time:
                break
            row = self._next
            available = row.get("available_time")
            if self._replay_unknown and available is None or available is not None and available.astimezone(UTC) <= grid_time:
                heapq.heappush(
                    self._ready,
                    (-event_time.timestamp(), self._sequence, row),
                )
            elif available is not None:
                heapq.heappush(
                    self._pending,
                    (available.astimezone(UTC), self._sequence, row),
                )
            self._sequence += 1
            self._advance()
        while self._pending and self._pending[0][0] <= grid_time:
            _, sequence, row = heapq.heappop(self._pending)
            event_time = self._timestamp(row["event_time"])
            heapq.heappush(self._ready, (-event_time.timestamp(), -sequence, row))
        if self._ready:
            self.latest = self._ready[0][2]


class _AuditFeed:
    def __init__(self, events: Iterable[QualityEvent]):
        self._iterator = iter(events)
        self._next: QualityEvent | None = None
        self._exhausted = False
        self.active: deque[QualityEvent] = deque()
        self.known = True

    def _advance(self) -> None:
        if self._exhausted:
            return
        try:
            self._next = next(self._iterator)
        except StopIteration:
            self._next = None
            self._exhausted = True

    def advance(self, grid_time: datetime, matched_time: datetime | None) -> None:
        if self._next is None and not self._exhausted:
            self._advance()
        while not self._exhausted and self._next is not None:
            if self._next.event_time > grid_time:
                break
            self.active.append(self._next)
            if self._next.available_time is None:
                self.known = False
            self._advance()
        if matched_time is None:
            self.active.clear()
        else:
            while self.active and self.active[0].event_time < matched_time:
                self.active.popleft()

    def gaps(
        self,
        grid_time: datetime,
        matched_time: datetime | None,
        *,
        audit_known: bool,
    ) -> list[QualityEvent]:
        if matched_time is None:
            return []
        result = []
        for event in self.active:
            if event.event_time < matched_time or event.event_time > grid_time:
                continue
            if audit_known and (
                event.available_time is None or event.available_time > grid_time
            ):
                continue
            result.append(event)
        return result


def _direction_sign(direction: str) -> int | None:
    return {"upper": 1, "lower": -1, "two_sided": 0}[direction]


def _trigger_direction(z: float, direction: str, threshold: float) -> int | None:
    if direction == "upper" and z >= threshold:
        return 1
    if direction == "lower" and z <= -threshold:
        return -1
    if direction == "two_sided" and abs(z) >= threshold:
        return 1 if z >= 0 else -1
    return None


def _strength(z: float | None, event_threshold: float, strong_threshold: float) -> str:
    if z is None:
        return "discrete"
    if abs(z) >= strong_threshold:
        return "strong"
    if abs(z) >= event_threshold:
        return "event"
    return "normal"


class EventSeriesProcessor:
    """Deterministic point-wise state machine for one persisted series."""

    def __init__(
        self,
        *,
        config: Mapping[str, Any],
        selection: SelectedResult,
        direction: str,
        enabled_detectors: Sequence[str],
        context: EventRunContext,
        run_identity_hash: str,
    ):
        self.config = config
        self.selection = selection
        self.direction = direction
        self.robust_enabled = "robust_z" in enabled_detectors
        self.cusum_enabled = "cusum" in enabled_detectors
        self.context = context
        self.identity_hash = run_identity_hash
        self.config_hash = event_config_hash(config)
        self.detector_id = self._detector_id()
        self.window = normalize_duration(
            config["robust_z"]["baseline_window"], "baseline_window"
        )
        self.interval = normalize_duration(config["sampling"]["interval"], "interval")
        self.max_age = normalize_duration(
            config["sampling"]["max_feature_age"], "max_feature_age"
        )
        self.min_obs = int(config["robust_z"]["min_obs"])
        self.scale_multiplier = float(config["robust_z"]["scale_multiplier"])
        self.event_threshold = float(config["robust_z"]["event_threshold"])
        self.strong_threshold = float(config["robust_z"]["strong_event_threshold"])
        self.cusum_k = float(config["cusum"]["k"])
        self.cusum_h = float(config["cusum"]["h"])
        self.reset_threshold = float(config["cusum"]["reset_threshold"])
        self.reset_duration = normalize_duration(
            config["cusum"]["reset_duration"], "reset_duration"
        )
        self.baseline: deque[float] = deque()
        self.baseline_unknown = 0
        self.cusum_positive = 0.0
        self.cusum_negative = 0.0
        self.cusum_state = "NORMAL"
        self.recovery_start: datetime | None = None
        self.cusum_episode: OpenEpisode | None = None
        self.point_episode: OpenEpisode | None = None
        self.closed_episodes: list[ClosedEpisode] = []
        self.triggers: list[dict[str, Any]] = []
        self.score_count = 0
        self.valid_count = 0
        self.detectable_count = 0
        self.warmup_count = 0
        self.invalid_counts: Counter[str] = Counter()
        self.state_counts: Counter[str] = Counter()
        self.trigger_count = 0
        self.episode_count = 0
        self.left_truncated_count = 0
        self.new_start_count = 0
        self.right_censored_count = 0
        self.first_time: datetime | None = None
        self.last_time: datetime | None = None
        self.last_valid_time: datetime | None = None
        self.last_grid_time: datetime | None = None
        self.last_matched_time: datetime | None = None

    def _detector_id(self) -> str:
        return "det_" + canonical_hash({
            "identity": self.identity_hash,
            "item_id": self.selection.item_id,
            "feature_ref": self.selection.feature_ref,
            "direction": self.direction,
            "detectors": [
                name
                for name, enabled in (
                    ("robust_z", self.robust_enabled),
                    ("cusum", self.cusum_enabled),
                )
                if enabled
            ],
        }).removeprefix("sha256:")[:32]

    def _logical_id(self, kind: str, event_type: str, direction: str, at: datetime) -> str:
        digest = canonical_hash({
            "identity": self.identity_hash,
            "detector_id": self.detector_id,
            "event_type": event_type,
            "direction": direction,
            "time": time_text(at),
            "kind": kind,
        }).removeprefix("sha256:")
        return f"{kind}_{digest[:32]}"

    def _base_flags(self, extra: Iterable[str] = ()) -> list[str]:
        flags = set(self.context.base_quality_flags)
        flags.update(self.selection.quality_flags)
        if self.context.unknown_availability:
            flags.update({"research_only", "availability_unverified", "event_time_replayed"})
        flags.update(extra)
        return sorted(flags)

    def _close_point(self, at: datetime, reason: str) -> None:
        if self.point_episode is None:
            return
        self.closed_episodes.append(
            ClosedEpisode(
                episode=self.point_episode,
                end=at,
                censor=None,
                last_valid=at,
                end_reason=reason,
                left_truncated=self.point_episode.start < self.context.scope_start,
                right_censored=False,
            )
        )
        self.point_episode = None

    def _censor_open(self, at: datetime, reason: str) -> None:
        for open_episode in (self.point_episode, self.cusum_episode):
            if open_episode is None:
                continue
            self.closed_episodes.append(
                ClosedEpisode(
                    episode=open_episode,
                    end=None,
                    censor=at,
                    last_valid=self.last_valid_time,
                    end_reason=reason,
                    left_truncated=open_episode.start < self.context.scope_start,
                    right_censored=True,
                )
            )
        self.point_episode = None
        self.cusum_episode = None

    def _reset(self) -> None:
        self.baseline.clear()
        self.baseline_unknown = 0
        self.cusum_positive = 0.0
        self.cusum_negative = 0.0
        self.cusum_state = "NORMAL"
        self.recovery_start = None

    def _update_peak(
        self,
        episode: OpenEpisode,
        at: datetime,
        robust_z: float | None,
        cusum_peak: float | None,
    ) -> None:
        z_abs = abs(robust_z) if robust_z is not None else None
        current = (
            abs(episode.robust_z_peak)
            if episode.robust_z_peak is not None
            else None
        )
        if z_abs is not None and (current is None or z_abs > current):
            episode.robust_z_peak = robust_z
            episode.cusum_peak = cusum_peak
            episode.peak_time = at
        elif (
            cusum_peak is not None
            and episode.cusum_peak is not None
            and abs(cusum_peak) > abs(episode.cusum_peak)
        ):
            episode.cusum_peak = cusum_peak
            episode.peak_time = at

    def _record_trigger(
        self,
        *,
        episode: OpenEpisode,
        event_type: str,
        at: datetime,
        z: float | None,
        raw_strength: float | None,
        strength: str,
        available: datetime | None,
        detected: datetime | None,
        input_row_ref: str | None,
        flags: Iterable[str],
    ) -> str:
        event_direction = episode.direction
        trigger_id = self._logical_id("trigger", event_type, event_direction, at)
        episode.trigger_ids.append(trigger_id)
        if self.context.scope_start <= at < self.context.scope_end:
            self.triggers.append({
                "trigger_id": trigger_id,
                "episode_id": episode.episode_id,
                "detector_id": self.detector_id,
                "event_type": event_type,
                "instrument_id": self.context.instrument_id,
                "trade_date": self.context.trade_date,
                "session_id": self.context.session_id,
                "item_id": self.selection.item_id,
                "output_name": self.selection.output_name,
                "feature_ref": self.selection.feature_ref,
                "direction": event_direction,
                "trigger_time": at,
                "available_time": available,
                "detected_time": detected,
                "robust_z": z,
                "cusum_positive": self.cusum_positive if self.cusum_enabled else None,
                "cusum_negative": self.cusum_negative if self.cusum_enabled else None,
                "raw_strength": raw_strength,
                "strength": strength,
                "confidence": None,
                "sampling_interval": self.config["sampling"]["interval"],
                "config_hash": self.config_hash,
                "input_result_id": self.selection.result["result_id"],
                "input_artifact_hash": self.selection.value_hash,
                "input_row_ref": input_row_ref,
                "quality_flags": sorted(set(flags)),
            })
            self.trigger_count += 1
        return trigger_id

    def _open_point(
        self,
        *,
        event_type: str,
        direction: str,
        at: datetime,
        available: datetime | None,
        detected: datetime | None,
        z: float | None,
        raw_strength: float,
        strength: str,
        input_row_ref: str | None,
        flags: Iterable[str],
    ) -> dict[str, Any]:
        episode_id = self._logical_id("episode", event_type, direction, at)
        episode = OpenEpisode(
            episode_id=episode_id,
            detector_id=self.detector_id,
            event_type=event_type,
            direction=direction,
            start=at,
            trigger_time=at,
            available_time=available,
            detected_time=detected,
            strength=strength,
            peak_time=at,
            robust_z_peak=z,
            cusum_peak=None,
            quality_flags=set(flags),
        )
        self._record_trigger(
            episode=episode,
            event_type=event_type,
            at=at,
            z=z,
            raw_strength=raw_strength,
            strength=strength,
            available=available,
            detected=detected,
            input_row_ref=input_row_ref,
            flags=flags,
        )
        self.point_episode = episode
        return {
            "episode_id": episode_id,
            "available_time": available,
            "detected_time": detected,
            "direction": direction,
            "strength": strength,
        }

    def process(
        self,
        rows: Iterable[Mapping[str, Any]],
        audit_events: Iterable[QualityEvent],
        *,
        output_start: datetime | None = None,
        output_end: datetime | None = None,
        start_grid_time: datetime | None = None,
    ) -> Iterator[dict[str, Any]]:
        value_feed = _ValueFeed(rows, replay_unknown=True)
        audit_feed = _AuditFeed(audit_events)
        grid_time = start_grid_time or self.context.session_start
        if start_grid_time is not None:
            replay_through = start_grid_time - self.interval
            value_feed.advance(replay_through)
            audit_feed.advance(replay_through, self.last_matched_time)
        report_start = output_start or self.context.scope_start
        report_end = output_end or self.context.scope_end
        while grid_time < report_end:
            value_feed.advance(grid_time)
            latest = value_feed.latest
            matched_time = None
            if latest is not None:
                matched = latest.get("event_time")
                if isinstance(matched, datetime):
                    matched_time = matched.astimezone(UTC)
            audit_feed.advance(grid_time, matched_time)
            audit_known = self.selection.audit_has_available_time and audit_feed.known
            gaps = audit_feed.gaps(
                grid_time, matched_time, audit_known=audit_known
            )

            status = "NORMAL"
            reason_flags: set[str] = set()
            row_ref = None
            value: float | None = None
            input_event_time = None
            input_available_time = None
            input_age_ms = None
            current_unknown = self.context.unknown_availability or not audit_known
            if latest is None:
                status = "NO_INPUT"
                reason_flags.add("NO_INPUT")
            else:
                row_ref = (
                    str(latest.get("record_id"))
                    if latest.get("record_id") is not None
                    else (
                        f"{self.selection.result['result_id']}:"
                        f"{time_text(matched_time) if matched_time else 'unknown'}"
                    )
                )
                value = finite_or_none(latest.get("value"))
                input_event_time = matched_time
                raw_available = latest.get("available_time")
                input_available_time = (
                    raw_available.astimezone(UTC)
                    if isinstance(raw_available, datetime)
                    else None
                )
                current_unknown = current_unknown or input_available_time is None
                if matched_time is not None:
                    input_age_ms = max(
                        0,
                        int((grid_time - matched_time).total_seconds() * 1000),
                    )
                if matched_time is None or input_age_ms > int(self.max_age.total_seconds() * 1000):
                    status = "INVALID_STALE"
                    reason_flags.add("STALE_DATA")
                elif gaps:
                    status = "KNOWN_SOURCE_GAP"
                    reason_flags.add("KNOWN_SOURCE_GAP")
                    reason_flags.update(
                        flag for event in gaps for flag in event.warning_flags
                    )
                elif value is None:
                    status = "INVALID_INPUT"
                    reason_flags.add("INVALID_INPUT")

            baseline_values = list(self.baseline)
            decision_baseline_count = len(baseline_values)
            baseline_median = median(baseline_values) if baseline_values else None
            baseline_mad = (
                median_absolute_deviation(baseline_values, baseline_median)
                if baseline_values and baseline_median is not None
                else None
            )
            z: float | None = None
            point_flag: bool | None = None
            strong_flag: bool | None = None
            discrete_flag: bool | None = None
            discrete_diagnostic = False
            trigger_direction: str | None = None
            event_state: str | None = None
            raw_strength: float | None = None
            row_available: datetime | None = None
            row_detected: datetime | None = None
            status_is_valid = status == "NORMAL"
            warmup = False
            if status_is_valid and value is not None:
                if len(self.baseline) < self.min_obs:
                    warmup = True
                    status = "WARMUP"
                elif baseline_median is not None and baseline_mad is not None:
                    scale = self.scale_multiplier * baseline_mad
                    if scale > 0:
                        z = (value - baseline_median) / scale
                    elif value == baseline_median:
                        z = 0.0
                    else:
                        discrete_diagnostic = True
                        status = "DISCRETE_CHANGE"
                        trigger_direction = None
                        delta = value - baseline_median
                        allowed = (
                            self.direction == "two_sided"
                            or (self.direction == "upper" and delta > 0)
                            or (self.direction == "lower" and delta < 0)
                        )
                        if self.robust_enabled and allowed:
                            discrete_flag = True
                            trigger_direction = "upper" if delta > 0 else "lower"
                        elif self.robust_enabled:
                            discrete_flag = False
                        raw_strength = abs(delta)
                        if self.robust_enabled:
                            point_flag = None
                            strong_flag = None
                            episode_direction = trigger_direction
                            if (
                                self.point_episode is not None
                                and (
                                    episode_direction is None
                                    or self.point_episode.direction != episode_direction
                                    or self.point_episode.event_type != "DISCRETE_CHANGE"
                                )
                            ):
                                self._close_point(grid_time, "direction_or_type_change")
                            if discrete_flag and episode_direction is not None:
                                if (
                                    self.point_episode is None
                                    or self.point_episode.direction != episode_direction
                                ):
                                    self._open_point(
                                        event_type="DISCRETE_CHANGE",
                                        direction=episode_direction,
                                        at=grid_time,
                                        available=input_available_time,
                                        detected=None,
                                        z=None,
                                        raw_strength=raw_strength,
                                        strength="discrete",
                                        input_row_ref=row_ref,
                                        flags=self._base_flags(reason_flags),
                                    )
                                else:
                                    trigger_id = self._record_trigger(
                                        episode=self.point_episode,
                                        event_type="DISCRETE_CHANGE",
                                        at=grid_time,
                                        z=None,
                                        raw_strength=raw_strength,
                                        strength="discrete",
                                        available=input_available_time,
                                        detected=None,
                                        input_row_ref=row_ref,
                                        flags=self._base_flags(reason_flags),
                                    )
                                    del trigger_id
                        # CUSUM is suspended, not reset, at a discrete point.
                        event_state = None
                        self.recovery_start = None
                if not warmup and status == "NORMAL" and z is not None:
                    if self.robust_enabled:
                        point_direction = _trigger_direction(
                            z, self.direction, self.event_threshold
                        )
                        point_flag = point_direction is not None
                        strong_flag = (
                            _trigger_direction(z, self.direction, self.strong_threshold)
                            is not None
                        )
                        trigger_direction = (
                            "upper"
                            if point_direction == 1
                            else "lower"
                            if point_direction == -1
                            else None
                        )
                    if self.cusum_enabled:
                        direction_sign = _direction_sign(self.direction)
                        if direction_sign in {None, 0, 1}:
                            self.cusum_positive = max(
                                0.0, self.cusum_positive + z - self.cusum_k
                            )
                        if direction_sign in {None, 0, -1}:
                            self.cusum_negative = min(
                                0.0, self.cusum_negative + z + self.cusum_k
                            )
                        if self.cusum_state == "NORMAL":
                            plus_trigger = (
                                direction_sign in {None, 0, 1}
                                and self.cusum_positive >= self.cusum_h
                            )
                            minus_trigger = (
                                direction_sign in {None, 0, -1}
                                and self.cusum_negative <= -self.cusum_h
                            )
                            changed_direction = None
                            if plus_trigger or minus_trigger:
                                plus_excess = self.cusum_positive - self.cusum_h
                                minus_excess = -self.cusum_negative - self.cusum_h
                                changed_direction = (
                                    "upper"
                                    if plus_excess >= minus_excess
                                    else "lower"
                                )
                            if changed_direction is not None:
                                self.cusum_state = "CHANGED"
                                self.recovery_start = None
                                event_type = (
                                    "STRONG_STRUCTURAL_EVENT"
                                    if point_flag
                                    else "PERSISTENT_SHIFT"
                                )
                                detected = (
                                    None
                                    if current_unknown
                                    else max(grid_time, input_available_time or grid_time)
                                )
                                episode_id = self._logical_id(
                                    "episode", event_type, changed_direction, grid_time
                                )
                                self.cusum_episode = OpenEpisode(
                                    episode_id=episode_id,
                                    detector_id=self.detector_id,
                                    event_type=event_type,
                                    direction=changed_direction,
                                    start=grid_time,
                                    trigger_time=grid_time,
                                    available_time=None if current_unknown else detected,
                                    detected_time=detected,
                                    strength="event",
                                    peak_time=grid_time,
                                    robust_z_peak=z,
                                    cusum_peak=max(
                                        self.cusum_positive, -self.cusum_negative
                                    ),
                                    quality_flags=set(self._base_flags(reason_flags)),
                                )
                                self._record_trigger(
                                    episode=self.cusum_episode,
                                    event_type=event_type,
                                    at=grid_time,
                                    z=z,
                                    raw_strength=None,
                                    strength="event",
                                    available=None if current_unknown else detected,
                                    detected=detected,
                                    input_row_ref=row_ref,
                                    flags=self._base_flags(reason_flags),
                                )
                        else:
                            if abs(z) < self.reset_threshold:
                                if self.recovery_start is None:
                                    self.recovery_start = grid_time
                                if grid_time - self.recovery_start >= self.reset_duration:
                                    if self.cusum_episode is not None:
                                        self._update_peak(
                                            self.cusum_episode,
                                            grid_time,
                                            z,
                                            max(self.cusum_positive, -self.cusum_negative),
                                        )
                                        self.closed_episodes.append(
                                            ClosedEpisode(
                                                episode=self.cusum_episode,
                                                end=grid_time,
                                                censor=None,
                                                last_valid=grid_time,
                                                end_reason="recovered",
                                                left_truncated=(
                                                    self.cusum_episode.start
                                                    < self.context.scope_start
                                                ),
                                                right_censored=False,
                                            )
                                        )
                                    self.cusum_episode = None
                                    self.cusum_state = "NORMAL"
                                    self.recovery_start = None
                                    self.cusum_positive = 0.0
                                    self.cusum_negative = 0.0
                            else:
                                self.recovery_start = None
                                if self.cusum_episode is not None:
                                    self._update_peak(
                                        self.cusum_episode,
                                        grid_time,
                                        z,
                                        max(self.cusum_positive, -self.cusum_negative),
                                    )
                    point_event = bool(point_flag)
                    cusum_event = self.cusum_enabled and self.cusum_state == "CHANGED"
                    if self.robust_enabled and self.cusum_enabled:
                        event_state = (
                            "STRONG_STRUCTURAL_EVENT"
                            if point_event and cusum_event
                            else "POINT_SHOCK"
                            if point_event
                            else "PERSISTENT_SHIFT"
                            if cusum_event
                            else "NORMAL"
                        )
                    elif self.robust_enabled:
                        event_state = "POINT_SHOCK" if point_event else "NORMAL"
                    else:
                        event_state = "PERSISTENT_SHIFT" if cusum_event else "NORMAL"
                    if self.robust_enabled:
                        desired_type = None
                        if point_event:
                            desired_type = "POINT_SHOCK"
                        if desired_type and trigger_direction:
                            if (
                                self.point_episode is not None
                                and (
                                    self.point_episode.event_type != desired_type
                                    or self.point_episode.direction != trigger_direction
                                )
                            ):
                                self._close_point(grid_time, "direction_or_type_change")
                            strength = _strength(
                                z, self.event_threshold, self.strong_threshold
                            )
                            if self.point_episode is None:
                                self._open_point(
                                    event_type=desired_type,
                                    direction=trigger_direction,
                                    at=grid_time,
                                    available=(
                                        None if current_unknown else grid_time
                                    ),
                                    detected=(
                                        None
                                        if current_unknown
                                        else max(grid_time, input_available_time or grid_time)
                                    ),
                                    z=z,
                                    raw_strength=abs(z),
                                    strength=strength,
                                    input_row_ref=row_ref,
                                    flags=self._base_flags(reason_flags),
                                )
                            else:
                                self._record_trigger(
                                    episode=self.point_episode,
                                    event_type=desired_type,
                                    at=grid_time,
                                    z=z,
                                    raw_strength=abs(z),
                                    strength=strength,
                                    available=None if current_unknown else grid_time,
                                    detected=(
                                        None
                                        if current_unknown
                                        else max(grid_time, input_available_time or grid_time)
                                    ),
                                    input_row_ref=row_ref,
                                    flags=self._base_flags(reason_flags),
                                )
                                self._update_peak(
                                    self.point_episode, grid_time, z, None
                                )
                        elif self.point_episode is not None:
                            self._close_point(grid_time, "non_trigger")
                    if self.cusum_enabled and self.cusum_episode is not None:
                        self._update_peak(
                            self.cusum_episode,
                            grid_time,
                            z,
                            max(self.cusum_positive, -self.cusum_negative),
                        )
                    row_available = (
                        None if current_unknown or audit_feed.known is False else grid_time
                    )
                    row_detected = row_available
                    self.last_valid_time = grid_time

            elif status_is_valid and not warmup:
                status = "INVALID_INPUT"
                reason_flags.add("INVALID_INPUT")

            valid_terminal = status in {
                "NORMAL",
                "POINT_SHOCK",
                "PERSISTENT_SHIFT",
                "STRONG_STRUCTURAL_EVENT",
                "DISCRETE_CHANGE",
            }
            if status not in {"NORMAL", "WARMUP", "DISCRETE_CHANGE"}:
                self._censor_open(grid_time, status)
                self._reset()
            elif status == "WARMUP":
                self.warmup_count += 1
            if status == "NORMAL" and self.cusum_enabled:
                row_available = (
                    None
                    if current_unknown or not audit_known
                    else max(grid_time, input_available_time or grid_time)
                )
                row_detected = row_available

            if warmup or status in {"NORMAL", "DISCRETE_CHANGE"} and value is not None:
                self.baseline.append(float(value))
                self.baseline_unknown += int(current_unknown)
            # The baseline is exactly the prior sampling slots in [t-W, t).
            max_slots = max(self.min_obs, int(self.window // self.interval))
            while len(self.baseline) > max_slots:
                self.baseline.popleft()

            if valid_terminal:
                self.valid_count += 1
            if event_state is not None:
                self.detectable_count += 1
            if status.startswith("INVALID") or status in {"NO_INPUT", "KNOWN_SOURCE_GAP"}:
                self.invalid_counts[status] += 1
            self.state_counts[status] += 1
            flags = self._base_flags(reason_flags)
            if warmup:
                flags.append("WARMUP")
            flags = sorted(set(flags))
            score = {
                "instrument_id": self.context.instrument_id,
                "trade_date": self.context.trade_date,
                "session_id": self.context.session_id,
                "item_id": self.selection.item_id,
                "output_name": self.selection.output_name,
                "feature_ref": self.selection.feature_ref,
                "event_time": grid_time,
                "available_time": row_available if not current_unknown else None,
                "detected_time": row_detected if not current_unknown else None,
                "value": value,
                "baseline_median": baseline_median,
                "baseline_mad": baseline_mad,
                "robust_z": z,
                "cusum_positive": self.cusum_positive if self.cusum_enabled else None,
                "cusum_negative": self.cusum_negative if self.cusum_enabled else None,
                "point_flag": point_flag,
                "strong_event_flag": strong_flag,
                "discrete_change_flag": discrete_flag,
                "discrete_diagnostic": discrete_diagnostic,
                "trigger_direction": trigger_direction,
                "event_state": event_state,
                "status": status,
                "baseline_count": decision_baseline_count,
                "input_event_time": input_event_time,
                "input_available_time": input_available_time,
                "input_age_ms": input_age_ms,
                "input_result_id": self.selection.result["result_id"],
                "input_artifact_hash": self.selection.value_hash,
                "input_row_ref": row_ref,
                "quality_flags": flags,
            }
            self.score_count += 1
            if self.first_time is None:
                self.first_time = grid_time
            self.last_time = grid_time
            self.last_grid_time = grid_time
            self.last_matched_time = matched_time
            if report_start <= grid_time < report_end:
                yield score
            grid_time += self.interval

    def snapshot_state(self) -> dict[str, Any]:
        """Serialize all causal state needed to continue at last_grid_time + interval."""
        return {
            "schema_version": "event_series_state_v1",
            "last_grid_time": self.last_grid_time,
            "last_matched_time": self.last_matched_time,
            "baseline": list(self.baseline),
            "baseline_unknown": self.baseline_unknown,
            "cusum_positive": self.cusum_positive,
            "cusum_negative": self.cusum_negative,
            "cusum_state": self.cusum_state,
            "recovery_start": self.recovery_start,
            "point_episode": self._episode_state(self.point_episode),
            "cusum_episode": self._episode_state(self.cusum_episode),
            "closed_episodes": [
                {
                    "episode": self._episode_state(item.episode),
                    "end": item.end,
                    "censor": item.censor,
                    "last_valid": item.last_valid,
                    "end_reason": item.end_reason,
                    "left_truncated": item.left_truncated,
                    "right_censored": item.right_censored,
                }
                for item in self.closed_episodes
            ],
            "triggers": list(self.triggers),
            "score_count": self.score_count,
            "valid_count": self.valid_count,
            "detectable_count": self.detectable_count,
            "warmup_count": self.warmup_count,
            "invalid_counts": dict(self.invalid_counts),
            "state_counts": dict(self.state_counts),
            "trigger_count": self.trigger_count,
            "episode_count": self.episode_count,
            "left_truncated_count": self.left_truncated_count,
            "new_start_count": self.new_start_count,
            "right_censored_count": self.right_censored_count,
            "first_time": self.first_time,
            "last_time": self.last_time,
            "last_valid_time": self.last_valid_time,
        }

    @staticmethod
    def _episode_state(episode: OpenEpisode | None) -> dict[str, Any] | None:
        if episode is None:
            return None
        return {
            "episode_id": episode.episode_id,
            "detector_id": episode.detector_id,
            "event_type": episode.event_type,
            "direction": episode.direction,
            "start": episode.start,
            "trigger_time": episode.trigger_time,
            "available_time": episode.available_time,
            "detected_time": episode.detected_time,
            "strength": episode.strength,
            "trigger_ids": list(episode.trigger_ids),
            "peak_time": episode.peak_time,
            "robust_z_peak": episode.robust_z_peak,
            "cusum_peak": episode.cusum_peak,
            "quality_flags": sorted(episode.quality_flags),
            "boundary_evidence": episode.boundary_evidence,
        }

    @staticmethod
    def _restore_episode(value: Mapping[str, Any] | None) -> OpenEpisode | None:
        if value is None:
            return None
        return OpenEpisode(
            episode_id=value["episode_id"],
            detector_id=value["detector_id"],
            event_type=value["event_type"],
            direction=value["direction"],
            start=iso_time(value["start"], "state.episode.start"),
            trigger_time=iso_time(value["trigger_time"], "state.episode.trigger_time"),
            available_time=(
                iso_time(value["available_time"], "state.episode.available_time")
                if value.get("available_time") is not None
                else None
            ),
            detected_time=(
                iso_time(value["detected_time"], "state.episode.detected_time")
                if value.get("detected_time") is not None
                else None
            ),
            strength=value["strength"],
            trigger_ids=list(value["trigger_ids"]),
            peak_time=(
                iso_time(value["peak_time"], "state.episode.peak_time")
                if value.get("peak_time") is not None
                else None
            ),
            robust_z_peak=value.get("robust_z_peak"),
            cusum_peak=value.get("cusum_peak"),
            quality_flags=set(value.get("quality_flags", [])),
            boundary_evidence=value.get("boundary_evidence"),
        )

    def restore_state(self, state: Mapping[str, Any]) -> None:
        """Restore one identity-matched state snapshot; no prefix is recomputed here."""
        if state.get("schema_version") != "event_series_state_v1":
            raise DetectorConfigError("checkpoint event series schema is unsupported")
        self.last_grid_time = (
            iso_time(state["last_grid_time"], "state.last_grid_time")
            if state.get("last_grid_time") is not None
            else None
        )
        self.last_matched_time = (
            iso_time(state["last_matched_time"], "state.last_matched_time")
            if state.get("last_matched_time") is not None
            else None
        )
        self.baseline = deque(float(value) for value in state.get("baseline", []))
        self.baseline_unknown = int(state.get("baseline_unknown", 0))
        self.cusum_positive = float(state.get("cusum_positive", 0.0))
        self.cusum_negative = float(state.get("cusum_negative", 0.0))
        self.cusum_state = str(state.get("cusum_state", "NORMAL"))
        self.recovery_start = (
            iso_time(state["recovery_start"], "state.recovery_start")
            if state.get("recovery_start") is not None
            else None
        )
        self.point_episode = self._restore_episode(state.get("point_episode"))
        self.cusum_episode = self._restore_episode(state.get("cusum_episode"))
        self.closed_episodes = []
        for item in state.get("closed_episodes", []):
            episode = self._restore_episode(item["episode"])
            if episode is None:
                raise DetectorConfigError("checkpoint closed episode is incomplete")
            self.closed_episodes.append(
                ClosedEpisode(
                    episode=episode,
                    end=(
                        iso_time(item["end"], "state.closed.end")
                        if item.get("end") is not None
                        else None
                    ),
                    censor=(
                        iso_time(item["censor"], "state.closed.censor")
                        if item.get("censor") is not None
                        else None
                    ),
                    last_valid=(
                        iso_time(item["last_valid"], "state.closed.last_valid")
                        if item.get("last_valid") is not None
                        else None
                    ),
                    end_reason=item["end_reason"],
                    left_truncated=bool(item["left_truncated"]),
                    right_censored=bool(item["right_censored"]),
                )
            )
        self.triggers = [
            {
                **trigger,
                **{
                    name: iso_time(trigger[name], f"state.trigger.{name}")
                    for name in ("trigger_time", "available_time", "detected_time")
                    if trigger.get(name) is not None
                },
            }
            for trigger in state.get("triggers", [])
        ]
        self.score_count = int(state.get("score_count", 0))
        self.valid_count = int(state.get("valid_count", 0))
        self.detectable_count = int(state.get("detectable_count", 0))
        self.warmup_count = int(state.get("warmup_count", 0))
        self.invalid_counts = Counter(state.get("invalid_counts", {}))
        self.state_counts = Counter(state.get("state_counts", {}))
        self.trigger_count = int(state.get("trigger_count", 0))
        self.episode_count = int(state.get("episode_count", 0))
        self.left_truncated_count = int(state.get("left_truncated_count", 0))
        self.new_start_count = int(state.get("new_start_count", 0))
        self.right_censored_count = int(state.get("right_censored_count", 0))
        self.first_time = (
            iso_time(state["first_time"], "state.first_time")
            if state.get("first_time") is not None
            else None
        )
        self.last_time = (
            iso_time(state["last_time"], "state.last_time")
            if state.get("last_time") is not None
            else None
        )
        self.last_valid_time = (
            iso_time(state["last_valid_time"], "state.last_valid_time")
            if state.get("last_valid_time") is not None
            else None
        )

    def finalize(self) -> tuple[list[dict[str, Any]], list[dict[str, Any]]]:
        """Close only the output view; this does not clear reusable internal state."""
        for open_episode in (self.point_episode, self.cusum_episode):
            if open_episode is None:
                continue
            if open_episode.start < self.context.scope_end:
                self.closed_episodes.append(
                    ClosedEpisode(
                        episode=open_episode,
                        end=None,
                        censor=self.context.scope_end,
                        last_valid=self.last_valid_time,
                        end_reason="scope_end",
                        left_truncated=open_episode.start < self.context.scope_start,
                        right_censored=True,
                    )
                )
        episodes = [self._episode_row(item) for item in self.closed_episodes]
        self.episode_count = len(episodes)
        self.left_truncated_count = sum(row["left_truncated"] for row in episodes)
        self.new_start_count = sum(row["new_start_in_scope"] for row in episodes)
        self.right_censored_count = sum(row["right_censored"] for row in episodes)
        return self.triggers, episodes

    def _episode_row(self, closed: ClosedEpisode) -> dict[str, Any]:
        episode = closed.episode
        observed_end = closed.end or closed.censor or closed.last_valid
        observed_duration = (
            int((observed_end - episode.start).total_seconds() * 1000)
            if observed_end is not None
            else None
        )
        duration = (
            int((closed.end - episode.start).total_seconds() * 1000)
            if closed.end is not None
            else None
        )
        boundary = episode.boundary_evidence
        if boundary is None and episode.start < self.context.scope_start:
            boundary = {
                "original_start_time": time_text(episode.start),
                "original_trigger_time": time_text(episode.trigger_time),
                "event_type": episode.event_type,
                "direction": episode.direction,
                "state": "CHANGED" if episode.event_type != "POINT_SHOCK" else episode.event_type,
                "input_result_id": self.selection.result["result_id"],
                "input_artifact_hash": self.selection.value_hash,
            }
        return {
            "episode_id": episode.episode_id,
            "detector_id": episode.detector_id,
            "event_type": episode.event_type,
            "instrument_id": self.context.instrument_id,
            "trade_date": self.context.trade_date,
            "session_id": self.context.session_id,
            "item_id": self.selection.item_id,
            "output_name": self.selection.output_name,
            "feature_ref": self.selection.feature_ref,
            "direction": episode.direction,
            "start_time": episode.start,
            "trigger_time": episode.trigger_time,
            "detected_time": episode.detected_time,
            "end_time": closed.end,
            "censor_time": closed.censor,
            "last_valid_time": closed.last_valid,
            "observed_duration_ms": observed_duration,
            "duration_ms": duration,
            "peak_time": episode.peak_time,
            "robust_z_peak": episode.robust_z_peak,
            "cusum_peak": episode.cusum_peak,
            "strength": episode.strength,
            "confidence": None,
            "end_reason": closed.end_reason,
            "left_truncated": closed.left_truncated,
            "right_censored": closed.right_censored,
            "new_start_in_scope": self.context.scope_start <= episode.start < self.context.scope_end,
            "member_trigger_ids": [
                trigger_id
                for trigger_id in episode.trigger_ids
                if any(
                    trigger["trigger_id"] == trigger_id
                    for trigger in self.triggers
                )
            ],
            "boundary_evidence_json": (
                None
                if boundary is None
                else json.dumps(boundary, sort_keys=True, separators=(",", ":"))
            ),
            "sampling_interval": self.config["sampling"]["interval"],
            "config_hash": self.config_hash,
            "input_result_ids": [self.selection.result["result_id"]],
            "quality_flags": sorted(episode.quality_flags),
        }


def event_quality_report(
    processors: Sequence[EventSeriesProcessor],
    *,
    scope: Mapping[str, Any],
) -> dict[str, Any]:
    by_item: dict[str, dict[str, Any]] = {}
    for processor in processors:
        key = processor.selection.item_id
        item = by_item.setdefault(
            key,
            {
                "item_id": key,
                "feature_ref": processor.selection.feature_ref,
                "score_rows": 0,
                "valid_rows": 0,
                "detectable_rows": 0,
                "warmup_rows": 0,
                "invalid_rows": 0,
                "invalid_reason_counts": Counter(),
                "trigger_count": 0,
                "episode_count": 0,
                "new_episode_count": 0,
                "left_truncated_count": 0,
                "right_censored_count": 0,
                "completed_durations_ms": [],
                "sessions": set(),
            },
        )
        item["score_rows"] += processor.score_count
        item["valid_rows"] += processor.valid_count
        item["detectable_rows"] += processor.detectable_count
        item["warmup_rows"] += processor.warmup_count
        item["invalid_rows"] += sum(processor.invalid_counts.values()) + processor.warmup_count
        item["invalid_reason_counts"].update(processor.invalid_counts)
        item["trigger_count"] += processor.trigger_count
        item["episode_count"] += processor.episode_count
        item["new_episode_count"] += processor.new_start_count
        item["left_truncated_count"] += processor.left_truncated_count
        item["right_censored_count"] += processor.right_censored_count
        item["sessions"].add(processor.context.session_id)
        item["completed_durations_ms"].extend(
            closed.end is not None
            and int((closed.end - closed.episode.start).total_seconds() * 1000)
            or 0
            for closed in processor.closed_episodes
            if closed.end is not None and not closed.left_truncated
        )
    start = iso_time(scope["start"], "scope.start")
    end = iso_time(scope["end"], "scope.end")
    scope_hours = max(0.0, (end - start).total_seconds() / 3600)
    output = []
    for item in by_item.values():
        durations = sorted(item.pop("completed_durations_ms"))
        sessions = item.pop("sessions")
        item["invalid_reason_counts"] = dict(sorted(item["invalid_reason_counts"].items()))
        item["valid_coverage_seconds"] = round(
            item["detectable_rows"] * float(
                normalize_duration(
                    processors[0].config["sampling"]["interval"], "interval"
                ).total_seconds()
            ),
            6,
        ) if processors else 0.0
        item["sessions"] = sorted(sessions)
        item["events_per_hour"] = (
            item["new_episode_count"] / scope_hours if scope_hours else None
        )
        item["events_per_session"] = (
            item["new_episode_count"] / len(sessions) if sessions else None
        )
        item["completed_duration_ms"] = {
            "n": len(durations),
            "median": median(durations) if durations else None,
            "p90": (
                durations[min(len(durations) - 1, int(0.9 * (len(durations) - 1)))]
                if durations
                else None
            ),
        }
        item["false_alarm_rate"] = {
            "available": False,
            "reason": "NO_CONFIRMED_NORMAL_PERIOD_LABELS",
        }
        item["detection_delay"] = {
            "available": False,
            "reason": "NO_CONFIRMED_CHANGE_LABELS",
        }
        output.append(item)
    return {
        "schema_version": EVENT_QUALITY_SCHEMA_VERSION,
        "scope": dict(scope),
        "scope_hours": scope_hours,
        "items": output,
        "definitions": {
            "valid_rows": "finite input that could be scored after warm-up",
            "detectable_rows": "rows with a non-null joint detector decision",
            "invalid_rows": "warm-up, invalid, stale, no-input and known-gap exclusions",
            "event_rate_denominator": "scope wall-clock hours in the frozen scope",
            "episode_count": "new episodes started inside scope; left-truncated carried episodes excluded",
            "duration_denominator": "naturally completed, non-left-truncated episodes",
        },
    }
