"""Causal Gaussian-HMM regime detector for Step 07."""

from __future__ import annotations

import copy
import math
from collections import Counter, deque
from collections.abc import Iterable, Iterator, Mapping, Sequence
from dataclasses import dataclass, field
from datetime import UTC, datetime, timedelta
from itertools import permutations
from statistics import median
from typing import Any

import numpy as np
import pyarrow as pa

from .common import (
    DetectorConfigError,
    DetectorInput,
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
from .events import _AuditFeed, _ValueFeed

SCHEMA_VERSION = "regime_engine_v1"
REGIME_STATE_SCHEMA_VERSION = "regime_state_table_v1"
REGIME_TRANSITION_SCHEMA_VERSION = "regime_transition_table_v1"
REGIME_EPISODE_SCHEMA_VERSION = "regime_episode_table_v1"
REGIME_QUALITY_SCHEMA_VERSION = "regime_quality_report_v1"
REGIME_MANIFEST_SCHEMA_VERSION = "regime_manifest_v1"
REGIME_CHECKPOINT_SCHEMA_VERSION = "regime_checkpoint_v1"
HMM_BACKEND_VERSION = "numpy_gaussian_hmm_v1"
PCA_BACKEND_VERSION = "numpy_svd_pca_v1"


REGIME_STATE_SCHEMA = pa.schema([
    pa.field("instrument_id", pa.string(), nullable=False),
    pa.field("trade_date", pa.string(), nullable=False),
    pa.field("session_id", pa.string(), nullable=False),
    pa.field("event_time", pa.timestamp("us", tz="UTC"), nullable=False),
    pa.field("available_time", pa.timestamp("us", tz="UTC")),
    pa.field("detected_time", pa.timestamp("us", tz="UTC")),
    pa.field("model_ref", pa.string()),
    pa.field("model_selection", pa.string()),
    pa.field("model_scheduled_start", pa.string()),
    pa.field("model_age_trading_days", pa.int32()),
    pa.field("model_overdue_trading_days", pa.int32()),
    pa.field("degraded", pa.bool_(), nullable=False),
    pa.field("raw_state", pa.string()),
    pa.field("confirmed_state", pa.string()),
    pa.field("filtered_probabilities", pa.list_(pa.float64()), nullable=False),
    pa.field("max_probability", pa.float64()),
    pa.field("second_best_probability", pa.float64()),
    pa.field("probability_margin", pa.float64()),
    pa.field("confidence_band", pa.string()),
    pa.field("episode_id", pa.string()),
    pa.field("regime_start_time", pa.timestamp("us", tz="UTC")),
    pa.field("observed_duration_seconds", pa.float64()),
    pa.field("status", pa.string(), nullable=False),
    pa.field("quality_flags", pa.list_(pa.string()), nullable=False),
    pa.field("input_result_ids", pa.list_(pa.string()), nullable=False),
])


REGIME_TRANSITION_SCHEMA = pa.schema([
    pa.field("transition_id", pa.string(), nullable=False),
    pa.field("episode_id", pa.string(), nullable=False),
    pa.field("instrument_id", pa.string(), nullable=False),
    pa.field("trade_date", pa.string(), nullable=False),
    pa.field("session_id", pa.string(), nullable=False),
    pa.field("previous_state", pa.string(), nullable=False),
    pa.field("new_state", pa.string(), nullable=False),
    pa.field("candidate_start_time", pa.timestamp("us", tz="UTC"), nullable=False),
    pa.field("confirmed_time", pa.timestamp("us", tz="UTC"), nullable=False),
    pa.field("detected_time", pa.timestamp("us", tz="UTC")),
    pa.field("probability", pa.float64(), nullable=False),
    pa.field("previous_probability", pa.float64(), nullable=False),
    pa.field("model_ref", pa.string(), nullable=False),
    pa.field("model_selection", pa.string(), nullable=False),
    pa.field("degraded", pa.bool_(), nullable=False),
    pa.field("quality_flags", pa.list_(pa.string()), nullable=False),
])


REGIME_EPISODE_SCHEMA = pa.schema([
    pa.field("episode_id", pa.string(), nullable=False),
    pa.field("instrument_id", pa.string(), nullable=False),
    pa.field("trade_date", pa.string(), nullable=False),
    pa.field("session_id", pa.string(), nullable=False),
    pa.field("regime_id", pa.string(), nullable=False),
    pa.field("start_time", pa.timestamp("us", tz="UTC"), nullable=False),
    pa.field("confirmed_time", pa.timestamp("us", tz="UTC"), nullable=False),
    pa.field("end_time", pa.timestamp("us", tz="UTC")),
    pa.field("censor_time", pa.timestamp("us", tz="UTC")),
    pa.field("last_valid_time", pa.timestamp("us", tz="UTC")),
    pa.field("observed_duration_seconds", pa.float64()),
    pa.field("duration_seconds", pa.float64()),
    pa.field("left_truncated", pa.bool_(), nullable=False),
    pa.field("right_censored", pa.bool_(), nullable=False),
    pa.field("new_start_in_scope", pa.bool_(), nullable=False),
    pa.field("model_ref", pa.string(), nullable=False),
    pa.field("label_lineage_id", pa.string(), nullable=False),
    pa.field("member_transition_ids", pa.list_(pa.string()), nullable=False),
    pa.field("quality_flags", pa.list_(pa.string()), nullable=False),
])


def resolve_regime_config(raw: Mapping[str, Any]) -> dict[str, Any]:
    root = dict(raw)
    if "regime_engine" in root:
        if set(root) != {"regime_engine"}:
            raise DetectorConfigError("regime_engine must be the only root configuration field")
        root = root["regime_engine"]
        if not isinstance(root, Mapping):
            raise DetectorConfigError("regime_engine must be an object")
        root = dict(root)
    config = require_object(
        root,
        required={
            "schema_version",
            "algorithm",
            "feature_set_ref",
            "step05_run_refs",
            "split_ref",
            "scope",
            "features",
        },
        optional={
            "enabled",
            "missing_dependencies",
            "availability_mode",
            "unknown_availability_policy",
            "sampling",
            "normalization",
            "pca",
            "hmm",
            "transition_initialization",
            "transition_confirmation",
            "regime_confidence",
            "minimum_regime_duration",
            "training",
            "on_model_unavailable",
            "quality",
        },
        path="regime_engine",
    )
    if config["schema_version"] != SCHEMA_VERSION:
        raise DetectorConfigError(f"regime_engine.schema_version must be {SCHEMA_VERSION}")
    if config["algorithm"] != "gaussian_hmm":
        raise DetectorConfigError("regime_engine.algorithm must be gaussian_hmm")
    if not strict_bool(config.get("enabled", True), "regime_engine.enabled"):
        raise DetectorConfigError("regime_engine.enabled must be true for execution")
    if config.get("missing_dependencies", "error") != "error":
        raise DetectorConfigError("regime_engine.missing_dependencies must be error")
    if config.get("availability_mode", "research_only") != "research_only":
        raise DetectorConfigError("regime_engine.availability_mode must be research_only")
    if config.get("unknown_availability_policy", "event_time_replay") != "event_time_replay":
        raise DetectorConfigError(
            "regime_engine.unknown_availability_policy must be event_time_replay"
        )
    feature_set_ref = required_text(config["feature_set_ref"], "feature_set_ref")
    run_refs = config["step05_run_refs"]
    if not isinstance(run_refs, list) or not run_refs:
        raise DetectorConfigError("step05_run_refs must be a non-empty array")
    run_refs = [required_text(item, "step05_run_refs[]") for item in run_refs]
    if len(set(run_refs)) != len(run_refs):
        raise DetectorConfigError("step05_run_refs must be unique")
    split_ref = require_object(
        config["split_ref"],
        required={"uri", "content_hash", "split_id"},
        path="split_ref",
    )
    scope = normalize_scope(config["scope"], path="scope")

    sampling = require_object(
        {
            "interval": "3s",
            "grid_origin": "session_start",
            "alignment": "backward_asof",
            "max_feature_age": "5s",
            "on_gap": "reset",
            "on_session_boundary": "reset",
            **dict(config.get("sampling", {})),
        },
        required={
            "interval", "grid_origin", "alignment", "max_feature_age",
            "on_gap", "on_session_boundary",
        },
        path="sampling",
    )
    interval = normalize_duration(sampling["interval"], "sampling.interval")
    max_age = normalize_duration(sampling["max_feature_age"], "sampling.max_feature_age")
    if sampling["grid_origin"] != "session_start":
        raise DetectorConfigError("sampling.grid_origin must be session_start")
    if sampling["alignment"] != "backward_asof":
        raise DetectorConfigError("sampling.alignment must be backward_asof")
    if sampling["on_gap"] != "reset":
        raise DetectorConfigError("sampling.on_gap must be reset")
    if sampling["on_session_boundary"] != "reset":
        raise DetectorConfigError("sampling.on_session_boundary must be reset")

    normalization = require_object(
        {
            "method": "robust_z",
            "baseline_window": "30m",
            "min_obs": 300,
            "scale_multiplier": 1.4826,
            "mad_zero_policy": "invalidate_changed_dimension",
            "clip": {"lower": -6, "upper": 6},
            **dict(config.get("normalization", {})),
        },
        required={
            "method", "baseline_window", "min_obs", "scale_multiplier",
            "mad_zero_policy", "clip",
        },
        path="normalization",
    )
    if normalization["method"] != "robust_z":
        raise DetectorConfigError("normalization.method must be robust_z")
    window = normalize_duration(normalization["baseline_window"], "normalization.baseline_window")
    min_obs = strict_int(normalization["min_obs"], "normalization.min_obs", minimum=1)
    if min_obs > int(window // interval):
        raise DetectorConfigError("normalization.min_obs exceeds baseline window slots")
    scale_multiplier = strict_number(
        normalization["scale_multiplier"], "normalization.scale_multiplier",
        minimum=0, exclusive_minimum=True,
    )
    if normalization["mad_zero_policy"] != "invalidate_changed_dimension":
        raise DetectorConfigError(
            "normalization.mad_zero_policy must be invalidate_changed_dimension"
        )
    clip = require_object(
        normalization["clip"], required={"lower", "upper"}, path="normalization.clip"
    )
    clip_lower = strict_number(clip["lower"], "normalization.clip.lower")
    clip_upper = strict_number(clip["upper"], "normalization.clip.upper")
    if clip_lower >= clip_upper:
        raise DetectorConfigError("normalization.clip.lower must be below upper")

    pca = require_object(
        {
            "enabled_if_features_gt": 12,
            "explained_variance_target": 0.85,
            "max_components": 6,
            **dict(config.get("pca", {})),
        },
        required={"enabled_if_features_gt", "explained_variance_target", "max_components"},
        path="pca",
    )
    pca_threshold = strict_int(
        pca["enabled_if_features_gt"], "pca.enabled_if_features_gt", minimum=1
    )
    variance_target = strict_number(
        pca["explained_variance_target"], "pca.explained_variance_target",
        minimum=0, exclusive_minimum=True, maximum=1,
    )
    max_components = strict_int(pca["max_components"], "pca.max_components", minimum=1)

    hmm = require_object(
        {
            "n_states": 3,
            "covariance_type": "diag",
            "n_init": 10,
            "max_iter": 200,
            "tol": 0.0001,
            "random_seed": 42,
            "min_covar": 0.001,
            **dict(config.get("hmm", {})),
        },
        required={
            "n_states", "covariance_type", "n_init", "max_iter", "tol",
            "random_seed", "min_covar",
        },
        path="hmm",
    )
    n_states = strict_int(hmm["n_states"], "hmm.n_states", minimum=2)
    if hmm["covariance_type"] != "diag":
        raise DetectorConfigError("hmm.covariance_type must be diag")
    n_init = strict_int(hmm["n_init"], "hmm.n_init", minimum=1)
    max_iter = strict_int(hmm["max_iter"], "hmm.max_iter", minimum=1)
    tolerance = strict_number(
        hmm["tol"], "hmm.tol", minimum=0, exclusive_minimum=True
    )
    random_seed = strict_int(hmm["random_seed"], "hmm.random_seed", minimum=0)
    min_covar = strict_number(
        hmm["min_covar"], "hmm.min_covar", minimum=0, exclusive_minimum=True
    )

    transition_init = require_object(
        {
            "self_transition": 0.95,
            "start_probability": "uniform",
            **dict(config.get("transition_initialization", {})),
        },
        required={"self_transition", "start_probability"},
        path="transition_initialization",
    )
    self_transition = strict_number(
        transition_init["self_transition"], "transition_initialization.self_transition",
        minimum=0, exclusive_minimum=True, maximum=1,
    )
    if transition_init["start_probability"] != "uniform":
        raise DetectorConfigError(
            "transition_initialization.start_probability must be uniform"
        )
    confirmation = require_object(
        {
            "probability_threshold": 0.70,
            "consecutive_points": 2,
            **dict(config.get("transition_confirmation", {})),
        },
        required={"probability_threshold", "consecutive_points"},
        path="transition_confirmation",
    )
    confirmation_threshold = strict_number(
        confirmation["probability_threshold"],
        "transition_confirmation.probability_threshold",
        minimum=0, exclusive_minimum=True, maximum=1,
    )
    consecutive_points = strict_int(
        confirmation["consecutive_points"],
        "transition_confirmation.consecutive_points", minimum=1,
    )
    confidence = require_object(
        {
            "uncertain_below": 0.60,
            "confident_above": 0.75,
            "strong_above": 0.90,
            **dict(config.get("regime_confidence", {})),
        },
        required={"uncertain_below", "confident_above", "strong_above"},
        path="regime_confidence",
    )
    uncertain_below = strict_number(
        confidence["uncertain_below"], "regime_confidence.uncertain_below",
        minimum=0, maximum=1,
    )
    confident_above = strict_number(
        confidence["confident_above"], "regime_confidence.confident_above",
        minimum=0, maximum=1,
    )
    strong_above = strict_number(
        confidence["strong_above"], "regime_confidence.strong_above",
        minimum=0, maximum=1,
    )
    if not uncertain_below <= confident_above <= strong_above:
        raise DetectorConfigError("regime confidence thresholds must be ordered")
    minimum_duration = normalize_duration(
        config.get("minimum_regime_duration", "9s"), "minimum_regime_duration"
    )

    training = require_object(
        {
            "minimum_history_trading_days": 20,
            "preferred_history_trading_days": 40,
            "refit_every_trading_days": 1,
            "inference_trading_days": 1,
            "walk_forward": True,
            "model_scope": "instrument",
            **dict(config.get("training", {})),
        },
        required={
            "minimum_history_trading_days",
            "preferred_history_trading_days",
            "refit_every_trading_days",
            "inference_trading_days",
            "walk_forward",
            "model_scope",
        },
        path="training",
    )
    minimum_history = strict_int(
        training["minimum_history_trading_days"],
        "training.minimum_history_trading_days", minimum=1,
    )
    preferred_history = strict_int(
        training["preferred_history_trading_days"],
        "training.preferred_history_trading_days", minimum=1,
    )
    if minimum_history > preferred_history:
        raise DetectorConfigError(
            "training.minimum_history_trading_days must be <= preferred_history_trading_days"
        )
    refit_every = strict_int(
        training["refit_every_trading_days"],
        "training.refit_every_trading_days", minimum=1,
    )
    inference_days = strict_int(
        training["inference_trading_days"],
        "training.inference_trading_days", minimum=1,
    )
    if not strict_bool(training["walk_forward"], "training.walk_forward"):
        raise DetectorConfigError("training.walk_forward must be true")
    if training["model_scope"] != "instrument":
        raise DetectorConfigError("training.model_scope must be instrument")
    unavailable = config.get("on_model_unavailable", "skip_day")
    if unavailable not in {"skip_day", "use_previous"}:
        raise DetectorConfigError(
            "on_model_unavailable must be skip_day or use_previous"
        )

    quality = require_object(
        {
            "minimum_occupancy": 0.05,
            "median_duration_target": "15s",
            **dict(config.get("quality", {})),
        },
        required={"minimum_occupancy", "median_duration_target"},
        path="quality",
    )
    minimum_occupancy = strict_number(
        quality["minimum_occupancy"], "quality.minimum_occupancy",
        minimum=0, maximum=1,
    )
    duration_target = normalize_duration(
        quality["median_duration_target"], "quality.median_duration_target"
    )

    features = config["features"]
    if not isinstance(features, list) or not features:
        raise DetectorConfigError("features must be a non-empty array")
    normalized_features = []
    item_ids = set()
    for index, raw_feature in enumerate(features):
        feature = require_object(
            raw_feature,
            required={"item_id"},
            optional={"normalization", "output_name"},
            path=f"features[{index}]",
        )
        item_id = required_text(feature["item_id"], f"features[{index}].item_id")
        if item_id in item_ids:
            raise DetectorConfigError("features item_id values must be unique")
        item_ids.add(item_id)
        item = {"item_id": item_id}
        if "normalization" in feature:
            if feature["normalization"] != "identity":
                raise DetectorConfigError(f"features[{index}].normalization must be identity")
            item["normalization"] = "identity"
        if "output_name" in feature:
            item["output_name"] = required_text(
                feature["output_name"], f"features[{index}].output_name"
            )
        normalized_features.append(item)
    return {
        "schema_version": SCHEMA_VERSION,
        "enabled": True,
        "algorithm": "gaussian_hmm",
        "feature_set_ref": feature_set_ref,
        "step05_run_refs": run_refs,
        "split_ref": split_ref,
        "scope": scope,
        "missing_dependencies": "error",
        "availability_mode": "research_only",
        "unknown_availability_policy": "event_time_replay",
        "features": normalized_features,
        "sampling": {
            "interval": duration_ns(interval),
            "grid_origin": "session_start",
            "alignment": "backward_asof",
            "max_feature_age": duration_ns(max_age),
            "on_gap": "reset",
            "on_session_boundary": "reset",
        },
        "normalization": {
            "method": "robust_z",
            "baseline_window": duration_ns(window),
            "min_obs": min_obs,
            "scale_multiplier": scale_multiplier,
            "mad_zero_policy": "invalidate_changed_dimension",
            "clip": {"lower": clip_lower, "upper": clip_upper},
        },
        "pca": {
            "enabled_if_features_gt": pca_threshold,
            "explained_variance_target": variance_target,
            "max_components": max_components,
        },
        "hmm": {
            "n_states": n_states,
            "covariance_type": "diag",
            "n_init": n_init,
            "max_iter": max_iter,
            "tol": tolerance,
            "random_seed": random_seed,
            "min_covar": min_covar,
        },
        "transition_initialization": {
            "self_transition": self_transition,
            "start_probability": "uniform",
        },
        "transition_confirmation": {
            "probability_threshold": confirmation_threshold,
            "consecutive_points": consecutive_points,
        },
        "regime_confidence": {
            "uncertain_below": uncertain_below,
            "confident_above": confident_above,
            "strong_above": strong_above,
        },
        "minimum_regime_duration": duration_ns(minimum_duration),
        "training": {
            "minimum_history_trading_days": minimum_history,
            "preferred_history_trading_days": preferred_history,
            "refit_every_trading_days": refit_every,
            "inference_trading_days": inference_days,
            "walk_forward": True,
            "model_scope": "instrument",
        },
        "on_model_unavailable": unavailable,
        "quality": {
            "minimum_occupancy": minimum_occupancy,
            "median_duration_target": duration_ns(duration_target),
        },
    }


def regime_semantic_config(config: Mapping[str, Any]) -> dict[str, Any]:
    semantic = {key: copy.deepcopy(value) for key, value in config.items() if key != "scope"}
    semantic["split_ref"] = {
        "content_hash": config["split_ref"]["content_hash"],
        "split_id": config["split_ref"]["split_id"],
    }
    return semantic


def regime_config_hash(config: Mapping[str, Any]) -> str:
    return canonical_hash(regime_semantic_config(config))


def regime_identity(config: Mapping[str, Any], inputs: DetectorInput) -> dict[str, Any]:
    return {
        "schema_version": "regime_identity_v1",
        "config": regime_semantic_config(config),
        "feature_set_ref": inputs.feature_set_ref,
        "feature_set_hash": inputs.feature_set_hash,
        "hmm_backend": HMM_BACKEND_VERSION,
        "pca_backend": PCA_BACKEND_VERSION,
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
            key=lambda item: (item["feature_ref"], item["result_id"]),
        ),
    }


@dataclass(frozen=True)
class HMMModel:
    start_probability: tuple[float, ...]
    transition_matrix: tuple[tuple[float, ...], ...]
    means: tuple[tuple[float, ...], ...]
    variances: tuple[tuple[float, ...], ...]
    log_likelihood: float
    iterations: int
    converged: bool
    init_index: int

    @property
    def n_states(self) -> int:
        return len(self.start_probability)

    @property
    def n_features(self) -> int:
        return len(self.means[0]) if self.means else 0

    def to_dict(self) -> dict[str, Any]:
        return {
            "start_probability": list(self.start_probability),
            "transition_matrix": [list(row) for row in self.transition_matrix],
            "means": [list(row) for row in self.means],
            "variances": [list(row) for row in self.variances],
            "log_likelihood": self.log_likelihood,
            "iterations": self.iterations,
            "converged": self.converged,
            "init_index": self.init_index,
        }

    @classmethod
    def from_dict(cls, document: Mapping[str, Any]) -> HMMModel:
        return cls(
            start_probability=tuple(float(value) for value in document["start_probability"]),
            transition_matrix=tuple(
                tuple(float(value) for value in row)
                for row in document["transition_matrix"]
            ),
            means=tuple(tuple(float(value) for value in row) for row in document["means"]),
            variances=tuple(
                tuple(float(value) for value in row) for row in document["variances"]
            ),
            log_likelihood=float(document["log_likelihood"]),
            iterations=int(document["iterations"]),
            converged=bool(document["converged"]),
            init_index=int(document["init_index"]),
        )


@dataclass(frozen=True)
class PCAModel:
    mean: tuple[float, ...] | None
    loadings: tuple[tuple[float, ...], ...] | None
    explained_variance_ratio: tuple[float, ...]
    explained_variance_total: float
    target_met: bool

    @property
    def enabled(self) -> bool:
        return self.loadings is not None

    def transform(self, vector: Sequence[float]) -> np.ndarray:
        values = np.asarray(vector, dtype=np.float64)
        if not self.enabled:
            return values
        assert self.mean is not None and self.loadings is not None
        centered = values - np.asarray(self.mean, dtype=np.float64)
        return centered @ np.asarray(self.loadings, dtype=np.float64).T

    def inverse_centroid(self, centroid: Sequence[float]) -> np.ndarray:
        values = np.asarray(centroid, dtype=np.float64)
        if not self.enabled:
            return values
        assert self.mean is not None and self.loadings is not None
        return np.asarray(self.mean) + values @ np.asarray(self.loadings)

    def to_dict(self) -> dict[str, Any]:
        return {
            "mean": None if self.mean is None else list(self.mean),
            "loadings": (
                None
                if self.loadings is None
                else [list(row) for row in self.loadings]
            ),
            "explained_variance_ratio": list(self.explained_variance_ratio),
            "explained_variance_total": self.explained_variance_total,
            "target_met": self.target_met,
        }

    @classmethod
    def from_dict(cls, document: Mapping[str, Any]) -> PCAModel:
        return cls(
            mean=(
                tuple(float(value) for value in document["mean"])
                if document.get("mean") is not None
                else None
            ),
            loadings=(
                tuple(tuple(float(value) for value in row) for row in document["loadings"])
                if document.get("loadings") is not None
                else None
            ),
            explained_variance_ratio=tuple(
                float(value) for value in document["explained_variance_ratio"]
            ),
            explained_variance_total=float(document["explained_variance_total"]),
            target_met=bool(document["target_met"]),
        )


def fit_pca(
    vectors: Sequence[Sequence[float]],
    *,
    feature_count: int,
    enabled_if_features_gt: int,
    variance_target: float,
    max_components: int,
) -> PCAModel:
    if feature_count <= enabled_if_features_gt:
        return PCAModel(
            mean=None,
            loadings=None,
            explained_variance_ratio=(),
            explained_variance_total=1.0,
            target_met=True,
        )
    matrix = np.asarray(vectors, dtype=np.float64)
    if matrix.ndim != 2 or matrix.shape[0] < 2 or matrix.shape[1] != feature_count:
        raise DetectorConfigError("PCA training requires at least two valid vectors")
    mean = matrix.mean(axis=0)
    centered = matrix - mean
    _, singular_values, vt = np.linalg.svd(centered, full_matrices=False)
    variances = singular_values ** 2 / max(1, matrix.shape[0] - 1)
    total = float(variances.sum())
    if not math.isfinite(total) or total <= 0:
        raise DetectorConfigError("PCA cannot be fit on constant training vectors")
    ratios = variances / total
    cumulative = np.cumsum(ratios)
    selected = int(np.searchsorted(cumulative, variance_target - 1e-15) + 1)
    selected = max(1, min(selected, max_components, feature_count))
    cumulative_total = float(cumulative[selected - 1])
    return PCAModel(
        mean=tuple(float(value) for value in mean),
        loadings=tuple(
            tuple(float(value) for value in vt[index, :])
            for index in range(selected)
        ),
        explained_variance_ratio=tuple(float(value) for value in ratios[:selected]),
        explained_variance_total=cumulative_total,
        target_met=cumulative_total + 1e-15 >= variance_target,
    )


def _emission_log_probabilities(
    observations: np.ndarray,
    means: np.ndarray,
    variances: np.ndarray,
) -> np.ndarray:
    features = observations.shape[1]
    normalizer = -0.5 * (
        features * math.log(2.0 * math.pi)
        + np.log(variances).sum(axis=1)
    )
    diff = observations[:, None, :] - means[None, :, :]
    exponent = -0.5 * np.sum(diff * diff / variances[None, :, :], axis=2)
    return normalizer[None, :] + exponent


def _forward_backward_scaled(
    observations: np.ndarray,
    start: np.ndarray,
    transition: np.ndarray,
    means: np.ndarray,
    variances: np.ndarray,
) -> tuple[np.ndarray, np.ndarray, np.ndarray, np.ndarray, float]:
    log_b = _emission_log_probabilities(observations, means, variances)
    maximum = log_b.max(axis=1, keepdims=True)
    emission = np.exp(log_b - maximum)
    length, states = emission.shape
    alpha = np.zeros((length, states), dtype=np.float64)
    scales = np.zeros(length, dtype=np.float64)
    alpha[0] = start * emission[0]
    scales[0] = alpha[0].sum()
    if not math.isfinite(float(scales[0])) or scales[0] <= 0:
        raise DetectorConfigError("HMM forward pass underflowed at the first observation")
    alpha[0] /= scales[0]
    for index in range(1, length):
        alpha[index] = (alpha[index - 1] @ transition) * emission[index]
        scales[index] = alpha[index].sum()
        if not math.isfinite(float(scales[index])) or scales[index] <= 0:
            raise DetectorConfigError("HMM forward pass underflowed")
        alpha[index] /= scales[index]
    beta = np.ones_like(alpha)
    for index in range(length - 2, -1, -1):
        beta[index] = (
            transition
            @ (emission[index + 1] * beta[index + 1])
        ) / scales[index + 1]
    gamma = alpha * beta
    gamma /= gamma.sum(axis=1, keepdims=True)
    xi = np.zeros((length - 1, states, states), dtype=np.float64)
    for index in range(length - 1):
        xi[index] = (
            alpha[index, :, None]
            * transition
            * (emission[index + 1] * beta[index + 1])[None, :]
        )
        denominator = xi[index].sum()
        if denominator > 0:
            xi[index] /= denominator
    log_likelihood = float(
        np.sum(np.log(scales) + maximum[:, 0])
    )
    return alpha, beta, gamma, xi, log_likelihood


def _m_step(
    sequences: Sequence[np.ndarray],
    *,
    n_states: int,
    start: np.ndarray,
    transition: np.ndarray,
    means: np.ndarray,
    variances: np.ndarray,
    min_covar: float,
) -> tuple[np.ndarray, np.ndarray, np.ndarray, np.ndarray]:
    starts = np.zeros(n_states)
    transitions = np.zeros((n_states, n_states))
    weighted_sum = np.zeros_like(means)
    state_mass = np.zeros(n_states)
    weighted_square = np.zeros_like(variances)
    for observations in sequences:
        alpha, beta, gamma, xi, _ = _forward_backward_scaled(
            observations, start, transition, means, variances
        )
        del alpha, beta
        starts += gamma[0]
        if len(observations) > 1:
            transitions += xi.sum(axis=0)
        weighted_sum += gamma.T @ observations
        state_mass += gamma.sum(axis=0)
        for state in range(n_states):
            diff = observations - means[state]
            weighted_square[state] += np.sum(
                gamma[:, state, None] * diff * diff, axis=0
            )
    if np.any(state_mass <= 0):
        raise DetectorConfigError("HMM EM assigned zero mass to a state")
    new_start = starts / starts.sum()
    row_totals = transitions.sum(axis=1)
    new_transition = transition.copy()
    nonzero = row_totals > 0
    new_transition[nonzero] = transitions[nonzero] / row_totals[nonzero, None]
    new_means = weighted_sum / state_mass[:, None]
    new_variances = weighted_square / state_mass[:, None]
    new_variances = np.maximum(new_variances, min_covar)
    return new_start, new_transition, new_means, new_variances


def fit_gaussian_hmm(
    sequences: Sequence[Sequence[float]],
    *,
    n_states: int,
    n_init: int,
    max_iter: int,
    tolerance: float,
    random_seed: int,
    min_covar: float,
    self_transition: float,
) -> tuple[HMMModel | None, list[dict[str, Any]]]:
    if not sequences:
        return None, [{
            "init_index": 0,
            "status": "FAILED",
            "reason": "NO_TRAINING_SEQUENCES",
        }]
    arrays = [np.asarray(sequence, dtype=np.float64) for sequence in sequences]
    feature_count = arrays[0].shape[1]
    if any(array.ndim != 2 or array.shape[1] != feature_count for array in arrays):
        raise DetectorConfigError("HMM training sequences have incompatible dimensions")
    pooled = np.concatenate(arrays, axis=0)
    if pooled.shape[0] < n_states or not np.isfinite(pooled).all():
        return None, [{
            "init_index": 0,
            "status": "FAILED",
            "reason": "DEGENERATE_TRAINING_DATA",
        }]
    rng = np.random.default_rng(random_seed)
    attempts: list[dict[str, Any]] = []
    candidates: list[HMMModel] = []
    data_variance = np.maximum(pooled.var(axis=0), min_covar)
    for init_index in range(n_init):
        start = np.full(n_states, 1.0 / n_states)
        transition = np.full(
            (n_states, n_states),
            (1.0 - self_transition) / (n_states - 1),
        )
        np.fill_diagonal(transition, self_transition)
        indices = rng.choice(pooled.shape[0], size=n_states, replace=False)
        means = pooled[indices].copy()
        jitter = 1.0 + rng.normal(0.0, 0.05, size=(n_states, feature_count))
        variances = np.maximum(
            data_variance[None, :] * jitter,
            min_covar,
        )
        previous_likelihood = -math.inf
        converged = False
        iteration = 0
        for iteration in range(1, max_iter + 1):
            try:
                new_start, new_transition, new_means, new_variances = _m_step(
                    arrays,
                    n_states=n_states,
                    start=start,
                    transition=transition,
                    means=means,
                    variances=variances,
                    min_covar=min_covar,
                )
                likelihood = 0.0
                for observations in arrays:
                    _, _, _, _, value = _forward_backward_scaled(
                        observations,
                        new_start,
                        new_transition,
                        new_means,
                        new_variances,
                    )
                    likelihood += value
                if not math.isfinite(likelihood):
                    raise DetectorConfigError("non-finite HMM likelihood")
                start, transition, means, variances = (
                    new_start, new_transition, new_means, new_variances
                )
                if abs(likelihood - previous_likelihood) < tolerance:
                    converged = True
                    previous_likelihood = likelihood
                    break
                previous_likelihood = likelihood
            except (DetectorConfigError, FloatingPointError, np.linalg.LinAlgError) as exc:
                attempts.append({
                    "init_index": init_index,
                    "status": "FAILED",
                    "reason": str(exc),
                    "iterations": iteration,
                })
                break
        else:
            likelihood = previous_likelihood
        if not math.isfinite(previous_likelihood):
            continue
        if not any(
            attempt["init_index"] == init_index and attempt["status"] == "FAILED"
            for attempt in attempts
        ):
            model = HMMModel(
                start_probability=tuple(float(value) for value in start),
                transition_matrix=tuple(
                    tuple(float(value) for value in row) for row in transition
                ),
                means=tuple(tuple(float(value) for value in row) for row in means),
                variances=tuple(
                    tuple(float(value) for value in row) for row in variances
                ),
                log_likelihood=float(previous_likelihood),
                iterations=iteration,
                converged=converged,
                init_index=init_index,
            )
            candidates.append(model)
            attempts.append({
                "init_index": init_index,
                "status": "CONVERGED" if converged else "MAX_ITER",
                "log_likelihood": model.log_likelihood,
                "iterations": iteration,
            })
    if not candidates:
        return None, attempts
    selected = max(
        candidates,
        key=lambda model: (model.log_likelihood, -model.init_index),
    )
    return selected, attempts


def forward_filter(
    model: HMMModel,
    vector: Sequence[float],
    previous: Sequence[float] | None,
) -> tuple[tuple[float, ...], float]:
    """One causal filtered posterior; sequence starts use start_probability only."""
    means = np.asarray(model.means, dtype=np.float64)
    variances = np.asarray(model.variances, dtype=np.float64)
    log_b = _emission_log_probabilities(
        np.asarray(vector, dtype=np.float64)[None, :], means, variances
    )[0]
    maximum = float(log_b.max())
    emission = np.exp(log_b - maximum)
    if previous is None:
        prior = np.asarray(model.start_probability, dtype=np.float64)
    else:
        prior = np.asarray(previous, dtype=np.float64) @ np.asarray(
            model.transition_matrix, dtype=np.float64
        )
    posterior = prior * emission
    total = float(posterior.sum())
    if not math.isfinite(total) or total <= 0:
        raise DetectorConfigError("HMM forward filter produced no finite posterior")
    posterior /= total
    log_likelihood = math.log(total) + maximum
    return tuple(float(value) for value in posterior), log_likelihood


def _permutation_matching(
    old_centroids: np.ndarray,
    new_centroids: np.ndarray,
) -> tuple[tuple[int, ...], float]:
    states = old_centroids.shape[0]
    best: tuple[tuple[int, ...], float] | None = None
    for mapping in permutations(range(states)):
        cost = float(np.sum(
            (old_centroids - new_centroids[list(mapping)]) ** 2
        ))
        candidate = (mapping, cost)
        if best is None or cost < best[1] - 1e-15 or (
            abs(cost - best[1]) <= 1e-15 and mapping < best[0]
        ):
            best = candidate
    assert best is not None
    return best


@dataclass(frozen=True)
class TradingDay:
    trade_date: str
    sessions: tuple[tuple[str, datetime, datetime], ...]


def load_trading_schedule(split_document: Mapping[str, Any], scope: Mapping[str, Any]) -> list[TradingDay]:
    raw_days = split_document.get("trading_days")
    if raw_days is None:
        raw_days = split_document.get("trading_dates")
    scope_start = iso_time(scope["start"], "scope.start")
    scope_end = iso_time(scope["end"], "scope.end")
    days: list[TradingDay] = []
    if raw_days is not None:
        if not isinstance(raw_days, list) or not raw_days:
            raise DetectorConfigError("split trading days must be a non-empty array")
        for raw_day in raw_days:
            if isinstance(raw_day, str):
                trade_date = raw_day
                sessions_raw = []
            elif isinstance(raw_day, Mapping):
                trade_date = required_text(raw_day.get("trade_date"), "split trading day")
                sessions_raw = raw_day.get("sessions", [])
            else:
                raise DetectorConfigError("split trading day must be a date or object")
            sessions = []
            for session in sessions_raw:
                session = require_object(
                    session,
                    required={"session_id", "start", "end"},
                    path=f"split.{trade_date}.sessions[]",
                )
                sessions.append((
                    required_text(session["session_id"], "session_id"),
                    iso_time(session["start"], "session.start"),
                    iso_time(session["end"], "session.end"),
                ))
            days.append(TradingDay(trade_date, tuple(sessions)))
    else:
        current = scope_start.date()
        while current <= scope_end.date():
            days.append(TradingDay(current.isoformat(), ()))
            current += timedelta(days=1)
    return days


def model_schedule_targets(
    trading_days: Sequence[TradingDay],
    *,
    anchor_trade_date: str,
    refit_every: int,
    inference_days: int,
) -> list[dict[str, Any]]:
    indices = [index for index, day in enumerate(trading_days) if day.trade_date == anchor_trade_date]
    if len(indices) != 1:
        raise DetectorConfigError("schedule anchor must identify exactly one frozen trading day")
    anchor_index = indices[0]
    targets = []
    for target_index in range(anchor_index, len(trading_days), refit_every):
        valid_indices = list(
            range(target_index, min(len(trading_days), target_index + inference_days))
        )
        targets.append({
            "batch_index": len(targets),
            "target_trade_date": trading_days[target_index].trade_date,
            "target_index": target_index,
            "planned_valid_trade_dates": [
                trading_days[index].trade_date for index in valid_indices
            ],
        })
    return targets


def select_day_model(
    *,
    trade_date: str,
    trading_days: Sequence[TradingDay],
    targets: Sequence[Mapping[str, Any]],
    models: Mapping[str, Mapping[str, Any]],
    on_model_unavailable: str,
) -> dict[str, Any]:
    index_by_date = {day.trade_date: index for index, day in enumerate(trading_days)}
    if trade_date not in index_by_date:
        raise DetectorConfigError(f"trade date is outside the frozen calendar: {trade_date}")
    current_index = index_by_date[trade_date]
    covering = [
        target for target in targets
        if target["target_trade_date"] in models
        and models[target["target_trade_date"]].get("status") == "AVAILABLE"
        and target["target_index"] <= current_index < target["target_index"] + len(target["planned_valid_trade_dates"])
    ]
    if covering:
        target = max(covering, key=lambda item: item["target_index"])
        return {
            "selection": "scheduled"
            if target["target_trade_date"] == trade_date
            else "planned_reuse",
            "target": target,
            "model": models[target["target_trade_date"]],
            "fallback_reason": None,
            "model_age_trading_days": current_index - int(target["target_index"]),
            "model_overdue_trading_days": 0,
            "degraded": False,
        }
    reason = "PLANNED_MODEL_UNAVAILABLE_OR_NOT_COVERING_DAY"
    if on_model_unavailable == "use_previous":
        previous = [
            target for target in targets
            if target["target_trade_date"] in models
            and models[target["target_trade_date"]].get("status") == "AVAILABLE"
            and target["target_index"] < current_index
        ]
        if previous:
            target = max(previous, key=lambda item: item["target_index"])
            age = current_index - int(target["target_index"])
            return {
                "selection": "fallback",
                "target": target,
                "model": models[target["target_trade_date"]],
                "fallback_reason": reason,
                "model_age_trading_days": age,
                "model_overdue_trading_days": max(
                    0, age - len(target["planned_valid_trade_dates"]) + 1
                ),
                "degraded": True,
            }
    return {
        "selection": "unavailable",
        "target": None,
        "model": None,
        "fallback_reason": reason,
        "model_age_trading_days": None,
        "model_overdue_trading_days": None,
        "degraded": True,
    }


@dataclass(frozen=True)
class RegimePoint:
    event_time: datetime
    available_time: datetime | None
    detected_time: datetime | None
    valid: bool
    status: str
    vector: tuple[float, ...] | None
    raw_z: tuple[float, ...] | None
    quality_flags: tuple[str, ...]
    input_result_ids: tuple[str, ...]


@dataclass
class SessionVectorSet:
    instrument_id: str
    trade_date: str
    session_id: str
    session_start: datetime
    session_end: datetime
    points: list[RegimePoint]
    selected_results: tuple[SelectedResult, ...]

    @property
    def valid_vectors(self) -> list[tuple[float, ...]]:
        return [point.vector for point in self.points if point.vector is not None]

    @property
    def sequences(self) -> list[list[tuple[float, ...]]]:
        output: list[list[tuple[float, ...]]] = []
        current: list[tuple[float, ...]] = []
        for point in self.points:
            if point.vector is None:
                if current:
                    output.append(current)
                    current = []
            else:
                current.append(point.vector)
        if current:
            output.append(current)
        return output


def sample_session_vectors(
    selected_results: Sequence[SelectedResult],
    config: Mapping[str, Any],
    *,
    session_start: datetime,
    session_end: datetime,
    audit_availability_known: bool,
) -> SessionVectorSet:
    if not selected_results:
        raise DetectorConfigError("regime session has no selected FeatureResults")
    scopes = [result.result.get("scope") for result in selected_results]
    if any(not isinstance(scope, Mapping) for scope in scopes):
        raise DetectorConfigError("regime input result has no scope")
    first_scope = scopes[0]
    assert isinstance(first_scope, Mapping)
    instrument = str(first_scope["instrument_id"])
    trade_date = str(first_scope["trade_date"])
    session_id = str(first_scope["session_id"])
    for scope in scopes[1:]:
        assert isinstance(scope, Mapping)
        if (
            scope["instrument_id"] != instrument
            or scope["trade_date"] != trade_date
            or scope["session_id"] != session_id
        ):
            raise DetectorConfigError("regime inputs must share one session")
    interval = normalize_duration(config["sampling"]["interval"], "sampling.interval")
    max_age = normalize_duration(config["sampling"]["max_feature_age"], "sampling.max_feature_age")
    window = normalize_duration(
        config["normalization"]["baseline_window"], "normalization.baseline_window"
    )
    min_obs = int(config["normalization"]["min_obs"])
    scale_multiplier = float(config["normalization"]["scale_multiplier"])
    clip_lower = float(config["normalization"]["clip"]["lower"])
    clip_upper = float(config["normalization"]["clip"]["upper"])
    max_slots = max(min_obs, int(window // interval))
    identity_items = {
        feature["item_id"] for feature in config["features"]
        if feature.get("normalization") == "identity"
    }
    passthrough = [result.item_id in identity_items for result in selected_results]

    feeds = [
        _ValueFeed(
            (
                {
                    **row,
                    "record_id": row.get("record_id"),
                }
                for row in _iter_parquet_rows(result.value_ref)
            ),
            replay_unknown=True,
        )
        for result in selected_results
    ]
    audit_feeds = [
        _AuditFeed(_iter_audit_events(result.audit_ref))
        for result in selected_results
    ]
    baselines: list[deque[float]] = [deque() for _ in selected_results]
    points: list[RegimePoint] = []
    grid_time = session_start
    while grid_time < session_end:
        values: list[float] = []
        raw_z: list[float | None] = []
        statuses: list[str] = []
        flags: set[str] = set()
        available_times: list[datetime | None] = []
        unknown_availability = not audit_availability_known
        reset_baseline = False
        for index, (feed, audit_feed, baseline) in enumerate(
            zip(feeds, audit_feeds, baselines, strict=True)
        ):
            feed.advance(grid_time)
            latest = feed.latest
            matched_time = None
            if latest is not None and isinstance(latest.get("event_time"), datetime):
                matched_time = latest["event_time"].astimezone(UTC)
            audit_feed.advance(grid_time, matched_time)
            audit_known = selected_results[index].audit_has_available_time and audit_feed.known
            gaps = audit_feed.gaps(
                grid_time, matched_time, audit_known=audit_known
            )
            value: float | None = None
            age_ms = None
            if latest is None:
                status = "NO_INPUT"
            else:
                value = finite_or_none(latest.get("value"))
                available = latest.get("available_time")
                available_time = (
                    available.astimezone(UTC) if isinstance(available, datetime) else None
                )
                available_times.append(available_time)
                if available_time is None:
                    unknown_availability = True
                if matched_time is not None:
                    age_ms = int((grid_time - matched_time).total_seconds() * 1000)
                if matched_time is None or age_ms > int(max_age.total_seconds() * 1000):
                    status = "STALE_DATA"
                elif gaps:
                    status = "KNOWN_SOURCE_GAP"
                    reset_baseline = True
                    flags.update(
                        flag for event in gaps for flag in event.warning_flags
                    )
                elif value is None:
                    status = "INVALID_INPUT"
                else:
                    status = "VALID"
            statuses.append(status)
            if status == "VALID" and value is not None and passthrough[index]:
                raw_z.append(value)
                values.append(value)
            elif status == "VALID" and value is not None:
                history = list(baseline)
                if len(history) >= min_obs:
                    center = median(history)
                    mad = median_absolute_deviation(history, center)
                    scale = scale_multiplier * mad
                    if scale > 0:
                        z = (value - center) / scale
                    elif value == center:
                        z = 0.0
                    else:
                        z = None
                        statuses[-1] = "INVALID_MAD_ZERO"
                        flags.add("MAD_ZERO_CHANGED_DIMENSION")
                else:
                    z = None
                    statuses[-1] = "WARMUP"
                raw_z.append(z)
                values.append(value)
                baseline.append(float(value))
                while len(baseline) > max_slots:
                    baseline.popleft()
            else:
                raw_z.append(None)
                values.append(float("nan"))
            if reset_baseline:
                for item in baselines:
                    item.clear()
        if any(status == "KNOWN_SOURCE_GAP" for status in statuses):
            for baseline in baselines:
                baseline.clear()
        if unknown_availability:
            flags.update({"research_only", "availability_unverified", "event_time_assumed_replay"})
        if all(status == "VALID" and z is not None and math.isfinite(z) for status, z in zip(statuses, raw_z, strict=True)):
            clipped = tuple(
                float(z) if identity else max(clip_lower, min(clip_upper, float(z)))
                for z, identity in zip(raw_z, passthrough, strict=True)
                if z is not None
            )
            if len(clipped) != len(selected_results):
                raise DetectorConfigError("normalized regime vector is incomplete")
            valid = True
            status = "VALID"
        else:
            clipped = None
            valid = False
            if "KNOWN_SOURCE_GAP" in statuses:
                status = "KNOWN_SOURCE_GAP"
            elif "INVALID_MAD_ZERO" in statuses:
                status = "INVALID_MAD_ZERO"
            elif "STALE_DATA" in statuses:
                status = "STALE_DATA"
            elif "INVALID_INPUT" in statuses:
                status = "INVALID_INPUT"
            elif "NO_INPUT" in statuses:
                status = "NO_INPUT"
            else:
                status = "WARMUP"
        if valid and not unknown_availability:
            available_time = max(
                (item for item in available_times if item is not None),
                default=grid_time,
            )
            detected_time = max(grid_time, available_time)
        else:
            available_time = None if unknown_availability else grid_time
            detected_time = None if unknown_availability else grid_time
        points.append(RegimePoint(
            event_time=grid_time,
            available_time=available_time,
            detected_time=detected_time,
            valid=valid,
            status=status,
            vector=clipped,
            raw_z=(
                tuple(float(z) for z in raw_z if z is not None)
                if all(z is not None for z in raw_z)
                else None
            ),
            quality_flags=tuple(sorted(flags)),
            input_result_ids=tuple(sorted(
                result.result["result_id"] for result in selected_results
            )),
        ))
        grid_time += interval
    return SessionVectorSet(
        instrument_id=instrument,
        trade_date=trade_date,
        session_id=session_id,
        session_start=session_start,
        session_end=session_end,
        points=points,
        selected_results=tuple(selected_results),
    )


def _iter_parquet_rows(ref):
    import pyarrow.parquet as pq

    path = __import__(
        "quantsage_discovery.core.artifacts", fromlist=["artifact_path"]
    ).artifact_path(ref.uri)
    parquet = pq.ParquetFile(path)
    columns = [
        name
        for name in (
            "event_time", "available_time", "instrument_id", "trade_date",
            "session_id", "value",
        )
        if name in parquet.schema_arrow.names
    ]
    for batch in parquet.iter_batches(batch_size=65_536, columns=columns):
        yield from batch.to_pylist()


def _iter_audit_events(ref):
    from .common import iter_audit_quality_events

    yield from iter_audit_quality_events(ref)


def model_feature_fingerprint(selected_results: Sequence[SelectedResult]) -> str:
    return canonical_hash([
        {
            "item_id": result.item_id,
            "feature_ref": result.feature_ref,
            "definition_hash": result.definition_hash,
            "output_name": result.output_name,
        }
        for result in selected_results
    ])


def fit_model_record(
    *,
    target_trade_date: str,
    target_session_start: datetime,
    training_sets: Sequence[SessionVectorSet],
    selected_results: Sequence[SelectedResult],
    config: Mapping[str, Any],
    previous_model: Mapping[str, Any] | None,
    fitting_allowed: bool,
) -> dict[str, Any]:
    """Fit one target model and retain every successful/failed initialization."""
    valid_days = sorted({
        vectors.trade_date for vectors in training_sets
        if any(point.valid for point in vectors.points)
    })
    minimum = int(config["training"]["minimum_history_trading_days"])
    feature_fingerprint = model_feature_fingerprint(selected_results)
    if len(valid_days) < minimum:
        return {
            "status": "UNAVAILABLE",
            "reason": "INSUFFICIENT_HISTORY",
            "target_trade_date": target_trade_date,
            "assumed_model_ready_time": time_text(target_session_start),
            "model_available_time": None,
            "valid_training_trading_days": len(valid_days),
            "minimum_history_trading_days": minimum,
            "training_dates": valid_days,
            "attempts": [],
            "feature_fingerprint": feature_fingerprint,
        }
    if not fitting_allowed:
        return {
            "status": "UNAVAILABLE",
            "reason": "SPLIT_FITTING_NOT_AUTHORIZED",
            "target_trade_date": target_trade_date,
            "assumed_model_ready_time": time_text(target_session_start),
            "model_available_time": None,
            "valid_training_trading_days": len(valid_days),
            "minimum_history_trading_days": minimum,
            "training_dates": valid_days,
            "attempts": [],
            "feature_fingerprint": feature_fingerprint,
        }
    sequences = [
        sequence
        for vectors in training_sets
        for sequence in vectors.sequences
        if sequence
    ]
    all_vectors = [
        vector for sequence in sequences for vector in sequence
    ]
    if not all_vectors:
        return {
            "status": "UNAVAILABLE",
            "reason": "NO_VALID_TRAINING_VECTORS",
            "target_trade_date": target_trade_date,
            "assumed_model_ready_time": time_text(target_session_start),
            "model_available_time": None,
            "valid_training_trading_days": len(valid_days),
            "minimum_history_trading_days": minimum,
            "training_dates": valid_days,
            "attempts": [],
            "feature_fingerprint": feature_fingerprint,
        }
    training_matrix = np.asarray(all_vectors, dtype=np.float64)
    centered = training_matrix - training_matrix.mean(axis=0, keepdims=True)
    if centered.shape[0] < 2 or np.linalg.matrix_rank(centered) < 1:
        return {
            "status": "UNAVAILABLE",
            "reason": "DEGENERATE_TRAINING_DATA",
            "target_trade_date": target_trade_date,
            "assumed_model_ready_time": time_text(target_session_start),
            "model_available_time": None,
            "valid_training_trading_days": len(valid_days),
            "minimum_history_trading_days": minimum,
            "training_dates": valid_days,
            "attempts": [],
            "feature_fingerprint": feature_fingerprint,
        }
    try:
        pca = fit_pca(
            all_vectors,
            feature_count=len(selected_results),
            enabled_if_features_gt=int(config["pca"]["enabled_if_features_gt"]),
            variance_target=float(config["pca"]["explained_variance_target"]),
            max_components=int(config["pca"]["max_components"]),
        )
    except DetectorConfigError as exc:
        return {
            "status": "UNAVAILABLE",
            "reason": str(exc),
            "target_trade_date": target_trade_date,
            "assumed_model_ready_time": time_text(target_session_start),
            "model_available_time": None,
            "valid_training_trading_days": len(valid_days),
            "minimum_history_trading_days": minimum,
            "training_dates": valid_days,
            "attempts": [],
            "feature_fingerprint": feature_fingerprint,
        }
    transformed = [
        tuple(float(value) for value in pca.transform(vector))
        for sequence in sequences
        for vector in sequence
    ]
    transformed_sequences = []
    offset = 0
    for sequence in sequences:
        length = len(sequence)
        transformed_sequences.append(transformed[offset:offset + length])
        offset += length
    model, attempts = fit_gaussian_hmm(
        transformed_sequences,
        n_states=int(config["hmm"]["n_states"]),
        n_init=int(config["hmm"]["n_init"]),
        max_iter=int(config["hmm"]["max_iter"]),
        tolerance=float(config["hmm"]["tol"]),
        random_seed=int(config["hmm"]["random_seed"]),
        min_covar=float(config["hmm"]["min_covar"]),
        self_transition=float(config["transition_initialization"]["self_transition"]),
    )
    if model is None:
        return {
            "status": "UNAVAILABLE",
            "reason": "ALL_HMM_INITIALIZATIONS_FAILED",
            "target_trade_date": target_trade_date,
            "assumed_model_ready_time": time_text(target_session_start),
            "model_available_time": None,
            "valid_training_trading_days": len(valid_days),
            "minimum_history_trading_days": minimum,
            "training_dates": valid_days,
            "attempts": attempts,
            "feature_fingerprint": feature_fingerprint,
            "pca": pca.to_dict(),
        }
    label_map = {str(index): f"state_{index}" for index in range(model.n_states)}
    label_inverse = {value: int(key) for key, value in label_map.items()}
    label_lineage_id = "lineage_" + feature_fingerprint.removeprefix("sha256:")[:24]
    mapping = {
        "mode": "initial",
        "old_to_new": None,
        "distances": None,
    }
    if previous_model is not None:
        previous_pca = PCAModel.from_dict(previous_model["pca"])
        previous_hmm = HMMModel.from_dict(previous_model["hmm"])
        previous_feature = previous_model.get("feature_fingerprint")
        compatible = (
            previous_feature == feature_fingerprint
            and previous_hmm.n_states == model.n_states
            and previous_hmm.n_features == model.n_features
        )
        if compatible:
            old_centroids = np.asarray([
                previous_pca.inverse_centroid(centroid)
                for centroid in previous_hmm.means
            ])
            new_centroids = np.asarray([
                pca.inverse_centroid(centroid) for centroid in model.means
            ])
            old_to_new, cost = _permutation_matching(old_centroids, new_centroids)
            old_labels = [
                previous_model["label_map"][str(index)]
                for index in range(previous_hmm.n_states)
            ]
            label_map = {
                str(new_index): old_labels[old_index]
                for old_index, new_index in enumerate(old_to_new)
            }
            label_inverse = {value: int(key) for key, value in label_map.items()}
            label_lineage_id = previous_model["label_lineage_id"]
            mapping = {
                "mode": "hungarian",
                "old_to_new": list(old_to_new),
                "distances": [
                    float(
                        np.sum(
                            (old_centroids[old_index] - new_centroids[new_index]) ** 2
                        )
                    )
                    for old_index, new_index in enumerate(old_to_new)
                ],
                "total_cost": cost,
            }
        else:
            label_lineage_id = "lineage_new_" + feature_fingerprint.removeprefix("sha256:")[:24]
            mapping = {
                "mode": "lineage_reset",
                "old_to_new": None,
                "distances": None,
            }
    model_ref_seed = {
        "target_trade_date": target_trade_date,
        "feature_fingerprint": feature_fingerprint,
        "pca": pca.to_dict(),
        "hmm": model.to_dict(),
        "label_map": label_map,
        "lineage": label_lineage_id,
    }
    model_ref = "model_" + canonical_hash(model_ref_seed).removeprefix("sha256:")[:32]
    return {
        "status": "AVAILABLE",
        "reason": None,
        "model_ref": model_ref,
        "target_trade_date": target_trade_date,
        "assumed_model_ready_time": time_text(target_session_start),
        "model_available_time": None,
        "valid_training_trading_days": len(valid_days),
        "minimum_history_trading_days": minimum,
        "preferred_training_dates": [vectors.trade_date for vectors in training_sets],
        "training_dates": valid_days,
        "attempts": attempts,
        "feature_fingerprint": feature_fingerprint,
        "pca": pca.to_dict(),
        "hmm": model.to_dict(),
        "label_map": label_map,
        "label_inverse": label_inverse,
        "label_lineage_id": label_lineage_id,
        "mapping": mapping,
        "max_training_log_likelihood": model.log_likelihood,
        "fit_recorded_time": datetime.now(UTC).isoformat(),
    }


@dataclass
class RegimeOpenEpisode:
    episode_id: str
    regime_id: str
    start: datetime
    confirmed_time: datetime
    model_ref: str
    lineage_id: str
    transition_ids: list[str] = field(default_factory=list)
    quality_flags: set[str] = field(default_factory=set)


@dataclass
class RegimeClosedEpisode:
    episode: RegimeOpenEpisode
    end: datetime | None
    censor: datetime | None
    last_valid: datetime | None
    reason: str
    left_truncated: bool
    right_censored: bool


class RegimeProcessor:
    def __init__(
        self,
        *,
        config: Mapping[str, Any],
        identity_hash: str,
        instrument_id: str,
        trade_date: str,
        session_id: str,
        session_start: datetime,
        session_end: datetime,
        scope_start: datetime,
        scope_end: datetime,
        model_selection: Mapping[str, Any],
        base_quality_flags: Sequence[str],
    ):
        self.config = config
        self.identity_hash = identity_hash
        self.instrument_id = instrument_id
        self.trade_date = trade_date
        self.session_id = session_id
        self.session_start = session_start
        self.session_end = session_end
        self.scope_start = scope_start
        self.scope_end = scope_end
        self.model_selection = dict(model_selection)
        self.base_quality_flags = tuple(base_quality_flags)
        self.previous: tuple[float, ...] | None = None
        self.confirmed_local: int | None = None
        self.confirmed_label: str | None = None
        self.confirmed_time: datetime | None = None
        self.candidate_local: int | None = None
        self.candidate_start: datetime | None = None
        self.candidate_count = 0
        self.open_episode: RegimeOpenEpisode | None = None
        self.closed_episodes: list[RegimeClosedEpisode] = []
        self.transitions: list[dict[str, Any]] = []
        self.states: list[dict[str, Any]] = []
        self.state_counts: Counter[str] = Counter()
        self.confirmed_counts: Counter[str] = Counter()
        self.transition_count = 0
        self.last_valid_time: datetime | None = None
        self.last_time: datetime | None = None
        self.log_likelihood = 0.0
        self.log_likelihood_count = 0
        self.last_grid_time: datetime | None = None

    @property
    def model(self) -> HMMModel:
        document = self.model_selection["model"]["hmm"]
        return HMMModel.from_dict(document)

    @property
    def pca(self) -> PCAModel:
        return PCAModel.from_dict(self.model_selection["model"]["pca"])

    @property
    def label_map(self) -> Mapping[str, str]:
        return self.model_selection["model"]["label_map"]

    @property
    def model_ref(self) -> str:
        return self.model_selection["model"]["model_ref"]

    @property
    def lineage_id(self) -> str:
        return self.model_selection["model"]["label_lineage_id"]

    def _logical_id(self, kind: str, state: str, at: datetime) -> str:
        digest = canonical_hash({
            "identity": self.identity_hash,
            "instrument": self.instrument_id,
            "trade_date": self.trade_date,
            "session": self.session_id,
            "kind": kind,
            "state": state,
            "time": time_text(at),
        }).removeprefix("sha256:")
        return f"{kind}_{digest[:32]}"

    def _confidence_band(self, probability: float) -> str:
        thresholds = self.config["regime_confidence"]
        if probability < thresholds["uncertain_below"]:
            return "uncertain"
        if probability < thresholds["confident_above"]:
            return "weak"
        if probability < thresholds["strong_above"]:
            return "confident"
        return "strong"

    def _close_episode(
        self,
        at: datetime | None,
        *,
        censor: bool,
        reason: str,
    ) -> None:
        if self.open_episode is None:
            return
        self.closed_episodes.append(
            RegimeClosedEpisode(
                episode=self.open_episode,
                end=None if censor else at,
                censor=at if censor else None,
                last_valid=self.last_valid_time,
                reason=reason,
                left_truncated=self.open_episode.start < self.scope_start,
                right_censored=censor,
            )
        )
        self.open_episode = None

    def _reset_confirmation(self, at: datetime, reason: str) -> None:
        self._close_episode(at, censor=True, reason=reason)
        self.previous = None
        self.confirmed_local = None
        self.confirmed_label = None
        self.confirmed_time = None
        self.candidate_local = None
        self.candidate_start = None
        self.candidate_count = 0

    def process(
        self,
        points: Iterable[RegimePoint],
        *,
        start_time: datetime | None = None,
    ) -> Iterator[dict[str, Any]]:
        for point in points:
            if start_time is not None and point.event_time < start_time:
                continue
            self.last_time = point.event_time
            self.last_grid_time = point.event_time
            model = self.model
            if not point.valid or point.vector is None:
                self._reset_confirmation(point.event_time, point.status)
                row = self._state_row(
                    point,
                    probabilities=(),
                    raw_local=None,
                    confidence=None,
                    band=None,
                    status=point.status,
                    episode_id=None,
                    start_time=None,
                    observed_duration=None,
                )
                self.state_counts[point.status] += 1
                self.states.append(row)
                if self.scope_start <= point.event_time < self.scope_end:
                    yield row
                continue
            transformed = self.pca.transform(point.vector)
            probabilities, log_likelihood = forward_filter(
                model, tuple(float(value) for value in transformed), self.previous
            )
            self.previous = probabilities
            self.log_likelihood += log_likelihood
            self.log_likelihood_count += 1
            raw_local = min(
                range(len(probabilities)),
                key=lambda index: (-probabilities[index], index),
            )
            maximum = probabilities[raw_local]
            ordered = sorted(probabilities, reverse=True)
            margin = ordered[0] - ordered[1]
            band = self._confidence_band(maximum)
            status = "ACTIVE" if self.confirmed_label is not None else "UNKNOWN"
            episode_id = None
            episode_start = None
            observed_duration = None
            threshold = float(
                self.config["transition_confirmation"]["probability_threshold"]
            )
            required = int(
                self.config["transition_confirmation"]["consecutive_points"]
            )
            if maximum > threshold:
                if self.candidate_local == raw_local:
                    self.candidate_count += 1
                else:
                    self.candidate_local = raw_local
                    self.candidate_start = point.event_time
                    self.candidate_count = 1
            else:
                self.candidate_local = None
                self.candidate_start = None
                self.candidate_count = 0
            should_confirm = False
            if (
                self.candidate_local is not None
                and self.candidate_count >= required
            ):
                if self.confirmed_local is None:
                    should_confirm = True
                elif self.candidate_local != self.confirmed_local:
                    minimum_duration = normalize_duration(
                        self.config["minimum_regime_duration"], "minimum_regime_duration"
                    )
                    assert self.confirmed_time is not None
                    should_confirm = (
                        point.event_time - self.confirmed_time >= minimum_duration
                    )
            if should_confirm and self.candidate_local is not None:
                new_label = self.label_map[str(self.candidate_local)]
                previous_label = self.confirmed_label
                previous_time = self.confirmed_time
                if previous_label is not None:
                    self._close_episode(
                        point.event_time,
                        censor=False,
                        reason="natural_transition",
                    )
                self.confirmed_local = self.candidate_local
                self.confirmed_label = new_label
                self.confirmed_time = point.event_time
                episode_id = self._logical_id(
                    "regime_episode", new_label, point.event_time
                )
                self.open_episode = RegimeOpenEpisode(
                    episode_id=episode_id,
                    regime_id=new_label,
                    start=point.event_time,
                    confirmed_time=point.event_time,
                    model_ref=self.model_ref,
                    lineage_id=self.lineage_id,
                    quality_flags=set(self.base_quality_flags) | set(point.quality_flags),
                )
                if previous_label is not None:
                    transition_id = self._logical_id(
                        "regime_transition",
                        f"{previous_label}:{new_label}",
                        point.event_time,
                    )
                    self.open_episode.transition_ids.append(transition_id)
                    self.transitions.append({
                        "transition_id": transition_id,
                        "episode_id": episode_id,
                        "instrument_id": self.instrument_id,
                        "trade_date": self.trade_date,
                        "session_id": self.session_id,
                        "previous_state": previous_label,
                        "new_state": new_label,
                        "candidate_start_time": self.candidate_start,
                        "confirmed_time": point.event_time,
                        "detected_time": point.detected_time,
                        "probability": maximum,
                        "previous_probability": probabilities[
                            self.model_selection["model"]["label_inverse"][previous_label]
                        ],
                        "model_ref": self.model_ref,
                        "model_selection": self.model_selection["selection"],
                        "degraded": bool(self.model_selection["degraded"]),
                        "quality_flags": sorted(
                            set(self.base_quality_flags) | set(point.quality_flags)
                        ),
                    })
                    self.transition_count += 1
                    del previous_time
                self.candidate_local = None
                self.candidate_start = None
                self.candidate_count = 0
                status = "ACTIVE"
            if self.confirmed_label is not None:
                episode_id = (
                    self.open_episode.episode_id if self.open_episode is not None else None
                )
                episode_start = self.confirmed_time
                observed_duration = (
                    (point.event_time - self.confirmed_time).total_seconds()
                    if self.confirmed_time is not None
                    else None
                )
                self.confirmed_counts[self.confirmed_label] += 1
            self.last_valid_time = point.event_time
            self.state_counts[status] += 1
            row = self._state_row(
                point,
                probabilities=probabilities,
                raw_local=raw_local,
                confidence=maximum,
                band=band,
                status=status,
                episode_id=episode_id,
                start_time=episode_start,
                observed_duration=observed_duration,
                second_best=ordered[1],
                margin=margin,
            )
            self.states.append(row)
            if self.scope_start <= point.event_time < self.scope_end:
                yield row
        self._close_episode(self.scope_end, censor=True, reason="scope_end")

    def _state_row(
        self,
        point: RegimePoint,
        *,
        probabilities: Sequence[float],
        raw_local: int | None,
        confidence: float | None,
        band: str | None,
        status: str,
        episode_id: str | None,
        start_time: datetime | None,
        observed_duration: float | None,
        second_best: float | None = None,
        margin: float | None = None,
    ) -> dict[str, Any]:
        raw_state = (
            self.label_map[str(raw_local)] if raw_local is not None else None
        )
        return {
            "instrument_id": self.instrument_id,
            "trade_date": self.trade_date,
            "session_id": self.session_id,
            "event_time": point.event_time,
            "available_time": point.available_time,
            "detected_time": point.detected_time,
            "model_ref": self.model_ref,
            "model_selection": self.model_selection["selection"],
            "model_scheduled_start": self.model_selection["model"]["target_trade_date"],
            "model_age_trading_days": self.model_selection["model_age_trading_days"],
            "model_overdue_trading_days": self.model_selection["model_overdue_trading_days"],
            "degraded": bool(self.model_selection["degraded"]),
            "raw_state": raw_state,
            "confirmed_state": self.confirmed_label,
            "filtered_probabilities": [float(value) for value in probabilities],
            "max_probability": confidence,
            "second_best_probability": second_best,
            "probability_margin": margin,
            "confidence_band": band,
            "episode_id": episode_id,
            "regime_start_time": start_time,
            "observed_duration_seconds": observed_duration,
            "status": status,
            "quality_flags": sorted(
                set(self.base_quality_flags)
                | set(point.quality_flags)
                | ({"degraded_model"} if self.model_selection["degraded"] else set())
            ),
            "input_result_ids": list(point.input_result_ids),
        }

    def finalize(self) -> tuple[list[dict[str, Any]], list[dict[str, Any]]]:
        episodes = []
        durations = []
        for closed in self.closed_episodes:
            observed_end = closed.end or closed.censor or closed.last_valid
            observed_duration = (
                (observed_end - closed.episode.start).total_seconds()
                if observed_end is not None
                else None
            )
            duration = (
                (closed.end - closed.episode.start).total_seconds()
                if closed.end is not None
                else None
            )
            if duration is not None and not closed.left_truncated:
                durations.append(duration)
            episodes.append({
                "episode_id": closed.episode.episode_id,
                "instrument_id": self.instrument_id,
                "trade_date": self.trade_date,
                "session_id": self.session_id,
                "regime_id": closed.episode.regime_id,
                "start_time": closed.episode.start,
                "confirmed_time": closed.episode.confirmed_time,
                "end_time": closed.end,
                "censor_time": closed.censor,
                "last_valid_time": closed.last_valid,
                "observed_duration_seconds": observed_duration,
                "duration_seconds": duration,
                "left_truncated": closed.left_truncated,
                "right_censored": closed.right_censored,
                "new_start_in_scope": (
                    self.scope_start <= closed.episode.start < self.scope_end
                ),
                "model_ref": closed.episode.model_ref,
                "label_lineage_id": closed.episode.lineage_id,
                "member_transition_ids": list(closed.episode.transition_ids),
                "quality_flags": sorted(closed.episode.quality_flags),
            })
        return self.transitions, episodes

    def snapshot_state(self) -> dict[str, Any]:
        return {
            "schema_version": "regime_processor_state_v1",
            "last_grid_time": self.last_grid_time,
            "last_time": self.last_time,
            "last_valid_time": self.last_valid_time,
            "previous": None if self.previous is None else list(self.previous),
            "confirmed_local": self.confirmed_local,
            "confirmed_label": self.confirmed_label,
            "confirmed_time": self.confirmed_time,
            "candidate_local": self.candidate_local,
            "candidate_start": self.candidate_start,
            "candidate_count": self.candidate_count,
            "open_episode": self._episode_state(self.open_episode),
            "closed_episodes": [
                {
                    "episode": self._episode_state(item.episode),
                    "end": item.end,
                    "censor": item.censor,
                    "last_valid": item.last_valid,
                    "reason": item.reason,
                    "left_truncated": item.left_truncated,
                    "right_censored": item.right_censored,
                }
                for item in self.closed_episodes
            ],
            "transitions": list(self.transitions),
            "state_counts": dict(self.state_counts),
            "confirmed_counts": dict(self.confirmed_counts),
            "transition_count": self.transition_count,
            "log_likelihood": self.log_likelihood,
            "log_likelihood_count": self.log_likelihood_count,
        }

    @staticmethod
    def _episode_state(episode: RegimeOpenEpisode | None):
        if episode is None:
            return None
        return {
            "episode_id": episode.episode_id,
            "regime_id": episode.regime_id,
            "start": episode.start,
            "confirmed_time": episode.confirmed_time,
            "model_ref": episode.model_ref,
            "lineage_id": episode.lineage_id,
            "transition_ids": list(episode.transition_ids),
            "quality_flags": sorted(episode.quality_flags),
        }

    @staticmethod
    def _restore_episode(document: Mapping[str, Any] | None):
        if document is None:
            return None
        return RegimeOpenEpisode(
            episode_id=document["episode_id"],
            regime_id=document["regime_id"],
            start=iso_time(document["start"], "state.episode.start"),
            confirmed_time=iso_time(
                document["confirmed_time"], "state.episode.confirmed_time"
            ),
            model_ref=document["model_ref"],
            lineage_id=document["lineage_id"],
            transition_ids=list(document["transition_ids"]),
            quality_flags=set(document["quality_flags"]),
        )

    def restore_state(self, document: Mapping[str, Any]) -> None:
        if document.get("schema_version") != "regime_processor_state_v1":
            raise DetectorConfigError("unsupported regime processor checkpoint state")
        self.last_grid_time = (
            iso_time(document["last_grid_time"], "state.last_grid_time")
            if document.get("last_grid_time") is not None
            else None
        )
        self.last_time = (
            iso_time(document["last_time"], "state.last_time")
            if document.get("last_time") is not None
            else None
        )
        self.last_valid_time = (
            iso_time(document["last_valid_time"], "state.last_valid_time")
            if document.get("last_valid_time") is not None
            else None
        )
        self.previous = (
            tuple(float(value) for value in document["previous"])
            if document.get("previous") is not None
            else None
        )
        self.confirmed_local = document.get("confirmed_local")
        self.confirmed_label = document.get("confirmed_label")
        self.confirmed_time = (
            iso_time(document["confirmed_time"], "state.confirmed_time")
            if document.get("confirmed_time") is not None
            else None
        )
        self.candidate_local = document.get("candidate_local")
        self.candidate_start = (
            iso_time(document["candidate_start"], "state.candidate_start")
            if document.get("candidate_start") is not None
            else None
        )
        self.candidate_count = int(document.get("candidate_count", 0))
        self.open_episode = self._restore_episode(document.get("open_episode"))
        self.closed_episodes = []
        for item in document.get("closed_episodes", []):
            episode = self._restore_episode(item["episode"])
            if episode is None:
                raise DetectorConfigError("regime checkpoint closed episode is incomplete")
            self.closed_episodes.append(RegimeClosedEpisode(
                episode=episode,
                end=(
                    iso_time(item["end"], "state.end")
                    if item.get("end") is not None
                    else None
                ),
                censor=(
                    iso_time(item["censor"], "state.censor")
                    if item.get("censor") is not None
                    else None
                ),
                last_valid=(
                    iso_time(item["last_valid"], "state.last_valid")
                    if item.get("last_valid") is not None
                    else None
                ),
                reason=item["reason"],
                left_truncated=bool(item["left_truncated"]),
                right_censored=bool(item["right_censored"]),
            ))
        self.transitions = [
            {
                **transition,
                **{
                    name: iso_time(transition[name], f"state.transition.{name}")
                    for name in ("candidate_start_time", "confirmed_time", "detected_time")
                    if transition.get(name) is not None
                },
            }
            for transition in document.get("transitions", [])
        ]
        self.state_counts = Counter(document.get("state_counts", {}))
        self.confirmed_counts = Counter(document.get("confirmed_counts", {}))
        self.transition_count = int(document.get("transition_count", 0))
        self.log_likelihood = float(document.get("log_likelihood", 0.0))
        self.log_likelihood_count = int(document.get("log_likelihood_count", 0))
