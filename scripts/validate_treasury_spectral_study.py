"""Validate the independent spectral study without opening a registry or price data."""

from __future__ import annotations

import argparse
import hashlib
import json
import sys
from datetime import UTC, datetime
from pathlib import Path
from urllib.parse import unquote, urlparse

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))

from quantsage_discovery.research.feature_schemas import validate_feature_set_draft
from quantsage_discovery.research.l2_primitives import primitive_template_documents
from quantsage_discovery.research.planner import _read_split, _validate_request_shape
from quantsage_discovery.research.schemas import (
    canonical_json,
    scope_is_within,
    validate_study_document,
)


def require(condition: bool, message: str) -> None:
    if not condition:
        raise ValueError(message)


def read(path: Path) -> dict:
    return json.loads(path.read_text())


def digest(path: Path) -> str:
    return "sha256:" + hashlib.sha256(path.read_bytes()).hexdigest()


def checked_ref(reference: dict) -> Path:
    parsed = urlparse(reference["uri"])
    require(parsed.scheme == "file" and not parsed.netloc, "expected a local file reference")
    path = Path(unquote(parsed.path))
    require(digest(path) == reference["content_hash"], f"reference hash mismatch: {path}")
    return path


def validate_spectral_features(spec: dict, input_ids: set[str]) -> None:
    require(spec["schema_version"] == "treasury_spectral_feature_spec_v1", "unknown spectral schema")
    require(spec["status"] == "specified_not_implemented", "unsupported execution status")
    require(set(spec["native_input_item_ids"]) == input_ids, "spectral input mismatch")
    intervals = spec["sampling"]["interval_seconds"]
    require(intervals == [1, 5], "expected separate 1s and 5s sampling")
    require(spec["interpretation"]["preselected_bands"] == [], "bands must not be preselected")
    require(spec["interpretation"]["target_periods"] == [], "periods must not be preselected")
    known = set(input_ids)
    require(len(spec["series"]) == 10, "expected ten input series")
    for item in spec["series"]:
        require(item["item_id"] not in known, "duplicate series ID")
        require(set(item["input_ids"]) <= known, f"unresolved dependency: {item['item_id']}")
        require(item["sampling_interval_seconds"] in intervals, "invalid series sampling")
        require(bool(item["formula"]) and bool(item["unit"]), "missing series semantics")
        require(item["status"] == spec["status"], "series status mismatch")
        known.add(item["item_id"])
    welch = spec["estimators"]["welch"]
    require(welch["window"] == "periodic_hann" and welch["scaling"] == "density",
            "unexpected window or scaling")
    require(welch["overlap_fraction"] == 0.5 and welch["return_onesided"] is True,
            "unexpected overlap or sidedness")
    profiles = welch["profiles"]
    require(len(profiles) == 2, "expected two resolution profiles")
    require(len({p["profile_id"] for p in profiles}) == 2, "duplicate profile IDs")
    for profile in profiles:
        seconds = profile["segment_seconds"]
        require(type(seconds) is int and seconds > 0, "segment must have positive integer duration")
        require(type(profile["min_segments"]) is int and profile["min_segments"] >= 2,
                "Welch requires at least two configured segments")
        for delta in intervals:
            require(seconds % (2 * delta) == 0, "noninteger nperseg or half-overlap")
    derived = spec["derived_features"]
    require(len(derived) == len({d["item_id"] for d in derived}), "duplicate derived feature IDs")
    require({"psd_curve", "spectral_bin_share", "spectral_cumulative_share", "spectral_f50_hz",
             "spectral_f90_hz", "spectral_peak_candidates"} <= {d["item_id"] for d in derived},
            "incomplete spectral outputs")


def validate_bundle(base: Path) -> dict:
    config = read(base / "configuration.json")
    require(config["schema_version"] == "treasury_spectral_study_bundle_v1", "unknown bundle")
    for filename, expected in config["input_hashes"].items():
        require(digest(base / filename) == expected, f"configuration hash mismatch: {filename}")
    study = validate_study_document(read(base / config["study_file"]))
    feature_set = validate_feature_set_draft(read(base / config["feature_set_file"]))
    request = _validate_request_shape(read(base / config["input_request_file"]))
    split = _read_split(request["split_ref"])
    source = read(checked_ref(config["source_document_ref"]))
    manifest = read(checked_ref(source["manifest_ref"]))
    access = read(checked_ref(source["access_policy_ref"]))
    # Verify metadata bindings, not bytes of raw/normalized price artifacts.
    # Full validate_source_document intentionally hashes every price artifact, so is not called here.
    for field, reference in manifest["bindings"].items():
        require(source[field] == reference, f"source binding mismatch: {field}")
        checked_ref(reference)
    require(manifest["source_id"] == source["source_id"], "source identity mismatch")
    require(manifest["version"] == source["version"], "source version mismatch")
    identity = "sha256:" + hashlib.sha256(
        canonical_json(manifest["data_artifacts"]).encode("utf-8")
    ).hexdigest()
    require(identity == source["content_hash"] == manifest["content_hash"], "data identity mismatch")
    require(request["split_ref"] in access["split_refs"], "new split is not source-authorized")
    source_ref = f"{source['source_id']}@{source['version']}"
    require(study["source_refs"] == request["source_refs"] == [source_ref], "source ref mismatch")
    require(config["study_id"] == study["study_id"] == request["study_id"], "study mismatch")
    fs_ref = f"{feature_set['feature_set_id']}@{feature_set['version']}"
    require(request["feature_set_ref"] == study["default_feature_set_ref"] == fs_ref,
            "FeatureSet ref mismatch")
    require(request["allowed_steps"] == [3], "input request must not pretend to compute PSD")
    require(split["allowed_stages"] == study["limits"]["allowed_steps"] == [3, 5],
            "stage boundaries mismatch")
    require(split["fitting_allowed"] is False, "exploration must not enable fitting")
    require(scope_is_within(request["scope"], study["default_scope"]), "request exceeds study")
    require(any(scope_is_within(request["scope"], s) for s in split["read_ranges"]),
            "request exceeds split")
    require(set(request["scope"]["instruments"]) <= set(source["instruments"]),
            "unknown source instrument")
    templates = {f"{t['template_id']}@{t['version']}" for t in primitive_template_documents()}
    ids = {item["item_id"] for item in feature_set["items"]}
    require(set(request["selected_item_ids"]) == ids, "input selection mismatch")
    for item in feature_set["items"]:
        require(item["recipe"]["step"] == 3, "native FeatureSet must only contain primitive inputs")
        require(item["recipe"]["template_ref"] in templates, "unknown native template")
    spec = read(base / config["spectral_features_file"])
    require(spec["native_feature_set_ref"] == fs_ref, "spectral spec FeatureSet mismatch")
    validate_spectral_features(spec, ids)
    guide = study["evaluation_guide"]
    require(checked_ref(guide["spectral_feature_spec"]) == (base / "features.json").resolve(),
            "study does not reference these spectral features")
    require(guide["split_ref"] == request["split_ref"], "study split mismatch")
    require(guide["source_scope_authority"] == config["source_document_ref"], "study source mismatch")
    require(config["execution"]["computation_executed"] is False, "configuration status mismatch")
    require(config["execution"]["full_spectral_execution_supported"] is False,
            "full spectral executor is not installed by this bundle")
    return {
        "schema_version": "treasury_spectral_configuration_verification_v1",
        "checked_at": datetime.now(UTC).isoformat(),
        "status": "VALID_CONFIGURATION", "study_id": study["study_id"],
        "configuration_hash": digest(base / "configuration.json"),
        "native_input_count": len(ids), "spectral_series_count": len(spec["series"]),
        "welch_profile_count": len(spec["estimators"]["welch"]["profiles"]),
        "instruments": len(request["scope"]["instruments"]),
        "declared_instrument_date_partitions": len(source["coverage"]["partitions"]),
        "checks": ["native_study_schema", "native_feature_set_schema", "native_request_schema",
                   "native_split_policy", "native_primitive_template_existence", "configuration_hashes",
                   "source_metadata_bindings_and_artifact_identity", "split_access_binding",
                   "scope_consistency", "spectral_dependencies_and_parameters"],
        "not_performed": ["full_source_validation_and_price_artifact_hash_scan",
                          "price_data_quality_or_coverage_scan", "registry_registration",
                          "execution_planning", "run_submission", "numerical_psd_computation"],
        "registered": False, "computation_executed": False,
        "command": "python scripts/validate_treasury_spectral_study.py --write-report",
    }


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--config-dir", type=Path,
                        default=ROOT / "configs/research/treasury_2025_q1_spectral")
    parser.add_argument("--write-report", action="store_true")
    args = parser.parse_args()
    base = args.config_dir.resolve()
    report = validate_bundle(base)
    if args.write_report:
        (base / "verification.json").write_text(json.dumps(report, ensure_ascii=False, indent=2) + "\n")
    print(json.dumps(report, ensure_ascii=False, indent=2))


if __name__ == "__main__":
    main()
