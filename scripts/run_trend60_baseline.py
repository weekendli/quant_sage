"""Execute the configured Step 03–05 -> Step 07 baseline in an isolated registry."""

from __future__ import annotations

import argparse
import hashlib
import json
from pathlib import Path

import yaml

from quantsage_discovery.core.registry import Registry
from quantsage_discovery.research import business_windows, l2_primitives, statistical_windows
from quantsage_discovery.research.detectors.regime_runtime import run_regime_detector
from quantsage_discovery.research.detectors.regimes import resolve_regime_config
from quantsage_discovery.research.errors import UnknownReferenceError
from quantsage_discovery.research.feature_schemas import validate_feature_set_draft
from quantsage_discovery.research.schemas import (
    validate_source_document,
    validate_study_document,
)
from quantsage_discovery.research.service import ResearchService


def read_json(path: Path) -> dict:
    return json.loads(path.read_text())


def write_json(path: Path, document: dict) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    payload = json.dumps(document, ensure_ascii=False, indent=2) + "\n"
    if path.exists() and path.read_text() == payload:
        return
    temporary = path.with_suffix(path.suffix + ".tmp")
    temporary.write_text(payload)
    temporary.replace(path)


def validate_bundle(config_path: Path) -> tuple[dict, Path]:
    config_path = config_path.resolve()
    config = yaml.safe_load(config_path.read_text())
    if config.get("schema_version") != "trend60_baseline_pipeline_v1":
        raise ValueError("unsupported pipeline schema")
    base = config_path.parent
    for filename, expected in config["input_hashes"].items():
        actual = "sha256:" + hashlib.sha256((base / filename).read_bytes()).hexdigest()
        if actual != expected:
            raise ValueError(f"configuration hash changed: {filename}")
    validate_source_document(read_json(base / config["source_file"]))
    validate_study_document(read_json(base / config["study_file"]))
    feature_set = validate_feature_set_draft(read_json(base / config["feature_set_file"]))
    ids = {item["item_id"] for item in feature_set["items"]}
    observed = {item["item_id"] for item in config["regime_parameters"]["features"]}
    if not observed <= ids:
        raise ValueError("regime selects unknown item")
    requests = [read_json(base / name) for name in config["request_files"]]
    if len(requests) != 16:
        raise ValueError("expected sixteen actual-contract requests")
    for request in requests:
        if len(request["scope"]["instruments"]) != 1:
            raise ValueError("each model/run must select one actual instrument")
        if request["feature_set_ref"] != config["feature_set_ref"]:
            raise ValueError("request FeatureSet mismatch")
        if not set(request["selected_item_ids"]) <= ids:
            raise ValueError("request selects unknown item")
        if not observed <= set(request["selected_item_ids"]):
            raise ValueError("request does not select every regime observation")
        # IDs do not exist before execution. Validate shape with a clearly local sentinel;
        # this value is never saved in a runnable detector configuration.
        resolve_regime_config({"regime_engine": {
            **config["regime_parameters"],
            "feature_set_ref": config["feature_set_ref"],
            "step05_run_refs": ["validation_only_not_an_upstream_run"],
            "split_ref": config["split_ref"],
            "scope": request["scope"],
        }})
    return config, base


def install_catalog(service: ResearchService) -> None:
    resources = [
        (service.get_provider, service.register_provider, "provider_id", [
            l2_primitives.provider_document(), business_windows.provider_document(),
            statistical_windows.provider_document(),
        ]),
        (service.get_template, service.register_template, "template_id", [
            *l2_primitives.primitive_template_documents(),
            *business_windows.business_template_documents(),
            statistical_windows.statistical_template_document(),
        ]),
        (service.get_metric, service.register_metric, "metric_id",
         statistical_windows.metric_documents()),
        (service.get_metric_set, service.register_metric_set, "metric_set_id", [
            statistical_windows.metric_set_document(),
            *statistical_windows.shape_metric_set_documents(),
        ]),
    ]
    for get, register, key, documents in resources:
        for document in documents:
            ref = f"{document[key]}@{document['version']}"
            try:
                existing = get(ref)
            except UnknownReferenceError:
                register(document)
                continue
            # Compare every explicitly declared field; persisted audit fields may be additive.
            for field, expected in document.items():
                if existing.get(field) != expected:
                    raise ValueError(f"installed catalog differs at {ref}.{field}")


def prepare(service: ResearchService, config: dict, base: Path) -> dict:
    install_catalog(service)
    source = read_json(base / config["source_file"])
    try:
        existing_source = service.get_source(f"{source['source_id']}@{source['version']}")
    except UnknownReferenceError:
        service.register_source(source)
    else:
        if existing_source["manifest_ref"] != source["manifest_ref"]:
            raise ValueError("frozen source manifest changed; use a new source version")
    document = read_json(base / config["feature_set_file"])
    try:
        feature_set = service.get_feature_set(config["feature_set_ref"])
    except UnknownReferenceError:
        feature_set = service.save_feature_set(document)
    normalized = validate_feature_set_draft(document)
    if feature_set["items"] != normalized["items"]:
        raise ValueError("frozen FeatureSet recipes changed; use a new version")
    if feature_set["status"] != "frozen":
        feature_set = service.freeze_feature_set(
            config["feature_set_ref"], expected_revision=feature_set["draft_revision"]
        )
    try:
        study = service.get_study(config["study_id"])
    except UnknownReferenceError:
        study = service.create_study(read_json(base / config["study_file"]))
    if study["revision"] != 1:
        raise ValueError("Study revision changed; generate a new frozen bundle")
    return feature_set


def run(config_path: Path, action: str, workspace: Path | None,
        instruments: list[str] | None) -> dict:
    config, base = validate_bundle(config_path)
    if action == "validate":
        return {"status": "VALID", "request_count": 16, "computation_executed": False}
    root = workspace.resolve() if workspace else Path(config["workspace"]).resolve()
    database = root / "registry.duckdb"
    main_database = (
        Path(__file__).resolve().parents[1] / "artifacts/research/registry.duckdb"
    ).resolve()
    if database.resolve() == main_database:
        raise ValueError("use an isolated workspace, never the live research registry")
    root.mkdir(parents=True, exist_ok=True)
    registry = Registry(database)
    try:
        service = ResearchService(registry)
        feature_set = prepare(service, config, base)
        selection = set(instruments or [])
        requests = [read_json(base / name) for name in config["request_files"]]
        known = {r["scope"]["instruments"][0] for r in requests}
        if selection - known:
            raise ValueError(f"unknown instruments: {sorted(selection - known)}")
        receipt = {"database": str(database), "feature_set_ref": config["feature_set_ref"],
                   "feature_set_hash": feature_set["config_hash"], "action": action, "items": []}
        for request in requests:
            instrument = request["scope"]["instruments"][0]
            if selection and instrument not in selection:
                continue
            plan = service.plan_run(request)
            if plan["status"] != "READY":
                raise ValueError(f"{instrument}: plan is not READY: {plan['summary']}")
            item = {"instrument": instrument, "plan_hash": plan["plan_hash"],
                    "plan_summary": plan["summary"]}
            receipt["items"].append(item)
            if action == "prepare":
                continue
            submitted = service.submit_run(
                request,
                request_key=f"{config['study_id']}:{instrument}:features:v1",
                expected_plan_hash=plan["plan_hash"],
            )
            run_id = submitted["run_id"]
            item["feature_run_id"] = run_id
            status = service.get_run(run_id)["status"]
            if action in {"features", "all"} and status != "COMPLETE":
                if status in {"FAILED", "PARTIAL"}:
                    service.resume_run(run_id)
                else:
                    service.execute_run(run_id)
                status = service.get_run(run_id)["status"]
            item["feature_status"] = status
            write_json(root / f"receipt.{action}.json", receipt)
            if action in {"features", "all"} and status != "COMPLETE":
                raise ValueError(f"{instrument}: feature execution ended with {status}")
            if action in {"regimes", "all"}:
                if status != "COMPLETE":
                    raise ValueError(f"{instrument}: upstream run must be COMPLETE, found {status}")
                document = {"regime_engine": {
                    **config["regime_parameters"],
                    "feature_set_ref": config["feature_set_ref"],
                    "step05_run_refs": [run_id],
                    "split_ref": config["split_ref"],
                    "scope": request["scope"],
                }}
                resolve_regime_config(document)
                write_json(root / "resolved" / f"regime.{instrument}.json", document)
                result = run_regime_detector(registry, document)
                item["regime_run_id"] = result["run_id"]
                item["regime_status"] = result["status"]
                write_json(root / "resolved" / f"regime_result.{instrument}.json", result)
        write_json(root / f"receipt.{action}.json", receipt)
        return receipt
    finally:
        registry.close()


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--config", required=True, type=Path)
    parser.add_argument("--action", choices=["validate", "prepare", "features", "regimes", "all"],
                        default="validate")
    parser.add_argument("--workspace", type=Path)
    parser.add_argument("--instrument", action="append")
    args = parser.parse_args()
    print(json.dumps(run(args.config, args.action, args.workspace, args.instrument),
                     ensure_ascii=False, indent=2))


if __name__ == "__main__":
    main()
