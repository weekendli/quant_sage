"""Orchestration checks; fake services do not claim scientific computation."""

import json
from pathlib import Path

import pytest
import yaml

from scripts import run_trend60_baseline as pipeline

CONFIG = (Path(__file__).resolve().parents[1]
          / "configs/research/treasury_2025_q1/trend60_baseline/pipeline.yaml")


def setup_pipeline(monkeypatch, *, fail=False):
    config = yaml.safe_load(CONFIG.read_text())
    config["request_files"] = ["requests/T2506.json"]
    events = []

    class FakeRegistry:
        def __init__(self, path):
            self.path = path

        def close(self):
            events.append("closed")

    class FakeService:
        def __init__(self, registry):
            self.status = "NOT_STARTED"

        def plan_run(self, request):
            return {"status": "READY", "plan_hash": "test_plan", "summary": {}}

        def submit_run(self, request, **kwargs):
            events.append("submitted")
            return {"run_id": "test_completed_feature_run"}

        def get_run(self, run_id):
            return {"status": self.status}

        def execute_run(self, run_id):
            events.append("features")
            self.status = "FAILED" if fail else "COMPLETE"

    def detector(registry, document):
        c = document["regime_engine"]
        assert c["step05_run_refs"] == ["test_completed_feature_run"]
        assert c["scope"]["instruments"] == ["T2506"]
        events.append("regime")
        return {"run_id": "test_regime_run", "status": "COMPLETE"}

    monkeypatch.setattr(pipeline, "validate_bundle", lambda path: (config, CONFIG.parent))
    monkeypatch.setattr(pipeline, "Registry", FakeRegistry)
    monkeypatch.setattr(pipeline, "ResearchService", FakeService)
    monkeypatch.setattr(pipeline, "prepare", lambda *args: {"config_hash": "test_hash"})
    monkeypatch.setattr(pipeline, "run_regime_detector", detector)
    return events


def test_prepare_does_not_submit_or_compute(monkeypatch, tmp_path):
    events = setup_pipeline(monkeypatch)
    receipt = pipeline.run(CONFIG, "prepare", tmp_path, None)
    assert events == ["closed"]
    assert "feature_run_id" not in receipt["items"][0]


def test_all_binds_actual_returned_feature_run(monkeypatch, tmp_path):
    events = setup_pipeline(monkeypatch)
    pipeline.run(CONFIG, "all", tmp_path, None)
    assert events == ["submitted", "features", "regime", "closed"]
    document = json.loads((tmp_path / "resolved/regime.T2506.json").read_text())
    assert document["regime_engine"]["step05_run_refs"] == ["test_completed_feature_run"]


def test_failed_features_never_dispatch_regime(monkeypatch, tmp_path):
    events = setup_pipeline(monkeypatch, fail=True)
    with pytest.raises(ValueError, match="ended with FAILED"):
        pipeline.run(CONFIG, "all", tmp_path, None)
    assert "regime" not in events
    assert events[-1] == "closed"
    receipt = json.loads((tmp_path / "receipt.all.json").read_text())
    assert receipt["items"][0]["feature_status"] == "FAILED"


def test_changed_input_hash_rejected_before_registration(tmp_path):
    (tmp_path / "input.json").write_text('{"changed":true}')
    (tmp_path / "pipeline.yaml").write_text(yaml.safe_dump({
        "schema_version": "trend60_baseline_pipeline_v1",
        "input_hashes": {"input.json": "sha256:" + "0" * 64},
    }))
    with pytest.raises(ValueError, match="configuration hash changed"):
        pipeline.validate_bundle(tmp_path / "pipeline.yaml")


def test_catalog_install_is_repeatable_in_real_registry(tmp_path):
    registry = pipeline.Registry(tmp_path / "registry.duckdb")
    try:
        service = pipeline.ResearchService(registry)
        pipeline.install_catalog(service)
        pipeline.install_catalog(service)
        assert service.get_template("business_mid_move_ticks@3.0.0")["status"] == "ready"
        assert service.get_metric("stat.positive_ratio@3.0.0")["status"] == "ready"
    finally:
        registry.close()
