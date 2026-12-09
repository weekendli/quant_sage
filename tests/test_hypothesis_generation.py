"""Step 09 acceptance tests over serialized Phenomenon Cards."""

from __future__ import annotations

import hashlib
import json
from copy import deepcopy
from datetime import UTC, datetime, timedelta
from pathlib import Path

import pyarrow.parquet as pq
import pytest

from quantsage_discovery.core.artifacts import artifact_path
from quantsage_discovery.research.hypotheses import (
    GENERATOR_IDS,
    HypothesisConfigError,
    HypothesisDependencyError,
    generate_hypotheses,
    load_phenomenon_source,
    resolve_hypothesis_config,
    write_hypothesis_bundle,
)
from quantsage_discovery.research.hypothesis_schemas import (
    HYPOTHESIS_EVIDENCE_SCHEMA,
    HYPOTHESIS_PROPOSAL_LOG_SCHEMA,
)

START = datetime(2025, 1, 2, 1, 30, tzinfo=UTC)
SPLIT_ID = "hypothesis_fixture_split"


def _hash(path: Path) -> str:
    return "sha256:" + hashlib.sha256(path.read_bytes()).hexdigest()


def _write_split(workspace: Path) -> dict:
    path = workspace / "split.json"
    document = {
        "schema_version": "split_manifest_v1",
        "split_id": SPLIT_ID,
        "read_ranges": [{
            "instruments": ["T2503"],
            "start": START.isoformat(),
            "end": (START + timedelta(days=7)).isoformat(),
        }],
    }
    path.write_text(
        json.dumps(document, sort_keys=True, separators=(",", ":")) + "\n",
        encoding="utf-8",
    )
    return {
        "uri": path.resolve().as_uri(),
        "content_hash": _hash(path),
        "split_id": SPLIT_ID,
    }


def _cards() -> list[dict]:
    quality = [
        "availability_unverified",
        "event_time_assumed_replay",
    ]
    return [
        {
            "schema_version": "phenomenon_card_v1",
            "phenomenon_id": "P-tail",
            "kind": "tail_anomaly",
            "statement": "depth reaches a tail",
            "observables": ["depth_level_now"],
            "when": {
                "start": time_text(START),
                "end": time_text(START + timedelta(seconds=20)),
            },
            "where": {
                "instrument_id": "T2503",
                "trade_date": "2025-01-02",
                "session_id": "CN_STOCK:2025-01-02:continuous_morning",
            },
            "provenance": {
                "feature_refs": ["feature:depth_level_now@1"],
                "event_refs": [],
                "regime_refs": [],
            },
            "score": {"value": 5},
            "status": "observed_unverified",
            "quality_flags": quality,
        },
        {
            "schema_version": "phenomenon_card_v1",
            "phenomenon_id": "P-conditional",
            "kind": "conditional_contrast",
            "statement": "activity changes the spread relation",
            "observables": ["activity_structure", "spread_now"],
            "when": {
                "start": time_text(START + timedelta(seconds=30)),
                "end": time_text(START + timedelta(seconds=90)),
            },
            "where": {
                "instrument_id": "T2503",
                "trade_date": "2025-01-02",
                "session_id": "CN_STOCK:2025-01-02:continuous_morning",
            },
            "provenance": {
                "feature_refs": ["feature:spread_now@1"],
                "event_refs": [],
                "regime_refs": ["regime:activity_structure@1"],
            },
            "score": {"value": 4},
            "status": "observed_unverified",
            "quality_flags": quality,
        },
        {
            "schema_version": "phenomenon_card_v1",
            "phenomenon_id": "P-residual",
            "kind": "residual_structure",
            "statement": "price residual has structure",
            "observables": ["price_move_fast"],
            "when": {
                "start": time_text(START + timedelta(seconds=100)),
                "end": time_text(START + timedelta(seconds=180)),
            },
            "where": {
                "instrument_id": "T2503",
                "trade_date": "2025-01-02",
                "session_id": "CN_STOCK:2025-01-02:continuous_morning",
            },
            "provenance": {
                "feature_refs": ["feature:price_move_fast@1"],
                "event_refs": [],
                "regime_refs": [],
            },
            "score": {"value": 3},
            "status": "observed_unverified",
            "quality_flags": quality,
        },
    ]


def time_text(value: datetime) -> str:
    return value.isoformat(timespec="microseconds")


def _write_phenomenon_registry(
    workspace: Path,
    cards: list[dict],
) -> dict:
    workspace.mkdir(parents=True, exist_ok=True)
    payload = workspace / "phenomena.json"
    document = {
        "schema_version": "phenomenon_registry_v1",
        "split_id": SPLIT_ID,
        "scope": {
            "instruments": ["T2503"],
            "start": START.isoformat(),
            "end": (START + timedelta(days=7)).isoformat(),
        },
        "cards": cards,
        "run_identity_hash": "sha256:" + "1" * 64,
    }
    payload.write_text(
        json.dumps(document, sort_keys=True, separators=(",", ":")) + "\n",
        encoding="utf-8",
    )
    content_hash = _hash(payload)
    manifest_path = workspace / "phenomena.manifest.json"
    artifact_id = "art_" + content_hash.removeprefix("sha256:")
    manifest = {
        "artifact_id": artifact_id,
        "artifact_type": "phenomenon_registry",
        "schema_version": "phenomenon_registry_v1",
        "uri": payload.resolve().as_uri(),
        "content_hash": content_hash,
        "manifest_uri": manifest_path.resolve().as_uri(),
        "run_id": "run_phenomenon_fixture",
        "stage_run_id": "stage_phenomenon_fixture",
        "stage_name": "phenomenon_discovery",
        "stage_version": "phenomenon_discovery_v1",
        "cache_key": content_hash,
        "config_hash": content_hash,
        "code_revision": "fixture",
        "input_artifact_ids": [],
        "data_snapshot_id": "snapshot_fixture",
        "split_id": SPLIT_ID,
        "partition_keys": {"instruments": "T2503"},
        "time_min": START.isoformat(),
        "time_max": (START + timedelta(days=1)).isoformat(),
        "row_count": len(cards),
        "quality_flags": [
            "availability_unverified",
            "event_time_assumed_replay",
        ],
        "created_at": time_text(START + timedelta(minutes=5)),
    }
    manifest_path.write_text(
        json.dumps(manifest, sort_keys=True, separators=(",", ":")) + "\n",
        encoding="utf-8",
    )
    return {
        "artifact_id": artifact_id,
        "artifact_type": "phenomenon_registry",
        "schema_version": "phenomenon_registry_v1",
        "uri": payload.resolve().as_uri(),
        "content_hash": content_hash,
        "manifest_uri": manifest_path.resolve().as_uri(),
        "run_id": manifest["run_id"],
        "stage_run_id": manifest["stage_run_id"],
        "stage_name": manifest["stage_name"],
        "stage_version": manifest["stage_version"],
        "cache_key": content_hash,
        "row_count": len(cards),
        "time_min": manifest["time_min"],
        "time_max": manifest["time_max"],
    }


def _config(
    workspace: Path,
    registry_ref: dict,
    *,
    max_hypotheses: int = 128,
    max_candidates_per_phenomenon: int = 8,
) -> dict:
    return {
        "hypothesis_generation": {
            "schema_version": "hypothesis_generation_v1",
            "enabled": True,
            "phenomenon_registry_ref": registry_ref,
            "split_ref": _write_split(workspace),
            "discovery_dataset_id": "t2503-2025-01-02-morning-v1",
            "search_family_id": "hypothesis-fixture-family-v1",
            "data_dictionary": {
                "observables": [
                    {
                        "observable_id": "depth_level_now",
                        "role": "feature",
                        "ref": "feature:depth_level_now@1",
                    },
                    {
                        "observable_id": "price_move_fast",
                        "role": "feature",
                        "ref": "feature:price_move_fast@1",
                    },
                    {
                        "observable_id": "spread_now",
                        "role": "feature",
                        "ref": "feature:spread_now@1",
                    },
                    {
                        "observable_id": "activity_structure",
                        "role": "regime",
                        "ref": "regime:activity_structure@1",
                    },
                ],
                "outcomes": [{
                    "outcome_id": "mid_return_bundle",
                    "target_ref": "feature:mid_return_horizons@1",
                    "horizons": ["1m", "5m", "30m"],
                    "direction": "two_sided",
                    "generator_ids": list(GENERATOR_IDS),
                }],
                "controls": [
                    {
                        "control_id": "session_bucket",
                        "ref": "control:session_bucket@1",
                    },
                    {
                        "control_id": "recent_volatility",
                        "ref": "control:recent_volatility@1",
                    },
                ],
            },
            "generators": list(GENERATOR_IDS),
            "resource_budget": {
                "max_candidates_per_phenomenon": max_candidates_per_phenomenon,
                "max_total_candidates": 512,
                "max_hypotheses": max_hypotheses,
            },
            "minimum_sample_size": 20,
            "seed": 42,
            "proposed_at": time_text(START + timedelta(minutes=10)),
            "availability_mode": "research_only",
            "missing_dependencies": "error",
        }
    }


def _fixture(workspace: Path) -> tuple[dict, dict]:
    registry = _write_phenomenon_registry(
        workspace / "input",
        _cards(),
    )
    return _config(workspace, registry), registry


def _all_keys(value) -> set[str]:
    keys: set[str] = set()
    if isinstance(value, dict):
        keys.update(str(key) for key in value)
        for child in value.values():
            keys.update(_all_keys(child))
    elif isinstance(value, list):
        for child in value:
            keys.update(_all_keys(child))
    return keys


def test_all_six_generators_emit_falsifiable_structured_cards(tmp_path) -> None:
    config, _ = _fixture(tmp_path)
    resolved = resolve_hypothesis_config(config)
    generated = generate_hypotheses(
        resolved,
        _cards(),
        source_quality_flags=(
            "availability_unverified",
            "event_time_assumed_replay",
        ),
        proposed_at=START + timedelta(minutes=10),
    )
    assert {card["generator"] for card in generated.cards} == set(GENERATOR_IDS)
    assert len(generated.cards) >= len(GENERATOR_IDS)
    for card in generated.cards:
        assert card["status"] == "proposed"
        assert card["mechanism_speculative"] is True
        assert len(card["competing_explanations"]) >= 2
        assert card["controls"]
        assert len(card["falsifiers"]) >= 2
        assert card["outcome"]["direction"] == "two_sided"
        assert card["outcome"]["horizons"] == [
            "60000000000ns",
            "300000000000ns",
            "1800000000000ns",
        ]
        assert card["search"]["registered_before_test"] is True
        assert card["provenance"]["llm_used"] is False
        assert "availability_unverified" in card["quality_flags"]
    assert all(
        row["hypothesis_id"] in {
            card["hypothesis_id"] for card in generated.cards
        }
        for row in generated.evidence_rows
    )
    assert len(generated.proposal_log) > len(generated.cards)
    assert generated.quality["search_policy"]["future_outcomes_used"] is False


def test_hypothesis_cards_contain_no_empirical_result_claims(tmp_path) -> None:
    config, _ = _fixture(tmp_path)
    generated = generate_hypotheses(
        resolve_hypothesis_config(config), _cards(),
    )
    for card in generated.cards:
        keys = _all_keys(card)
        assert not keys & {"p_value", "sharpe", "sharpe_ratio", "significance"}


def test_seed_and_registry_snapshot_reproduce_identical_identities(tmp_path) -> None:
    config, _ = _fixture(tmp_path)
    resolved = resolve_hypothesis_config(config)
    first = generate_hypotheses(resolved, _cards())
    second = generate_hypotheses(resolved, _cards())
    assert [card["hypothesis_id"] for card in first.cards] == [
        card["hypothesis_id"] for card in second.cards
    ]
    assert first.proposal_log == second.proposal_log


def test_future_label_fields_are_ignored_by_hypothesis_identity(tmp_path) -> None:
    config, _ = _fixture(tmp_path)
    resolved = resolve_hypothesis_config(config)
    base = generate_hypotheses(resolved, _cards())
    cards = _cards()
    cards[0]["future_mid_return_5m"] = 999.0
    cards[0]["holdout_score"] = 0.99
    changed = generate_hypotheses(resolved, cards)
    assert [card["hypothesis_id"] for card in changed.cards] == [
        card["hypothesis_id"] for card in base.cards
    ]


def test_unknown_observable_and_non_two_sided_outcome_are_rejected(tmp_path) -> None:
    config, registry_ref = _fixture(tmp_path)
    cards = _cards()
    cards[0]["observables"] = ["unknown_feature"]
    changed_ref = _write_phenomenon_registry(tmp_path / "input", cards)
    config["hypothesis_generation"]["phenomenon_registry_ref"] = changed_ref
    with pytest.raises(HypothesisDependencyError, match="unknown observable"):
        load_phenomenon_source(resolve_hypothesis_config(config))
    bad = deepcopy(config)
    bad["hypothesis_generation"]["data_dictionary"]["outcomes"][0][
        "direction"
    ] = "higher"
    with pytest.raises(HypothesisConfigError, match="two_sided"):
        resolve_hypothesis_config(bad)
    assert registry_ref["artifact_type"] == "phenomenon_registry"


def test_tampered_phenomenon_artifact_fails_before_generation(tmp_path) -> None:
    config, registry_ref = _fixture(tmp_path)
    artifact_path(registry_ref["uri"]).write_text("{}\n", encoding="utf-8")
    with pytest.raises(HypothesisDependencyError, match="content hash changed"):
        load_phenomenon_source(resolve_hypothesis_config(config))


def test_generative_budget_is_deterministic_and_logged(tmp_path) -> None:
    registry = _write_phenomenon_registry(tmp_path / "input", _cards())
    config = _config(
        tmp_path,
        registry,
        max_hypotheses=1,
        max_candidates_per_phenomenon=2,
    )
    generated = generate_hypotheses(
        resolve_hypothesis_config(config),
        _cards(),
    )
    assert len(generated.cards) == 1
    statuses = {row["status"] for row in generated.proposal_log}
    assert "SKIPPED" in statuses
    assert any(
        row["reason_code"] in {
            "PHENOMENON_BUDGET_EXCEEDED",
            "HYPOTHESIS_BUDGET_EXCEEDED",
        }
        for row in generated.proposal_log
    )


def test_empty_registry_publishes_schema_complete_empty_bundle(tmp_path) -> None:
    registry = _write_phenomenon_registry(tmp_path / "input", [])
    config = _config(tmp_path, registry)
    result = write_hypothesis_bundle(config, root=tmp_path / "output")
    assert result["status"] == "COMPLETE"
    assert result["quality"]["reason"] == "NO_HYPOTHESIS_GENERATED"
    assert result["registry"]["cards"] == []
    evidence = pq.read_table(artifact_path(result["artifacts"]["evidence"]["uri"]))
    proposals = pq.read_table(
        artifact_path(result["artifacts"]["proposal_log"]["uri"])
    )
    assert evidence.schema.equals(
        HYPOTHESIS_EVIDENCE_SCHEMA, check_metadata=False,
    )
    assert proposals.schema.equals(
        HYPOTHESIS_PROPOSAL_LOG_SCHEMA, check_metadata=False,
    )
    assert evidence.num_rows == proposals.num_rows == 0


def test_bundle_is_idempotent_and_cached(tmp_path) -> None:
    config, _ = _fixture(tmp_path)
    first = write_hypothesis_bundle(config, root=tmp_path / "output")
    second = write_hypothesis_bundle(config, root=tmp_path / "output")
    assert first["run_id"] == second["run_id"]
    assert second["cached"] is True
    assert first["artifacts"] == second["artifacts"]
    evidence = pq.read_table(artifact_path(first["artifacts"]["evidence"]["uri"]))
    proposals = pq.read_table(
        artifact_path(first["artifacts"]["proposal_log"]["uri"])
    )
    assert evidence.num_rows > 0
    assert proposals.num_rows > len(first["registry"]["cards"])
    assert evidence.schema.equals(
        HYPOTHESIS_EVIDENCE_SCHEMA, check_metadata=False,
    )
    assert proposals.schema.equals(
        HYPOTHESIS_PROPOSAL_LOG_SCHEMA, check_metadata=False,
    )


def test_fault_before_manifest_leaves_no_complete_bundle(tmp_path) -> None:
    config, _ = _fixture(tmp_path)

    def fail(label, _details):
        if label == "after_core_outputs":
            raise RuntimeError("simulated manifest failure")

    with pytest.raises(RuntimeError, match="simulated manifest failure"):
        write_hypothesis_bundle(
            config,
            root=tmp_path / "output",
            fault_hook=fail,
        )
    recovered = write_hypothesis_bundle(config, root=tmp_path / "output")
    assert recovered["status"] == "COMPLETE"
    assert recovered.get("cached") is not True
    manifest = artifact_path(recovered["artifacts"]["manifest"]["uri"])
    assert manifest.is_file()
    assert recovered["quality"]["counts"]["hypotheses"] >= 6
