"""Generate per-contract-lifecycle Event Run requests from Q1 event profiles."""

from __future__ import annotations

import hashlib
import json
from pathlib import Path
from typing import Any

import yaml

from quantsage_discovery.research.detectors.events import (
    event_config_hash,
    resolve_event_config,
)

ROOT = Path(__file__).resolve().parents[1]
EVENTS = ROOT / "configs/research/treasury_2025_q1/events"
OUTPUT = EVENTS / "runs/q1_events_20261113"
SPLIT_REF = {
    "uri": "file:///data/src/quant_sage/configs/research/treasury_2025_q1/split_all.json",
    "content_hash": "sha256:18e899dcb2d986a73c8ad2217ebec22a231759403bdd60dd4a0af73064aba2b3",
    "split_id": "treasury_2025_q1_research_v1",
}
SOURCE_REFS = ["cffex_treasury_l2_2025_q1@1"]

PROFILES = [
    ("core_1s", EVENTS / "core_1s.yaml"),
    ("flow_1s", EVENTS / "flow_1s.yaml"),
    ("statistics_5s", EVENTS / "statistics_5s.yaml"),
    ("structure_30s", EVENTS / "structure_30s.yaml"),
    ("holding_1h_context_10s", EVENTS / "holding_1h/context_10s.yaml"),
    ("holding_1h_statistics_30s", EVENTS / "holding_1h/statistics_30s.yaml"),
    ("holding_multiday_entry_1m", EVENTS / "holding_multiday/entry_1m.yaml"),
    ("holding_multiday_risk_10s", EVENTS / "holding_multiday/risk_10s.yaml"),
]

COHORTS = {
    "full_2506_2509": [
        "run_945f47c2594e46be9093a79457b7a495",
        "run_b7d8694030f64651b43ba1d3eae0e85b",
        "run_e6113a0627344daa899c14527c71d729",
        "run_c3875a754d88442fae53afcbe4165e0d",
    ],
    "t_tl_2503": [
        "run_bfdc7761e66c46c7aeed22b68c5a5fc0",
        "run_88733f15a4b6490f9f5f0ffae74a066e",
    ],
    "tf_ts_2503": [
        "run_2809683e91ca4c05aaff78d3633f2d69",
        "run_a75de22d95c54bd2927f1cf64e1fda27",
    ],
    "q1_2512": [
        "run_1e79f059d5744a9e86ba35cb74891319",
        "run_69afff6b2bf348f7b673aedfbc25dd8c",
        "run_3f26f4e836fc4108b196d2ca879f50d2",
        "run_a4194bc65d8d47ff94ab3c7fb0de417a",
    ],
}


def _hash(path: Path) -> str:
    return "sha256:" + hashlib.sha256(path.read_bytes()).hexdigest()


def _load_runs() -> dict[str, dict[str, Any]]:
    manifest = json.loads((EVENTS / "manifest.json").read_text(encoding="utf-8"))
    return {run["run_id"]: run for run in manifest["runs"]}


def _cohort_scope(
    cohort: str,
    run_ids: list[str],
    runs: dict[str, dict[str, Any]],
) -> dict[str, Any]:
    scopes = [runs[run_id]["scope"] for run_id in run_ids]
    starts = {scope["start"] for scope in scopes}
    ends = {scope["end"] for scope in scopes}
    session_sets = {tuple(scope["session_filter"]) for scope in scopes}
    if len(starts) != 1 or len(ends) != 1 or len(session_sets) != 1:
        raise ValueError(f"{cohort}: input Run scopes are not lifecycle-identical")
    return {
        "instruments": sorted(
            instrument
            for scope in scopes
            for instrument in scope["instruments"]
        ),
        "start": starts.pop(),
        "end": ends.pop(),
        "session_filter": list(session_sets.pop()),
    }


def _relative(path: Path) -> str:
    return path.relative_to(ROOT).as_posix()


def main() -> None:
    OUTPUT.mkdir(parents=True, exist_ok=True)
    runs = _load_runs()
    batch: list[dict[str, Any]] = []

    for cohort, run_ids in COHORTS.items():
        scope = _cohort_scope(cohort, run_ids, runs)
        for profile, source_config in PROFILES:
            raw = yaml.safe_load(source_config.read_text(encoding="utf-8"))
            event_engine = dict(raw["event_engine"])
            event_engine["input_run_refs"] = list(run_ids)
            event_engine["scope"] = {
                "instruments": list(scope["instruments"]),
                "start": scope["start"],
                "end": scope["end"],
                "session_filter": list(scope["session_filter"]),
            }
            document = {"event_engine": event_engine}
            resolved = resolve_event_config(document)
            config_dir = OUTPUT / profile
            config_dir.mkdir(parents=True, exist_ok=True)
            config_path = config_dir / f"{cohort}.yaml"
            config_path.write_text(
                yaml.safe_dump(document, sort_keys=False, allow_unicode=True),
                encoding="utf-8",
            )
            config_file_hash = _hash(config_path)
            request_key = f"q1-20261113-{profile}-{cohort}-v1"
            request = {
                "schema_version": "event_run_request_v1",
                "config_ref": {
                    "uri": config_path.as_uri(),
                    "content_hash": config_file_hash,
                },
                "request_key": request_key,
                "created_by": {"kind": "agent", "id": "codex-q1-event-batch"},
                "execution_context": {
                    "source_refs": SOURCE_REFS,
                    "split_ref": SPLIT_REF,
                    "scope": event_engine["scope"],
                    "authorization_note": (
                        "User requested all Q1 event profiles be converted to "
                        "scheduler Runs. Scope is narrowed to the exact actual-"
                        "contract lifecycle cohort to preserve full session coverage."
                    ),
                },
                "runtime_options": {"score_batch_rows": 4096},
            }
            request_path = config_dir / f"{cohort}.request.json"
            request_path.write_text(
                json.dumps(request, ensure_ascii=False, indent=2) + "\n",
                encoding="utf-8",
            )
            batch.append(
                {
                    "batch_key": f"{profile}:{cohort}",
                    "profile": profile,
                    "cohort": cohort,
                    "source_config": _relative(source_config),
                    "config_file": _relative(config_path),
                    "request_file": _relative(request_path),
                    "config_file_hash": config_file_hash,
                    "resolved_config_hash": event_config_hash(resolved),
                    "request_key": request_key,
                    "input_run_refs": list(run_ids),
                    "instruments": list(scope["instruments"]),
                    "session_count": len(scope["session_filter"]),
                    "start": scope["start"],
                    "end": scope["end"],
                    "selected_items": [item["item_id"] for item in resolved["items"]],
                    "status": "PLANNED",
                    "run_id": None,
                    "submit_error": None,
                    "dispatch_status": None,
                }
            )

    manifest = {
        "schema_version": "q1_event_run_batch_v1",
        "batch_id": "q1-events-20261113-v1",
        "created_at": "2026-11-13T00:00:00+00:00",
        "source_directory": "configs/research/treasury_2025_q1/events",
        "run_count": len(batch),
        "profile_count": len(PROFILES),
        "cohort_count": len(COHORTS),
        "instruments": 16,
        "study_binding": "omitted_optional_binding",
        "study_binding_note": (
            "The registered Study revision allowed_scope has no session_filter; "
            "the current Event scheduler rejects a session-scoped request against "
            "that optional binding. Source and frozen split authorization remain."
        ),
        "entries": batch,
    }
    (OUTPUT / "batch.manifest.json").write_text(
        json.dumps(manifest, ensure_ascii=False, indent=2) + "\n",
        encoding="utf-8",
    )
    print(json.dumps({"output": _relative(OUTPUT), "run_count": len(batch)}, indent=2))


if __name__ == "__main__":
    main()
