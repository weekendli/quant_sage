"""Generate coverage-safe Q1 Event Run requests from event profiles."""

from __future__ import annotations

import argparse
import hashlib
import json
from collections import defaultdict
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

import duckdb
import yaml

from quantsage_discovery.research.detectors.events import (
    event_config_hash,
    resolve_event_config,
)

ROOT = Path(__file__).resolve().parents[1]
EVENTS = ROOT / "configs/research/treasury_2025_q1/events"
OUTPUT = EVENTS / "runs/q1_events_20261113_v2"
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


def _relative(path: Path) -> str:
    return path.relative_to(ROOT).as_posix()


def _load_manifest() -> tuple[dict[str, Any], dict[str, dict[str, Any]]]:
    document = json.loads((EVENTS / "manifest.json").read_text(encoding="utf-8"))
    return document, {run["run_id"]: run for run in document["runs"]}


def _coverage_index(database: Path, run_ids: list[str]) -> dict[tuple[str, str, str], tuple[str, str]]:
    placeholders = ",".join("?" for _ in run_ids)
    query = f"""
        select
            fso.item_id,
            json_extract_string(fr.scope_json, '$.instrument_id'),
            json_extract_string(fr.scope_json, '$.session_id'),
            min(json_extract_string(fr.scope_json, '$.start')),
            max(json_extract_string(fr.scope_json, '$.end'))
        from feature_results fr
        join feature_set_outputs fso
          on fr.feature_ref = fso.feature_id || '@' || fso.feature_version
         and fr.definition_hash = fso.definition_hash
        where fso.set_id = 'treasury_low_redundancy_v1'
          and fso.version = 2
          and fr.producer_run_id in ({placeholders})
        group by 1, 2, 3
    """
    connection = duckdb.connect(str(database), read_only=True)
    try:
        rows = connection.execute(query, run_ids).fetchall()
    finally:
        connection.close()
    return {
        (item_id, instrument, session): (start, end)
        for item_id, instrument, session, start, end in rows
    }


def _cohort_lifecycle(
    run_ids: list[str],
    runs: dict[str, dict[str, Any]],
) -> tuple[list[str], list[str], dict[str, list[str]]]:
    scopes = [runs[run_id]["scope"] for run_id in run_ids]
    session_sets = {tuple(scope["session_filter"]) for scope in scopes}
    if len(session_sets) != 1:
        raise ValueError("input Run scopes do not share one lifecycle session set")
    instruments = sorted(
        instrument for scope in scopes for instrument in scope["instruments"]
    )
    run_membership: dict[str, list[str]] = defaultdict(list)
    for run_id, scope in zip(run_ids, scopes, strict=True):
        for instrument in scope["instruments"]:
            run_membership[instrument].append(run_id)
    return instruments, list(session_sets.pop()), dict(run_membership)


def _profile_groups(
    *,
    instruments: list[str],
    sessions: list[str],
    selected_items: list[str],
    coverage: dict[tuple[str, str, str], tuple[str, str]],
) -> list[dict[str, Any]]:
    by_available: dict[frozenset[str], list[dict[str, Any]]] = defaultdict(list)
    for instrument in instruments:
        available: list[str] = []
        ranges: dict[str, tuple[str, str]] = {}
        for session in sessions:
            item_ranges = [
                coverage.get((item, instrument, session))
                for item in selected_items
            ]
            if any(value is None for value in item_ranges):
                continue
            common_start = max(value[0] for value in item_ranges if value is not None)
            common_end = min(value[1] for value in item_ranges if value is not None)
            if common_start >= common_end:
                continue
            available.append(session)
            ranges[session] = (common_start, common_end)
        by_available[frozenset(available)].append(
            {"instrument": instrument, "ranges": ranges}
        )

    groups = []
    for available, members in sorted(
        by_available.items(),
        key=lambda item: (
            -len(item[0]),
            min(member["instrument"] for member in item[1]),
        ),
    ):
        ranges = [range_ for member in members for range_ in member["ranges"].values()]
        groups.append(
            {
                "instruments": sorted(member["instrument"] for member in members),
                "sessions": [session for session in sessions if session in available],
                "start": min(value[0] for value in ranges),
                "end": max(value[1] for value in ranges),
                "omitted_sessions": [
                    session for session in sessions if session not in available
                ],
            }
        )
    return groups


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--database", type=Path, required=True)
    args = parser.parse_args()

    OUTPUT.mkdir(parents=True, exist_ok=True)
    source_manifest, runs = _load_manifest()
    all_run_ids = sorted(runs)
    coverage = _coverage_index(args.database.resolve(), all_run_ids)
    entries: list[dict[str, Any]] = []

    for cohort, run_ids in COHORTS.items():
        instruments, lifecycle_sessions, run_membership = _cohort_lifecycle(
            run_ids, runs
        )
        for profile, source_config in PROFILES:
            raw = yaml.safe_load(source_config.read_text(encoding="utf-8"))
            event_engine = dict(raw["event_engine"])
            selected_items = [item["item_id"] for item in event_engine["items"]]
            groups = _profile_groups(
                instruments=instruments,
                sessions=lifecycle_sessions,
                selected_items=selected_items,
                coverage=coverage,
            )
            for index, group in enumerate(groups, start=1):
                group_id = f"g{index:02d}"
                config_engine = dict(event_engine)
                config_engine["input_run_refs"] = sorted(
                    {
                        run_id
                        for instrument in group["instruments"]
                        for run_id in run_membership[instrument]
                    }
                )
                config_engine["scope"] = {
                    "instruments": group["instruments"],
                    "start": group["start"],
                    "end": group["end"],
                    "session_filter": group["sessions"],
                }
                document = {"event_engine": config_engine}
                resolved = resolve_event_config(document)
                config_dir = OUTPUT / profile / cohort
                config_dir.mkdir(parents=True, exist_ok=True)
                config_path = config_dir / f"{group_id}.yaml"
                config_path.write_text(
                    yaml.safe_dump(document, sort_keys=False, allow_unicode=True),
                    encoding="utf-8",
                )
                request_path = config_dir / f"{group_id}.request.json"
                request_key = (
                    f"q1-20261113-v2-{profile}-{cohort}-{group_id}"
                )
                request = {
                    "schema_version": "event_run_request_v1",
                    "config_ref": {
                        "uri": config_path.as_uri(),
                        "content_hash": _hash(config_path),
                    },
                    "request_key": request_key,
                    "created_by": {
                        "kind": "agent",
                        "id": "codex-q1-event-batch-v2",
                    },
                    "execution_context": {
                        "source_refs": SOURCE_REFS,
                        "split_ref": SPLIT_REF,
                        "scope": config_engine["scope"],
                        "authorization_note": (
                            "User requested all Q1 event profiles be converted "
                            "to scheduler Runs. Request scope is the maximal "
                            "session intersection with complete selected-item "
                            "coverage; omitted sessions are recorded in the "
                            "batch manifest."
                        ),
                    },
                    "runtime_options": {"score_batch_rows": 4096},
                }
                request_path.write_text(
                    json.dumps(request, ensure_ascii=False, indent=2) + "\n",
                    encoding="utf-8",
                )
                entries.append(
                    {
                        "batch_key": (
                            f"{profile}:{cohort}:{group_id}"
                        ),
                        "profile": profile,
                        "cohort": cohort,
                        "coverage_group": group_id,
                        "source_config": _relative(source_config),
                        "config_file": _relative(config_path),
                        "request_file": _relative(request_path),
                        "config_file_hash": request["config_ref"]["content_hash"],
                        "resolved_config_hash": event_config_hash(resolved),
                        "request_key": request_key,
                        "input_run_refs": config_engine["input_run_refs"],
                        "instruments": group["instruments"],
                        "selected_items": selected_items,
                        "lifecycle_session_count": len(lifecycle_sessions),
                        "available_session_count": len(group["sessions"]),
                        "omitted_session_count": len(group["omitted_sessions"]),
                        "coverage_complete": not group["omitted_sessions"],
                        "omitted_sessions": group["omitted_sessions"],
                        "start": group["start"],
                        "end": group["end"],
                        "status": "PLANNED",
                        "run_id": None,
                        "submit_error": None,
                        "dispatch_status": None,
                    }
                )

    manifest = {
        "schema_version": "q1_event_run_batch_v2",
        "batch_id": "q1-events-20261113-v2",
        "created_at": datetime.now(UTC).isoformat(),
        "source_directory": "configs/research/treasury_2025_q1/events",
        "source_manifest_feature_set_hash": source_manifest[
            "feature_set_config_hash"
        ],
        "coverage_database": str(args.database.resolve()),
        "run_count": len(entries),
        "profile_count": len(PROFILES),
        "cohort_count": len(COHORTS),
        "instruments": 16,
        "coverage_policy": (
            "For each profile and contract, select the maximal session set "
            "where every configured item has a persisted FeatureResult. "
            "Group contracts only when their available session sets are identical. "
            "Every omitted session is listed per Run."
        ),
        "study_binding": "omitted_optional_binding",
        "study_binding_note": (
            "The registered Study revision allowed_scope has no session_filter; "
            "the current Event scheduler rejects a session-scoped request against "
            "that optional binding. Source and frozen split authorization remain."
        ),
        "entries": entries,
    }
    (OUTPUT / "batch.manifest.json").write_text(
        json.dumps(manifest, ensure_ascii=False, indent=2) + "\n",
        encoding="utf-8",
    )
    print(
        json.dumps(
            {
                "output": _relative(OUTPUT),
                "run_count": len(entries),
                "complete_coverage_runs": sum(
                    entry["coverage_complete"] for entry in entries
                ),
                "partial_coverage_runs": sum(
                    not entry["coverage_complete"] for entry in entries
                ),
            },
            indent=2,
        )
    )


if __name__ == "__main__":
    main()
