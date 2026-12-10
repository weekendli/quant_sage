"""Keep a registered Q1 Event batch flowing through a bounded owner queue."""

from __future__ import annotations

import argparse
import json
import os
import time
from collections import Counter
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

from quantsage_discovery.research.rpc import rpc_call

ROOT = Path(__file__).resolve().parents[1]
DEFAULT_BATCH = (
    ROOT
    / "configs/research/treasury_2025_q1/events/runs/"
    "q1_events_20261113_v2/batch.manifest.json"
)
ACTIVE = {"QUEUED", "RUNNING"}
TERMINAL = {"COMPLETE", "FAILED", "BLOCKED", "CANCELLED"}


def _write(document: dict[str, Any], path: Path) -> None:
    temporary = path.with_suffix(path.suffix + ".tmp")
    temporary.write_text(
        json.dumps(document, ensure_ascii=False, indent=2) + "\n",
        encoding="utf-8",
    )
    os.replace(temporary, path)


def _call(
    database: Path,
    socket_path: Path,
    method: str,
    params: dict[str, Any],
    *,
    timeout: float,
) -> dict[str, Any]:
    response = rpc_call(
        database,
        method,
        params,
        socket_path=socket_path,
        timeout=timeout,
    )
    if not response.get("ok"):
        error = response.get("error") or {}
        raise RuntimeError(
            f"{method}: {error.get('code', 'RPC_ERROR')}: "
            f"{error.get('message', 'owner request failed')}"
        )
    return response["data"]


def _sync(
    batch: dict[str, Any],
    remote: dict[str, dict[str, Any]],
) -> tuple[Counter[str], int]:
    by_request_key = {
        entry["request_key"]: entry for entry in batch["entries"]
    }
    for key, entry in by_request_key.items():
        actual = remote.get(key)
        if actual is None:
            continue
        entry["run_id"] = actual["run_id"]
        entry["status"] = actual["status"]
        entry["dispatch_status"] = actual.get("dispatch_status")
        entry["stage_status"] = actual.get("stage_status")
        entry["progress"] = actual.get("progress") or {}
        entry["finished_at"] = actual.get("finished_at")
        entry["submit_error"] = actual.get("error")
    counts = Counter(entry["status"] for entry in batch["entries"])
    active = sum(counts[status] for status in ACTIVE)
    return counts, active


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--batch", type=Path, default=DEFAULT_BATCH)
    parser.add_argument("--database", type=Path, required=True)
    parser.add_argument("--socket", type=Path, required=True)
    parser.add_argument("--max-active", type=int, default=32)
    parser.add_argument("--poll-seconds", type=float, default=10.0)
    parser.add_argument("--once", action="store_true")
    args = parser.parse_args()

    if not 1 <= args.max_active <= 32:
        raise ValueError("--max-active must be between 1 and 32")
    batch_path = args.batch.resolve()
    batch = json.loads(batch_path.read_text(encoding="utf-8"))
    last_summary: dict[str, Any] | None = None

    while True:
        try:
            listing = _call(
                args.database,
                args.socket,
                "runs.list",
                {"task_kind": "event", "limit": 100},
                timeout=30,
            )
            remote = {item["request_key"]: item for item in listing["items"]}
            counts, active = _sync(batch, remote)
            registered = [
                entry for entry in batch["entries"]
                if entry["status"] == "REGISTERED"
            ]
            queued_now = 0
            for entry in registered:
                if active >= args.max_active:
                    break
                response = _call(
                    args.database,
                    args.socket,
                    "runs.execute",
                    {"run_id": entry["run_id"]},
                    timeout=120,
                )
                entry["dispatch_status"] = response["dispatch_status"]
                entry["status"] = "QUEUED"
                active += 1
                queued_now += 1

            batch["last_updated_at"] = datetime.now(UTC).isoformat()
            batch["status"] = (
                "COMPLETE"
                if all(entry["status"] in TERMINAL for entry in batch["entries"])
                else "RUNNING_OR_QUEUED"
            )
            _write(batch, batch_path)
            summary = {
                "at": batch["last_updated_at"],
                "counts": dict(sorted(counts.items())),
                "active": active,
                "newly_queued": queued_now,
            }
            if summary != last_summary:
                print(json.dumps(summary, ensure_ascii=False), flush=True)
                last_summary = summary
            if args.once:
                return
            if all(entry["status"] in TERMINAL for entry in batch["entries"]):
                return
        except Exception as exc:
            print(
                json.dumps(
                    {
                        "at": datetime.now(UTC).isoformat(),
                        "error": str(exc),
                    },
                    ensure_ascii=False,
                ),
                flush=True,
            )
            if args.once:
                raise
        time.sleep(args.poll_seconds)


if __name__ == "__main__":
    main()
