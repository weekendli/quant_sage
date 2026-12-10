"""Submit generated Q1 Event Run requests and enqueue them on an owner."""

from __future__ import annotations

import argparse
import json
import os
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

from quantsage_discovery.research.rpc import rpc_call

ROOT = Path(__file__).resolve().parents[1]
DEFAULT_BATCH = (
    ROOT
    / "configs/research/treasury_2025_q1/events/runs/"
    "q1_events_20261113/batch.manifest.json"
)


def _write(document: dict[str, Any], path: Path) -> None:
    temporary = path.with_suffix(path.suffix + ".tmp")
    temporary.write_text(
        json.dumps(document, ensure_ascii=False, indent=2) + "\n",
        encoding="utf-8",
    )
    os.replace(temporary, path)


def _response_data(response: dict[str, Any], action: str) -> dict[str, Any]:
    if not response.get("ok"):
        error = response.get("error") or {}
        raise RuntimeError(
            f"{action}: {error.get('code', 'RPC_ERROR')}: "
            f"{error.get('message', 'owner request failed')}"
        )
    data = response.get("data")
    if not isinstance(data, dict):
        raise TypeError(f"{action}: RPC returned a non-object response")
    return data


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--batch", type=Path, default=DEFAULT_BATCH)
    parser.add_argument("--database", type=Path, required=True)
    parser.add_argument("--socket", type=Path, required=True)
    parser.add_argument("--limit", type=int)
    parser.add_argument("--register-only", action="store_true")
    args = parser.parse_args()

    batch_path = args.batch.resolve()
    batch = json.loads(batch_path.read_text(encoding="utf-8"))
    entries = batch["entries"]
    if args.limit is not None:
        if args.limit < 1:
            raise ValueError("--limit must be positive")
        entries = entries[: args.limit]

    for entry in entries:
        if entry.get("status") in {"QUEUED", "RUNNING", "COMPLETE"}:
            continue
        request_path = ROOT / entry["request_file"]
        request = json.loads(request_path.read_text(encoding="utf-8"))
        try:
            submitted = _response_data(
                rpc_call(
                    args.database,
                    "events.submit",
                    {"request": request},
                    socket_path=args.socket,
                    timeout=600,
                ),
                "events.submit",
            )
            entry["run_id"] = submitted["run_id"]
            entry["submit_error"] = None
            entry["submitted_at"] = datetime.now(UTC).isoformat()
            entry["status"] = submitted["status"]
            if args.register_only:
                _write(batch, batch_path)
                continue
            try:
                executed = _response_data(
                    rpc_call(
                        args.database,
                        "runs.execute",
                        {"run_id": submitted["run_id"]},
                        socket_path=args.socket,
                        timeout=120,
                    ),
                    "runs.execute",
                )
                entry["dispatch_status"] = executed["dispatch_status"]
                entry["status"] = "QUEUED"
            except Exception as exc:  # noqa: BLE001 — preserve the registered Run.
                entry["dispatch_status"] = "EXECUTE_ERROR"
                entry["status"] = "REGISTERED_EXECUTE_FAILED"
                entry["submit_error"] = str(exc)
        except Exception as exc:  # noqa: BLE001 — record per-entry batch failure.
            entry["submit_error"] = str(exc)
            entry["status"] = "FAILED_TO_SUBMIT"
        _write(batch, batch_path)

    batch["last_updated_at"] = datetime.now(UTC).isoformat()
    _write(batch, batch_path)
    counts: dict[str, int] = {}
    for entry in batch["entries"]:
        counts[entry["status"]] = counts.get(entry["status"], 0) + 1
    print(json.dumps({"batch": str(batch_path), "counts": counts}, indent=2))


if __name__ == "__main__":
    main()
