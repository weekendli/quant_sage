#!/usr/bin/env python3
"""Measure ResearchOwner startup and socket readiness on an isolated Registry."""

from __future__ import annotations

import argparse
import json
import resource
import socket
import subprocess
import sys
import time
import uuid
from pathlib import Path
from typing import Any

ROOT = Path(__file__).resolve().parents[1]
DEFAULT_PRODUCTION_DATABASE = ROOT / "artifacts/research/registry.duckdb"
RPC_SCHEMA_VERSION = "research_rpc_v1"


def _size(path: Path) -> int:
    try:
        return path.stat().st_size
    except FileNotFoundError:
        return 0


def _rpc(
    database: Path,
    socket_path: Path,
    method: str,
    params: dict[str, Any],
    *,
    timeout: float,
) -> dict[str, Any]:
    request = {
        "schema_version": RPC_SCHEMA_VERSION,
        "request_id": f"startup-benchmark-{uuid.uuid4().hex}",
        "database": str(database),
        "method": method,
        "params": params,
    }
    payload = (
        json.dumps(request, sort_keys=True, separators=(",", ":")) + "\n"
    ).encode("utf-8")
    with socket.socket(socket.AF_UNIX, socket.SOCK_STREAM) as connection:
        connection.settimeout(timeout)
        connection.connect(str(socket_path))
        connection.sendall(payload)
        chunks = bytearray()
        while len(chunks) <= 16 * 1024 * 1024:
            block = connection.recv(65_536)
            if not block:
                break
            chunks.extend(block)
            if b"\n" in block:
                break
    if not chunks:
        raise RuntimeError("owner returned an empty RPC response")
    document = json.loads(bytes(chunks).split(b"\n", 1)[0].decode("utf-8"))
    if not isinstance(document, dict):
        raise TypeError("owner RPC response is not an object")
    return document


def _stop_process(process: subprocess.Popen[str]) -> tuple[str, str]:
    if process.poll() is not None:
        return process.communicate(timeout=1)
    process.terminate()
    try:
        return process.communicate(timeout=10)
    except subprocess.TimeoutExpired:
        process.kill()
        return process.communicate(timeout=10)


def _write_result(path: Path | None, document: dict[str, Any]) -> None:
    payload = json.dumps(document, indent=2, sort_keys=True) + "\n"
    if path is None:
        sys.stdout.write(payload)
        return
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(payload, encoding="utf-8")


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--database", required=True, type=Path)
    parser.add_argument("--socket", required=True, type=Path)
    parser.add_argument("--timeout", type=float, default=300.0)
    parser.add_argument("--poll-interval", type=float, default=0.1)
    parser.add_argument("--output", type=Path)
    parser.add_argument(
        "--wait-for-recovery",
        action="store_true",
        help="after socket readiness, wait for the recovery phase to report READY",
    )
    parser.add_argument(
        "--allow-production-path",
        action="store_true",
        help="permit the known production Registry path (not recommended)",
    )
    args = parser.parse_args()

    database = args.database.resolve()
    socket_path = args.socket.resolve()
    production = DEFAULT_PRODUCTION_DATABASE.resolve()
    if database == production and not args.allow_production_path:
        parser.error(
            "refusing the production Registry path; use an isolated copy or pass "
            "--allow-production-path explicitly"
        )
    if not database.is_file():
        parser.error(f"Registry does not exist: {database}")
    if socket_path.exists():
        parser.error(f"socket path already exists: {socket_path}")
    if args.timeout <= 0 or args.poll_interval <= 0:
        parser.error("timeout and poll interval must be positive")

    started_monotonic = time.monotonic()
    started_wall = time.time()
    command = [
        sys.executable,
        "-m",
        "quantsage_discovery.cli",
        "research",
        "owner",
        "serve",
        "--database",
        str(database),
        "--socket",
        str(socket_path),
    ]
    process = subprocess.Popen(
        command,
        cwd=ROOT,
        text=True,
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
        start_new_session=True,
    )
    socket_seen_at: float | None = None
    ready_at: float | None = None
    recovery_complete_at: float | None = None
    status: dict[str, Any] | None = None
    recovery_status: dict[str, Any] | None = None
    failure: str | None = None
    deadline = started_monotonic + args.timeout
    while time.monotonic() < deadline:
        if process.poll() is not None:
            failure = "owner exited before socket readiness"
            break
        if socket_seen_at is None and socket_path.exists():
            socket_seen_at = time.monotonic() - started_monotonic
        if socket_seen_at is not None:
            try:
                response = _rpc(
                    database,
                    socket_path,
                    "owner.status",
                    {},
                    timeout=min(0.5, max(args.poll_interval, 0.1)),
                )
            except (OSError, TimeoutError, ValueError, RuntimeError):
                pass
            else:
                if response.get("ok") is True:
                    status = response.get("data")
                    ready_at = time.monotonic() - started_monotonic
                    break
        time.sleep(args.poll_interval)
    else:
        failure = f"owner did not become ready within {args.timeout:.3f}s"

    if ready_at is not None and args.wait_for_recovery:
        while time.monotonic() < deadline:
            try:
                response = _rpc(
                    database,
                    socket_path,
                    "owner.status",
                    {},
                    timeout=min(1.0, max(args.poll_interval, 0.1)),
                )
            except (OSError, TimeoutError, ValueError, RuntimeError):
                response = {}
            if response.get("ok") is True:
                status = response.get("data")
                recovery = status.get("recovery") if isinstance(status, dict) else None
                if isinstance(recovery, dict):
                    recovery_status = dict(recovery)
                    if (
                        recovery.get("phase") == "READY"
                        or recovery.get("background_scan_complete") is True
                    ):
                        recovery_complete_at = time.monotonic() - started_monotonic
                        break
                else:
                    recovery_complete_at = time.monotonic() - started_monotonic
                    break
            time.sleep(args.poll_interval)
        if recovery_complete_at is None:
            failure = f"owner recovery did not complete within {args.timeout:.3f}s"

    stopped_by_benchmark = False
    if ready_at is not None:
        try:
            stop_response = _rpc(
                database,
                socket_path,
                "owner.stop",
                {},
                timeout=2.0,
            )
            stopped_by_benchmark = stop_response.get("ok") is True
        except (OSError, TimeoutError, ValueError, RuntimeError):
            pass
    stdout, stderr = _stop_process(process)
    usage = resource.getrusage(resource.RUSAGE_CHILDREN)
    result = {
        "schema_version": "owner_startup_benchmark_v1",
        "database": str(database),
        "database_bytes": _size(database),
        "wal_bytes_after": _size(database.with_suffix(database.suffix + ".wal")),
        "socket": str(socket_path),
        "timeout_seconds": args.timeout,
        "poll_interval_seconds": args.poll_interval,
        "started_wall_epoch": started_wall,
        "socket_seen_seconds": socket_seen_at,
        "socket_ready_seconds": ready_at,
        "recovery_complete_seconds": recovery_complete_at,
        "recovery_complete": (
            recovery_complete_at is not None or not args.wait_for_recovery
        ),
        "wait_for_recovery": args.wait_for_recovery,
        "recovery_status": recovery_status,
        "total_elapsed_seconds": round(time.monotonic() - started_monotonic, 6),
        "ready": ready_at is not None,
        "failure": failure,
        "owner_status": status,
        "stopped_by_benchmark": stopped_by_benchmark,
        "process_returncode": process.returncode,
        "child_max_rss_kib": int(usage.ru_maxrss),
        "child_user_cpu_seconds": round(usage.ru_utime, 6),
        "child_system_cpu_seconds": round(usage.ru_stime, 6),
        "command": command,
        "stdout": stdout,
        "stderr": stderr,
    }
    _write_result(args.output, result)
    recovery_ok = not args.wait_for_recovery or recovery_complete_at is not None
    return 0 if ready_at is not None and recovery_ok else 1


if __name__ == "__main__":
    raise SystemExit(main())
