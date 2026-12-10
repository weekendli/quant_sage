"""Measure bounded Scheduler HTTP projections on a serialized metadata fixture."""

from __future__ import annotations

import argparse
import json
import math
import os
import platform
import signal
import socket
import statistics
import subprocess
import sys
import tempfile
import time
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import Any
from urllib.parse import urlencode

import duckdb
from fastapi.testclient import TestClient

from module.webui.app import create_app
from quantsage_discovery.core.registry import Registry
from quantsage_discovery.research.rpc import RpcError, rpc_call

RUN_COUNT = 10_000
LARGE_STAGE_COUNT = 30_000
WARMUP_SAMPLES = 20
MEASURED_SAMPLES = 20
P95_BUDGET_SECONDS = 2.0
RESPONSE_BUDGET_BYTES = 512 * 1024
_READ_ONLY_OWNER_PROGRAM = """
import sys
from quantsage_discovery.research.rpc import ResearchOwner

database, socket_path = sys.argv[1:3]

def idle_background(self):
    self._stop.wait()

ResearchOwner._schedule_loop = idle_background
ResearchOwner._background_receipt_scan = idle_background
ResearchOwner(database, socket_path).serve_forever()
"""


def _json(value: Any) -> str:
    return json.dumps(value, sort_keys=True, separators=(",", ":"), allow_nan=False)


def _cpu_model() -> str:
    try:
        for line in Path("/proc/cpuinfo").read_text(encoding="utf-8").splitlines():
            if line.startswith("model name"):
                return line.split(":", 1)[1].strip()
    except OSError:
        pass
    return platform.processor() or "unknown"


def _fixture_documents() -> tuple[list[tuple[Any, ...]], list[tuple[Any, ...]]]:
    runs: list[tuple[Any, ...]] = []
    queues: list[tuple[Any, ...]] = []
    kinds = ("feature", "event", "composite", "phenomenon")
    run_statuses = ("COMPLETE", "RUNNING", "PARTIAL", "FAILED", "REGISTERED")
    dispatch_states = (
        ("QUEUED", 0, None),
        ("RUNNING", 1, None),
        ("DONE", 1, None),
        ("FAILED", 1, {"code": "FIXTURE_FAILURE", "message": "fixture dispatch failure"}),
        ("CANCELLED", 0, None),
        (None, 0, None),
    )
    base = datetime(2026, 1, 1, tzinfo=UTC)
    for index in range(RUN_COUNT):
        kind = kinds[index % len(kinds)]
        run_id = f"run_{kind}_{index:05d}"
        created_at = (base + timedelta(seconds=index)).isoformat(timespec="microseconds")
        run_status = run_statuses[index % len(run_statuses)]
        graph = _json({"schema_version": f"{kind}_fixture_graph_v1", "task_kind": kind})
        study_id = f"study_perf_{index % 128:03d}" if kind == "feature" else None
        request = _json(
            {
                "schema_version": "research_request_v1",
                "study_id": study_id,
                "study_revision": 1,
            }
            if kind == "feature"
            else {}
        )
        plan = _json(
            {
                "feature_set_ref": f"perf_set_{index % 64:03d}@1",
                "feature_set_hash": f"sha256:feature-set-{index % 64:03d}",
                "source_refs": [f"perf_source_{index % 8:02d}@1"],
                "split_ref": {"split_id": "development", "content_hash": "sha256:split"},
                "scope": {"instruments": [f"T{2600 + index % 4}"], "start": created_at, "end": created_at},
                "selected_item_ids": ["a", "b", "c"],
            }
            if kind == "feature"
            else {}
        )
        runs.append(
            (
                run_id,
                "{}",
                f"sha256:config-{index:05d}",
                "perf-revision",
                graph,
                "{}",
                run_status,
                created_at,
                created_at,
                study_id,
                request,
                plan,
                "{}",
            )
        )
        dispatch_status, attempt, error = dispatch_states[index % len(dispatch_states)]
        if dispatch_status is not None:
            queues.append(
                (
                    run_id,
                    dispatch_status,
                    created_at,
                    created_at,
                    attempt,
                    None if error is None else _json(error),
                    kind,
                )
            )
    return runs, queues


def _insert_fixture(registry: Registry) -> str:
    runs, queues = _fixture_documents()
    large_run_id = "run_feature_00000"

    def insert(connection: duckdb.DuckDBPyConnection) -> None:
        connection.executemany(
            """
            INSERT INTO runs(
              run_id,config_json,config_hash,code_revision,graph_json,execution_json,
              status,created_at,updated_at,research_study_id,research_request_json,
              research_plan_json,research_summary_json
            ) VALUES(?,?,?,?,?,?,?,?,?,?,?,?,?)
            """,
            runs,
        )
        connection.executemany(
            """
            INSERT INTO research_dispatch_queue(
              run_id,status,requested_at,updated_at,attempt,error_json,task_kind
            ) VALUES(?,?,?,?,?,?,?)
            """,
            queues,
        )
        stage_rows = []
        for index in range(LARGE_STAGE_COUNT):
            has_refs = index < 150
            inputs = (
                {
                    "input": {
                        "artifact_id": f"fixture-input-{index:03d}",
                        "artifact_type": "parquet",
                        "schema_version": "fixture_table_v1",
                        "content_hash": f"sha256:input-{index:03d}",
                    }
                }
                if has_refs
                else {}
            )
            artifacts = (
                {
                    "artifact": {
                        "artifact_id": f"fixture-artifact-{index:03d}",
                        "artifact_type": "parquet",
                        "schema_version": "fixture_table_v1",
                        "content_hash": f"sha256:artifact-{index:03d}",
                    }
                }
                if has_refs
                else {}
            )
            stage_rows.append(
                (
                    f"stage_perf_{index:05d}",
                    large_run_id,
                    f"fixture_step_{index % 12}",
                    "1",
                    "{}",
                    "RUNNING" if index == 0 else ("FAILED" if index == 1 else "SUCCEEDED"),
                    1,
                    _json(inputs),
                    _json(artifacts),
                    _json({"rows": index, "partitions": index % 7}),
                    "[]",
                    _json({"code": "FIXTURE_STAGE_ERROR", "message": "fixture stage error"})
                    if index == 1
                    else None,
                    f"work-{index:05d}",
                    "requested",
                )
            )
        if stage_rows:
            connection.executemany(
                """
                INSERT INTO stage_runs(
                  stage_run_id,run_id,stage_name,stage_version,partition_json,status,attempt,
                  inputs_json,artifacts_json,metrics_json,warnings_json,error_json,
                  work_key,research_role
                ) VALUES(?,?,?,?,?,?,?,?,?,?,?,?,?,?)
                """,
                stage_rows,
            )

    registry._call(insert)
    return large_run_id


def _wait_for_owner(
    process: subprocess.Popen[str],
    database: Path,
    socket_path: Path,
    timeout: float = 30.0,
) -> None:
    deadline = time.monotonic() + timeout
    last_owner_error: BaseException | None = None
    while time.monotonic() < deadline:
        if process.poll() is not None:
            stdout, stderr = process.communicate(timeout=1)
            raise RuntimeError(
                f"temporary owner exited before ready: {process.returncode}\n{stdout}\n{stderr}"
            )
        if socket_path.exists():
            try:
                response = rpc_call(
                    database,
                    "owner.status",
                    {},
                    socket_path=socket_path,
                    timeout=0.5,
                )
            except (OSError, RpcError, TimeoutError, ValueError) as exc:
                last_owner_error = exc
            else:
                if response.get("ok"):
                    return
        time.sleep(0.05)
    raise TimeoutError(f"temporary owner did not become ready: {last_owner_error}")


def _p95(values: list[float]) -> float:
    ordered = sorted(values)
    index = max(0, math.ceil(0.95 * len(ordered)) - 1)
    return ordered[index]


def _stop(process: subprocess.Popen[str]) -> None:
    if process.poll() is not None:
        return
    process.send_signal(signal.SIGTERM)
    try:
        process.wait(timeout=10)
    except subprocess.TimeoutExpired:
        process.kill()
        process.wait(timeout=5)


def run_benchmark(output: Path, *, run_count: int, stage_count: int) -> dict[str, Any]:
    global RUN_COUNT, LARGE_STAGE_COUNT
    RUN_COUNT = run_count
    LARGE_STAGE_COUNT = stage_count
    with tempfile.TemporaryDirectory(prefix="qs-scheduler-performance-") as temporary:
        root = Path(temporary)
        database = root / "research.duckdb"
        socket_dir = root / "owner"
        socket_dir.mkdir(mode=0o700)
        socket_path = socket_dir / "owner.sock"
        setup_started = time.perf_counter()
        with Registry(database) as registry:
            large_run_id = _insert_fixture(registry)
        setup_seconds = time.perf_counter() - setup_started

        process = subprocess.Popen(
            [
                sys.executable,
                "-B",
                "-c",
                _READ_ONLY_OWNER_PROGRAM,
                str(database),
                str(socket_path),
            ],
            cwd=Path(__file__).resolve().parents[1],
            text=True,
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
        )
        try:
            _wait_for_owner(process, database, socket_path)
            app = create_app(
                database=database,
                socket_path=socket_path,
                enforce_host=False,
            )
            client = TestClient(app, base_url="http://127.0.0.1")
            query = urlencode({"limit": 50})
            queued_query = urlencode({"view": "queued", "limit": 50})
            stage_query = urlencode({"limit": 50})
            ref_query = urlencode({"section": "inputs", "limit": 50})
            cases = [
                ("scheduler_page", "/scheduler", 2),
                ("summary_api", "/api/scheduler/summary", 1),
                ("tasks_all_api", f"/api/scheduler/tasks?{query}", 1),
                ("tasks_queued_api", f"/api/scheduler/tasks?{queued_query}", 1),
                ("detail_large_api", f"/api/scheduler/tasks/{large_run_id}", 1),
                (
                    "stages_large_api",
                    f"/api/scheduler/tasks/{large_run_id}/stages?{stage_query}",
                    1,
                ),
                (
                    "refs_large_api",
                    f"/api/scheduler/tasks/{large_run_id}/refs?{ref_query}",
                    1,
                ),
            ]
            results = []
            for name, path, callbacks in cases:
                for _ in range(WARMUP_SAMPLES):
                    response = client.get(path)
                    if response.status_code != 200:
                        raise RuntimeError(
                            f"warmup {name} returned {response.status_code}: {response.text[:500]}"
                        )
                elapsed = []
                sizes = []
                for _ in range(MEASURED_SAMPLES):
                    started = time.perf_counter()
                    response = client.get(path)
                    elapsed.append(time.perf_counter() - started)
                    if response.status_code != 200:
                        raise RuntimeError(
                            f"sample {name} returned {response.status_code}: {response.text[:500]}"
                        )
                    sizes.append(len(response.content))
                results.append(
                    {
                        "name": name,
                        "path": path,
                        "samples": MEASURED_SAMPLES,
                        "db_callbacks_per_request": callbacks,
                        "p50_seconds": statistics.median(elapsed),
                        "p95_seconds": _p95(elapsed),
                        "max_seconds": max(elapsed),
                        "p95_bytes": _p95([float(size) for size in sizes]),
                        "max_bytes": max(sizes),
                    }
                )
        finally:
            _stop(process)

        report = {
            "schema_version": "scheduler_performance_v1",
            "measured_at": datetime.now(UTC).isoformat(timespec="seconds"),
            "fixture": {
                "runs": run_count,
                "large_run_stages": stage_count,
                "reference_stages": 150,
                "database_bytes": database.stat().st_size,
                "setup_seconds": setup_seconds,
                "warmups_per_case": WARMUP_SAMPLES,
                "measured_samples_per_case": MEASURED_SAMPLES,
                "serial_requests": True,
                "owner_dispatcher": "disabled_to_keep_fixture_metadata_stable",
            },
            "environment": {
                "hostname": socket.gethostname(),
                "platform": platform.platform(),
                "python": platform.python_version(),
                "duckdb": duckdb.__version__,
                "cpu": _cpu_model(),
                "cpu_count": os.cpu_count(),
            },
            "budgets": {
                "p95_seconds": P95_BUDGET_SECONDS,
                "response_bytes": RESPONSE_BUDGET_BYTES,
            },
            "results": results,
            "passed": all(
                item["p95_seconds"] <= P95_BUDGET_SECONDS
                and item["max_bytes"] <= RESPONSE_BUDGET_BYTES
                for item in results
            ),
            "notes": [
                "HTTP -> ResearchReader -> same-user Unix socket -> temporary owner",
                "The Web process was created with the socket adapter and did not open the fixture database.",
                "The temporary owner's dispatcher and background recovery threads were paused so synthetic tasks were not executed.",
                "DB callbacks count Registry scheduler_read callbacks, not individual SQL statements.",
            ],
        }
        output.parent.mkdir(parents=True, exist_ok=True)
        output.write_text(
            json.dumps(report, indent=2, sort_keys=True, allow_nan=False) + "\n",
            encoding="utf-8",
        )
        return report


def main() -> int:
    parser = argparse.ArgumentParser()
    parser.add_argument(
        "--output",
        type=Path,
        default=Path("docs/modules/webui/scheduler/performance-20261113.json"),
    )
    parser.add_argument("--runs", type=int, default=RUN_COUNT)
    parser.add_argument("--stages", type=int, default=LARGE_STAGE_COUNT)
    args = parser.parse_args()
    report = run_benchmark(args.output, run_count=args.runs, stage_count=args.stages)
    print(json.dumps(report, indent=2, sort_keys=True))
    return 0 if report["passed"] else 1


if __name__ == "__main__":
    raise SystemExit(main())
