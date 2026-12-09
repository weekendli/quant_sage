"""S03 HTTP and real-owner acceptance for the Scheduler WebUI."""

from __future__ import annotations

import html
import re
import subprocess
import sys
from pathlib import Path
from urllib.parse import parse_qs, urlparse

import pytest
from fastapi.testclient import TestClient

from module.webui import reader as reader_module
from module.webui.app import create_app
from module.webui.reader import ReadOnlyRpcError, RpcResearchReader
from quantsage_discovery.core import Registry
from tests.test_scheduler_owner_rpc import (
    _stable_socket_fixture,
    _stop_owner,
    _wait_for_owner,
)
from tests.webui_fixtures import FakeReader, OfflineReader

ROOT = Path(__file__).resolve().parents[1]


def _client(reader=None) -> TestClient:
    return TestClient(
        create_app(reader or FakeReader(), enforce_host=False),
        base_url="http://localhost",
    )


def test_navigation_overview_cards_global_vs_filtered_counts_and_timezones():
    reader = FakeReader()
    client = _client(reader)
    home = client.get("/")
    assert home.status_code == 200
    assert "打开 Scheduler" in home.text
    assert 'href="/scheduler"' in home.text
    reader.calls.clear()

    page = client.get("/scheduler?tz=utc")
    assert page.status_code == 200, page.text[:1000]
    assert "任务调度观察台" in page.text
    assert "全局" in page.text
    assert 'data-scheduler-matched-count>7</strong>' in page.text
    assert "本页显示" in page.text
    assert "3 / 32" in page.text
    assert "worker" in page.text
    assert "READY" in page.text
    assert "run_event_running" in page.text
    assert "2026-11-08T02:04:00+00:00" in page.text
    assert reader.calls[:2] == [
        ("scheduler_summary", {}),
        ("scheduler_tasks", {"limit": 50}),
    ]

    shanghai = client.get("/scheduler?tz=shanghai")
    assert shanghai.status_code == 200
    assert "2026-11-08T10:04:00+08:00" in shanghai.text
    assert "/scheduler" in page.text
    assert "移动导航" in page.text


def test_all_five_views_queue_positions_and_filter_deep_links():
    reader = FakeReader()
    client = _client(reader)
    expected = {
        "running": ("run_event_running", None),
        "queued": ("run_orphan_queued", "#1"),
        "not_queued": ("run_fixture", None),
        "terminal": ("run_phenomenon_failed", None),
    }
    for view, (expected_id, queue_label) in expected.items():
        response = client.get(f"/scheduler?view={view}&tz=utc")
        assert response.status_code == 200, (view, response.text[:800])
        assert expected_id in response.text
        if queue_label:
            assert queue_label in response.text
    queued = client.get("/scheduler?view=queued&task_kind=feature&tz=utc")
    assert "run_feature_queued" in queued.text
    assert "run_orphan_queued" in queued.text
    assert "#1" in queued.text and "#2" in queued.text

    deep = client.get(
        "/scheduler?view=all&task_kind=event&run_id_prefix=run_event"
        "&created_from=2026-11-01T00%3A00%3A00Z"
        "&created_to=2026-12-01T00%3A00%3A00Z&limit=1&tz=utc"
    )
    assert deep.status_code == 200
    assert 'value="event" selected' in deep.text
    assert 'value="run_event"' in deep.text
    assert 'value="1"' in deep.text
    assert "/scheduler/tasks/run_event_running?" in deep.text

    conflict = client.get("/scheduler?run_id=a&run_id_prefix=b")
    assert conflict.status_code == 422
    assert "不能同时使用" in conflict.text
    invalid_limit = client.get("/scheduler?limit=101")
    assert invalid_limit.status_code == 422


def test_pagination_and_filter_state_are_reusable():
    client = _client()
    first = client.get("/scheduler?view=all&task_kind=feature&limit=2&tz=utc")
    assert first.status_code == 200
    assert "cursor=offset%3A2" in first.text
    second = client.get(
        "/scheduler?view=all&task_kind=feature&limit=2"
        "&cursor=offset%3A2&tz=utc"
    )
    assert second.status_code == 200
    assert 'data-scheduler-matched-count>3</strong>' in second.text
    assert "run_fixture" in second.text
    invalid = client.get("/scheduler?cursor=broken")
    assert invalid.status_code == 422
    assert "INVALID_CURSOR" in invalid.text


def test_detail_sections_progress_restrictions_and_no_js_navigation():
    reader = FakeReader()
    client = _client(reader)
    detail = client.get(
        "/scheduler/tasks/run_event_running"
        "?view=all&task_kind=event&limit=1&section=stages"
        "&section_limit=1&tz=utc"
    )
    assert detail.status_code == 200, detail.text[:1000]
    assert "50.0%" in detail.text
    assert "2 / 4 groups" in detail.text
    assert "event_checkpoint" in detail.text
    assert "research_only" in detail.text
    assert "availability_unverified" in detail.text
    assert "research_step_3" in detail.text
    assert "下一页 →" in detail.text
    assert "第一页" in detail.text
    back_link = re.search(r'href="(/scheduler\?[^"]+)"', detail.text)
    assert back_link is not None
    back = parse_qs(urlparse(html.unescape(back_link.group(1))).query)
    assert back["task_kind"] == ["event"]
    assert "scheduler_stages" in [name for name, _ in reader.calls]
    assert "scheduler_refs" not in [name for name, _ in reader.calls]

    inputs = client.get(
        "/scheduler/tasks/run_event_running?section=inputs&section_limit=1&tz=utc"
    )
    assert inputs.status_code == 200
    assert "input" in inputs.text
    assert "ref_inputs_1" in inputs.text
    assert "未校验" in inputs.text
    assert "scheduler_refs" in [name for name, _ in reader.calls]
    assert "下载" not in inputs.text

    run_link = client.get("/scheduler/tasks/run_fixture?tz=utc")
    assert "打开原 Run 页" in run_link.text
    assert "/runs/run_fixture" in run_link.text

    orphan = client.get("/scheduler/tasks/run_orphan_queued?tz=utc")
    assert orphan.status_code == 200
    assert "RUN_MISSING" in orphan.text
    assert "打开原 Run 页" not in orphan.text

    zero = client.get("/scheduler/tasks/run_composite_done?tz=utc")
    assert "无工作项" in zero.text
    assert "0.0%" not in zero.text

    phenomenon = client.get("/scheduler/tasks/run_phenomenon_failed?tz=utc")
    assert "Stage count" in phenomenon.text
    assert 'href="/studies/' not in phenomenon.text
    assert "FIXTURE_FAILURE" in phenomenon.text


def test_fixed_json_api_contracts_and_unknown_fields():
    client = _client()
    summary = client.get("/api/scheduler/summary")
    assert summary.status_code == 200
    assert summary.json()["data"]["schema_version"] == "scheduler_summary_v1"
    assert summary.json()["meta"]["request_id"]
    assert summary.json()["meta"]["queried_at"]

    tasks = client.get(
        "/api/scheduler/tasks?view=queued&task_kind=feature&limit=1"
    )
    assert tasks.status_code == 200
    payload = tasks.json()["data"]
    assert payload["schema_version"] == "scheduler_task_page_v1"
    assert payload["matched_count"] == 2
    assert len(payload["items"]) == 1

    detail = client.get("/api/scheduler/tasks/run_event_running")
    assert detail.status_code == 200
    assert detail.json()["data"]["schema_version"] == "scheduler_task_detail_v1"

    stages = client.get("/api/scheduler/tasks/run_event_running/stages?limit=1")
    assert stages.status_code == 200
    assert stages.json()["data"]["truncated"] is True

    refs = client.get(
        "/api/scheduler/tasks/run_event_running/refs?section=inputs&limit=1"
    )
    assert refs.status_code == 200
    assert refs.json()["data"]["items"][0]["role"] == "input"

    for path in (
        "/api/scheduler/tasks?sql=SELECT%201",
        "/api/scheduler/summary?path=/etc/passwd",
        "/api/scheduler/tasks/run_event_running/refs?section=files",
    ):
        response = client.get(path)
        assert response.status_code == 422, (path, response.text)
        assert response.json()["error"]["code"] == "INVALID_REQUEST"


def test_error_matrix_has_stable_status_and_request_ids():
    missing = _client().get("/api/scheduler/tasks/run_missing")
    assert missing.status_code == 404
    assert missing.json()["error"]["code"] == "SCHEDULER_TASK_NOT_FOUND"
    assert missing.json()["meta"]["request_id"]

    class UnsupportedReader(FakeReader):
        def scheduler_summary(self):
            raise ReadOnlyRpcError(
                "SCHEDULER_UNSUPPORTED",
                "当前 owner 尚未提供 Scheduler 查询",
            )

    unsupported = _client(UnsupportedReader())
    page = unsupported.get("/scheduler")
    assert page.status_code == 501
    assert "SCHEDULER_UNSUPPORTED" in page.text
    api = unsupported.get("/api/scheduler/summary")
    assert api.status_code == 501
    assert api.json()["error"]["code"] == "SCHEDULER_UNSUPPORTED"

    class SchedulerOffline(OfflineReader):
        def scheduler_summary(self):
            raise ReadOnlyRpcError(
                "OWNER_UNAVAILABLE",
                "owner offline",
                retryable=True,
            )

    offline = _client(SchedulerOffline())
    assert offline.get("/scheduler").status_code == 503
    offline_api = offline.get("/api/scheduler/summary")
    assert offline_api.status_code == 503
    assert offline_api.json()["error"]["retryable"] is True

    class TimeoutReader(FakeReader):
        def scheduler_summary(self):
            raise ReadOnlyRpcError("REQUEST_TIMEOUT", "owner timeout", retryable=True)

    timeout = _client(TimeoutReader()).get("/scheduler")
    assert timeout.status_code == 504
    assert "request_id" in timeout.text


def test_owner_offline_errors_redact_socket_and_database_paths(tmp_path):
    database = tmp_path / "private-database.duckdb"
    socket_path = tmp_path / "private-owner" / "owner.sock"
    socket_path.parent.mkdir(mode=0o700)
    with pytest.raises(ReadOnlyRpcError) as direct_error:
        RpcResearchReader(database, socket_path=socket_path).scheduler_summary()
    assert direct_error.value.code == "OWNER_UNAVAILABLE"
    assert direct_error.value.retryable is True
    assert str(tmp_path) not in str(direct_error.value)
    assert str(tmp_path) not in str(direct_error.value.details)
    assert "socket" not in direct_error.value.details
    assert "database" not in direct_error.value.details

    client = TestClient(
        create_app(
            database=database,
            socket_path=socket_path,
            enforce_host=False,
        ),
        base_url="http://localhost",
    )
    api = client.get("/api/scheduler/summary")
    assert api.status_code == 503
    assert str(tmp_path) not in api.text
    assert "owner.sock" not in api.text
    assert '"socket"' not in api.text
    assert '"database"' not in api.text
    assert api.json()["error"]["code"] == "OWNER_UNAVAILABLE"

    page = client.get("/scheduler")
    assert page.status_code == 503
    assert str(tmp_path) not in page.text
    assert "owner.sock" not in page.text


def test_html_error_escaping_and_external_return_url_rejected():
    class EscapingReader(FakeReader):
        def scheduler_task(self, run_id):
            detail = super().scheduler_task(run_id)
            detail["errors"]["stage"] = {
                "code": "<script>alert(1)</script>",
                "message": "<img src=x onerror=alert(2)>",
                "source": "stage",
                "observed_at": None,
                "truncated": False,
            }
            return detail

    response = _client(EscapingReader()).get(
        "/scheduler/tasks/run_event_running"
    )
    assert response.status_code == 200
    assert "<script>alert(1)</script>" not in response.text
    assert "&lt;script&gt;alert(1)&lt;/script&gt;" in response.text
    assert "<img src=x" not in response.text
    assert "&lt;img" in response.text

    external = _client().get(
        "/scheduler/tasks/run_event_running?return_url=https://evil.example/"
    )
    assert external.status_code == 422
    assert "return_url" in external.text
    assert 'href="https://evil.example' not in external.text

    unknown_path = _client().get("/api/scheduler/tasks/run_event_running/sql")
    assert unknown_path.status_code == 404


def test_player_links_from_existing_pages():
    client = _client()
    run_page = client.get("/runs/run_fixture")
    assert "Scheduler 查看调度证据" in run_page.text
    assert 'href="/scheduler/tasks/run_fixture"' in run_page.text
    study_page = client.get("/studies/fixture_study?tab=runs")
    assert "Scheduler 明细" in study_page.text
    feature_set = client.get("/feature-sets/fixture_set%401")
    assert "在 Scheduler 查找任务" in feature_set.text


def test_rpc_reader_fixed_scheduler_methods_and_old_owner_mapping(monkeypatch, tmp_path):
    calls = []

    def fake_call(database, method, params, *, socket_path, timeout):
        calls.append((method, params))
        return {
            "schema_version": "research_rpc_v1",
            "request_id": "owner-request",
            "ok": True,
            "data": {"schema_version": "fixture_v1", "queried_at": "then"},
            "error": None,
        }

    monkeypatch.setattr(reader_module, "rpc_call", fake_call)
    reader = RpcResearchReader(tmp_path / "research.duckdb")
    reader.scheduler_summary()
    reader.scheduler_tasks(view="queued", task_kind="event", limit=3)
    reader.scheduler_task("run_fixture")
    reader.scheduler_stages("run_fixture", limit=2)
    reader.scheduler_refs("run_fixture", section="artifacts", limit=1)
    assert calls == [
        ("scheduler.summary", {}),
        (
            "scheduler.tasks.list",
            {"view": "queued", "task_kind": "event", "limit": 3},
        ),
        ("scheduler.tasks.get", {"run_id": "run_fixture"}),
        ("scheduler.tasks.stages", {"run_id": "run_fixture", "limit": 2}),
        (
            "scheduler.tasks.refs",
            {"run_id": "run_fixture", "section": "artifacts", "limit": 1},
        ),
    ]

    def old_owner_call(database, method, params, *, socket_path, timeout):
        return {
            "schema_version": "research_rpc_v1",
            "request_id": "old-owner",
            "ok": False,
            "data": None,
            "error": {
                "code": "INVALID_REQUEST",
                "message": "method is not in the RPC allowlist: scheduler.summary",
                "details": {"method": "scheduler.summary"},
                "retryable": False,
            },
        }

    monkeypatch.setattr(reader_module, "rpc_call", old_owner_call)
    with pytest.raises(ReadOnlyRpcError) as error:
        reader.scheduler_summary()
    assert error.value.code == "SCHEDULER_UNSUPPORTED"
    assert error.value.owner_request_id == "old-owner"

    def genuine_bad_request(database, method, params, *, socket_path, timeout):
        return {
            "schema_version": "research_rpc_v1",
            "request_id": "bad-owner",
            "ok": False,
            "data": None,
            "error": {
                "code": "INVALID_REQUEST",
                "message": "cursor is malformed",
                "details": {},
                "retryable": False,
            },
        }

    monkeypatch.setattr(reader_module, "rpc_call", genuine_bad_request)
    with pytest.raises(ReadOnlyRpcError) as error:
        reader.scheduler_tasks(cursor="bad")
    assert error.value.code == "INVALID_REQUEST"


def test_real_temporary_owner_http_end_to_end_and_no_web_database_access(tmp_path):
    database_path = tmp_path / "research.duckdb"
    registry = Registry(database_path)
    try:
        _stable_socket_fixture(registry)
    finally:
        registry.close()

    socket_dir = tmp_path / "owner"
    socket_dir.mkdir(mode=0o700)
    socket_path = socket_dir / "research.sock"
    process = subprocess.Popen(
        [
            sys.executable,
            "-m",
            "quantsage_discovery.cli",
            "research",
            "owner",
            "serve",
            "--database",
            str(database_path),
            "--socket",
            str(socket_path),
        ],
        cwd=ROOT,
        text=True,
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
    )
    try:
        _wait_for_owner(process, socket_path, database_path)
        reader = RpcResearchReader(database_path, socket_path=socket_path)
        client = _client(reader)
        page = client.get("/scheduler?view=not_queued&task_kind=feature&tz=utc")
        assert page.status_code == 200, page.text[:1200]
        assert "run_feature_socket" in page.text
        assert "NOT_QUEUED" in page.text
        summary = client.get("/api/scheduler/summary")
        assert summary.status_code == 200
        assert summary.json()["data"]["task_counts"]["not_queued"] == 1
        assert "database" not in summary.json()["data"]["owner"]
        detail = client.get(
            "/api/scheduler/tasks/run_feature_socket"
        )
        assert detail.status_code == 200
        assert detail.json()["data"]["run_id"] == "run_feature_socket"
        assert "Registry" not in reader_module.__dict__
        assert "duckdb" not in reader_module.__dict__
    finally:
        _stop_owner(process)


def test_scheduler_templates_are_declared_as_package_data():
    pyproject = (ROOT / "pyproject.toml").read_text(encoding="utf-8")
    assert '"templates/scheduler/*.html"' in pyproject
    assert (ROOT / "src/module/webui/templates/scheduler/overview.html").is_file()
    assert (ROOT / "src/module/webui/templates/scheduler/detail.html").is_file()
    assert "static/*" in pyproject


def test_live_refresh_assets_and_hooks_are_local_and_complete():
    client = _client()
    overview = client.get("/scheduler?view=queued&tz=utc")
    assert overview.status_code == 200
    assert "/static/scheduler.js" in overview.text
    assert 'data-scheduler-page="overview"' in overview.text
    assert "data-scheduler-summary-region" in overview.text
    assert "data-scheduler-table-mount" in overview.text
    assert "data-scheduler-refresh" in overview.text
    assert "data-scheduler-pause" in overview.text
    assert "data-scheduler-live-status" in overview.text
    assert "本地脚本未运行；可手动刷新" in overview.text
    assert "data-owner-connection" in overview.text
    assert "data-owner-connection-dot" in overview.text
    assert "data-owner-connection-label" in overview.text
    assert 'data-scheduler-card="running"' in overview.text
    assert "data-owner-connected" in overview.text
    assert "data-scheduler-table-stale" in overview.text

    detail = client.get("/scheduler/tasks/run_event_running?section=stages&tz=utc")
    assert detail.status_code == 200
    assert "/static/scheduler.js" in detail.text
    assert 'data-scheduler-page="detail"' in detail.text
    assert 'data-scheduler-run-id="run_event_running"' in detail.text
    assert "data-scheduler-detail-header" in detail.text
    assert "data-scheduler-detail-live" in detail.text
    assert "data-detail-progress-count" in detail.text
    assert "data-detail-run-badge" in detail.text
    assert "data-detail-dispatch-badge" in detail.text
    assert "本地脚本未运行；可手动刷新" in detail.text
    assert detail.text.count(">research_only<") == 1
    assert detail.text.count(">availability_unverified<") == 1
    assert "data-scheduler-detail-stale" in detail.text
    assert "data-scheduler-refresh" in detail.text
    assert "data-scheduler-pause" in detail.text

    script = client.get("/static/scheduler.js")
    assert script.status_code == 200
    assert script.headers["content-type"].startswith("text/javascript")
    body = script.text
    assert "AbortController" in body
    assert "visibilitychange" in body
    assert "generation" in body
    assert "10_000" in body and "60_000" in body
    assert "setInterval" not in body
    assert "innerHTML" not in body
    assert "location.reload" not in body
    assert "/api/scheduler/summary" in body
    assert "/api/scheduler/tasks" in body
    assert "SCHEDULER_UNSUPPORTED" in body
    assert "setOwnerConnection" in body
    assert "data-detail-run-badge" in body
    assert "data-detail-dispatch-badge" in body

    css = client.get("/static/app.css")
    assert css.status_code == 200
    assert ".scheduler-live-status" in css.text
    assert ".stale-badge" in css.text
    assert ".detail-live-grid" in css.text
