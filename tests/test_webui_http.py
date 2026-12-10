"""W02 HTTP, catalog-page, error, and packaging-facing tests."""

from __future__ import annotations

import time

import pytest
from fastapi.testclient import TestClient

from module.webui import cli as cli_module
from module.webui import reader as reader_module
from module.webui.app import create_app
from module.webui.feature_guide import FEATURE_GUIDES, METRIC_GUIDES, feature_guide
from module.webui.reader import (
    ReadOnlyRpcError,
    RpcResearchReader,
    bounded_request_deadline,
)
from quantsage_discovery.research import (
    business_windows,
    l2_primitives,
    statistical_windows,
)
from tests.webui_fixtures import FakeReader, OfflineReader


def _client(reader=None) -> TestClient:
    return TestClient(
        create_app(reader or FakeReader(), enforce_host=False),
        base_url="http://localhost",
    )


def test_catalog_pages_render_real_reader_contracts_and_local_assets():
    reader = FakeReader()
    client = _client(reader)
    paths = (
        "/",
        "/features?tab=templates",
        "/features?tab=registered",
        "/calculators",
        "/horizons",
        "/datasets",
        "/datasets/synthetic_l2%402",
        "/studies",
        "/studies/fixture_study",
        "/feature-sets",
        "/feature-sets/fixture_set%401",
        "/runs/run_fixture",
        "/features/feature_obi%401",
    )
    for path in paths:
        response = client.get(path)
        assert response.status_code == 200, (path, response.text[:800])
        assert "QuantSage" in response.text
        assert "cdn." not in response.text
        assert "https://" not in response.text
        assert response.headers["cache-control"] == "no-store"
        assert response.headers["x-request-id"]
        assert "default-src 'self'" in response.headers["content-security-policy"]

    css = client.get("/static/app.css")
    assert css.status_code == 200
    assert "--accent" in css.text
    js = client.get("/static/app.js")
    assert js.status_code == 200
    assert "data-probe-environment" in js.text


def test_features_render_latex_formulas_meanings_and_local_katex():
    client = _client()

    page = client.get("/features?tab=templates")
    assert page.status_code == 200
    assert "含义 / LaTeX 公式" in page.text
    assert "data-latex=" in page.text
    assert 'data-formula-toggle' in page.text
    assert 'colspan="6"' in page.text
    assert "LATEX FORMULA · FULL WIDTH" in page.text
    assert "operatorname{OBI}" in page.text
    assert "指标含义" not in page.text
    assert "/static/katex/katex.min.css" in page.text
    assert "/static/katex/katex.min.js" in page.text
    assert "/static/katex/auto-render.min.js" in page.text
    assert "/static/formula-render.js" in page.text
    assert "cdn." not in page.text
    assert "https://" not in page.text

    detail = client.get("/features/feature_obi%401")
    assert detail.status_code == 200
    assert "指标含义：" in detail.text
    assert "公式与阅读方式" in detail.text
    assert "data-latex=" in detail.text
    assert "当前实例参数" not in detail.text

    calculator = client.get("/calculators")
    assert calculator.status_code == 200
    assert "自相关函数衰减到阈值以下所需的尺度" in calculator.text
    assert "data-latex=" in calculator.text

    katex = client.get("/static/katex/katex.min.js")
    assert katex.status_code == 200
    assert "KaTeX" in katex.text
    renderer = client.get("/static/formula-render.js")
    assert renderer.status_code == 200
    assert "window.katex.render" in renderer.text
    assert "begin{gathered}" in renderer.text


def test_feature_guides_cover_the_complete_builtin_catalog_without_name_guessing():
    feature_ids = {
        document["template_id"]
        for document in (
            *l2_primitives.primitive_template_documents(),
            *business_windows.business_template_documents(),
            statistical_windows.statistical_template_document(),
        )
    }
    metric_ids = {
        document["metric_id"]
        for document in statistical_windows.metric_documents()
    }
    assert set(FEATURE_GUIDES) == feature_ids
    assert set(METRIC_GUIDES) == metric_ids
    for guide in (*FEATURE_GUIDES.values(), *METRIC_GUIDES.values()):
        assert guide["meaning"]
        assert guide["formula_latex"]
        assert guide["source_ref"]

    unknown = feature_guide({"template_id": "private_custom_formula@1"})
    assert unknown["available"] is False
    assert unknown["formula_latex"] is None
    assert "不根据名称猜测" in unknown["explanation"]


def test_home_environment_probe_and_api_envelopes():
    reader = FakeReader()
    client = _client(reader)
    page = client.get("/")
    assert "python_catch22" in page.text
    assert "检查后端" in page.text

    capabilities = client.get("/api/v1/capabilities?category=metric&kind=catch22")
    assert capabilities.status_code == 200
    payload = capabilities.json()
    assert payload["data"]["schema_version"] == "capability_page_v1"
    assert payload["data"]["items"][0]["implementation_status"] == "ready"
    assert payload["data"]["items"][0]["registration_status"] == "registered"
    assert payload["data"]["items"][0]["backend_status"]["status"] == "unknown"
    assert payload["meta"]["request_id"]
    assert payload["meta"]["queried_at"]

    probe = client.post("/api/v1/environment/check", json={})
    assert probe.status_code == 200
    assert probe.json()["data"]["probe"] is True
    assert reader.probed is True


def test_unknown_fields_and_invalid_detail_have_stable_errors():
    client = _client()
    unknown = client.get("/api/v1/studies?not_a_filter=value")
    assert unknown.status_code == 422
    error = unknown.json()["error"]
    assert error["code"] == "INVALID_REQUEST"
    assert error["details"]["unknown"] == ["not_a_filter"]
    assert unknown.json()["meta"]["request_id"]

    missing = client.get("/api/v1/studies/missing_study")
    assert missing.status_code == 404
    assert missing.json()["error"]["code"] == "UNKNOWN_REF"

    invalid_body = client.post(
        "/api/v1/environment/check",
        json={"unexpected": True},
    )
    assert invalid_body.status_code == 422
    assert invalid_body.json()["error"]["details"]["unknown"] == ["unexpected"]

    invalid_tab = client.get("/studies/fixture_study?tab=not-real")
    assert invalid_tab.status_code == 422
    assert "INVALID_REQUEST" in invalid_tab.text


def test_owner_offline_is_503_not_empty_result():
    client = _client(OfflineReader())
    page = client.get("/")
    assert page.status_code == 503
    assert "OWNER_UNAVAILABLE" in page.text
    assert "owner 离线" in page.text
    assert "request_id" in page.text

    api = client.get("/api/v1/environment")
    assert api.status_code == 503
    assert api.json()["error"]["retryable"] is True


def test_pagination_deep_links_and_output_escaping():
    reader = FakeReader()
    base_sources = reader.sources

    def truncated_sources(**filters):
        result = base_sources(**filters)
        result["truncated"] = True
        result["next_cursor"] = "opaque-next"
        return result

    reader.sources = truncated_sources
    client = _client(reader)
    page = client.get("/datasets?q=synthetic&limit=1")
    assert page.status_code == 200
    assert "opaque-next" in page.text
    assert "Fixture Treasury L2 &lt;unsafe&gt;" in page.text
    assert "Fixture Treasury L2 <unsafe>" not in page.text


def test_host_middleware_and_loopback_cli_validation():
    strict = TestClient(create_app(FakeReader()), base_url="http://evil.example")
    response = strict.get("/")
    assert response.status_code == 400
    testserver = TestClient(create_app(FakeReader()), base_url="http://testserver")
    assert testserver.get("/").status_code == 400
    lan = TestClient(
        create_app(FakeReader(), allowed_hosts=["192.168.1.102"]),
        base_url="http://192.168.1.102",
    )
    assert lan.get("/").status_code == 200

    from module.webui.cli import build_parser

    args = build_parser().parse_args(
        [
            "--database",
            "/tmp/research.duckdb",
            "--host",
            "127.0.0.1",
            "--port",
            "8765",
        ]
    )
    assert args.host == "127.0.0.1"
    with pytest.raises(SystemExit) as error:
        cli_module.main(
            [
                "--database",
                "/tmp/research.duckdb",
                "--host",
                "0.0.0.0",
            ]
        )
    assert error.value.code == 2


def test_rpc_adapter_only_uses_explicit_methods_and_maps_owner_errors(
    monkeypatch,
    tmp_path,
):
    calls = []

    def fake_call(database, method, params, *, socket_path, timeout):
        calls.append(
            {
                "database": database,
                "method": method,
                "params": params,
                "socket_path": socket_path,
                "timeout": timeout,
            }
        )
        return {
            "schema_version": "research_rpc_v1",
            "request_id": "owner-request",
            "ok": True,
            "data": {"items": [], "queried_at": "2026-11-08T00:00:00+00:00"},
            "error": None,
        }

    monkeypatch.setattr(reader_module, "rpc_call", fake_call)
    reader = RpcResearchReader(
        tmp_path / "research.duckdb",
        socket_path=tmp_path / "owner.sock",
    )
    page = reader.studies(q="fixture", limit=7)
    assert page["items"] == []
    assert calls[0]["method"] == "studies.list"
    assert calls[0]["params"] == {"q": "fixture", "limit": 7}
    assert calls[0]["timeout"] <= 30

    def rejected_call(database, method, params, *, socket_path, timeout):
        return {
            "schema_version": "research_rpc_v1",
            "request_id": "owner-request",
            "ok": False,
            "data": None,
            "error": {
                "code": "UNKNOWN_REF",
                "message": "unknown Study",
                "details": {"study_id": "missing"},
                "retryable": False,
            },
        }

    monkeypatch.setattr(reader_module, "rpc_call", rejected_call)
    with pytest.raises(ReadOnlyRpcError) as error:
        reader.get_study("missing")
    assert error.value.code == "UNKNOWN_REF"
    assert error.value.owner_request_id == "owner-request"
    assert error.value.details == {"study_id": "missing"}


def test_cli_wires_database_into_rpc_reader_not_reader_positional_argument(
    monkeypatch,
    tmp_path,
):
    captured = {}

    def fake_run(app, *, host, port, log_level):
        captured.update(app=app, host=host, port=port, log_level=log_level)

    monkeypatch.setattr(cli_module.uvicorn, "run", fake_run)
    database = (tmp_path / "research.duckdb").resolve()
    socket_path = (tmp_path / "owner.sock").resolve()
    exit_code = cli_module.main(
        [
            "--database",
            str(database),
            "--socket",
            str(socket_path),
        ]
    )
    assert exit_code == 0
    assert isinstance(captured["app"].state.reader, RpcResearchReader)
    assert captured["app"].state.reader.database == database
    assert captured["app"].state.reader.socket_path == socket_path
    assert captured["host"] == "127.0.0.1"
    assert captured["port"] == 8765


def test_rpc_reader_applies_cumulative_request_deadline(monkeypatch, tmp_path):
    def slow_call(database, method, params, *, socket_path, timeout):
        time.sleep(0.02)
        return {
            "schema_version": "research_rpc_v1",
            "request_id": "owner-request",
            "ok": True,
            "data": {"items": [], "queried_at": "2026-11-08T00:00:00+00:00"},
            "error": None,
        }

    monkeypatch.setattr(reader_module, "rpc_call", slow_call)
    reader = RpcResearchReader(tmp_path / "research.duckdb")
    with bounded_request_deadline(0.03):
        reader.studies()
        with pytest.raises(ReadOnlyRpcError) as error:
            reader.studies()
    assert error.value.code == "REQUEST_TIMEOUT"
    assert error.value.retryable is True
