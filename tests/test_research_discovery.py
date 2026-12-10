"""W01 acceptance tests for bounded Research Web UI discovery queries."""

from __future__ import annotations

import copy
import json
import signal
import socket
import subprocess
import sys
import time
import uuid
from pathlib import Path
from typing import Any

import pytest

from quantsage_discovery.core.registry import Registry
from quantsage_discovery.research import (
    QueryBudgetExceededError,
    QueryScopeTooLargeError,
    ResearchValidationError,
    UnknownReferenceError,
    business_windows,
    l2_primitives,
    statistical_windows,
)
from quantsage_discovery.research import discovery as discovery_module
from quantsage_discovery.research.service import ResearchService
from tests.research_execution_fixtures import make_execution_environment
from tests.research_fixtures import make_source_fixture, make_study_document
from tests.research_planning_fixtures import (
    make_plan_request,
    make_planning_study_document,
    split_ref_from_fixture,
)

REPO_ROOT = Path(__file__).resolve().parents[1]
STUDY_ID = "planning_study"
SOURCE_REF = "planning_source@1"
FEATURE_SET_REF = "planning_features@1"
RPC_SCHEMA = "research_rpc_v1"
RPC_ACTOR = {"kind": "agent", "id": "webui-w01"}


def _backlog() -> list[dict[str, Any]]:
    return [{
        "feature_set_ref": FEATURE_SET_REF,
        "item_id": "quote",
        "priority": 1,
        "state": "active",
        "reason": "Finite W01 discovery acceptance target.",
    }]


def _paginate(call, *, limit: int) -> list[dict[str, Any]]:
    items: list[dict[str, Any]] = []
    cursor = None
    while True:
        page = call(limit=limit, cursor=cursor)
        assert set(page) == {
            "schema_version", "items", "next_cursor", "truncated", "queried_at",
        }
        assert page["queried_at"]
        items.extend(page["items"])
        if not page["truncated"]:
            assert page["next_cursor"] is None
            return items
        assert page["next_cursor"]
        cursor = page["next_cursor"]


def _prepare_runnable_study(service: ResearchService, request: dict[str, Any]) -> None:
    study = service.get_study(STUDY_ID)
    study = service.update_study(
        STUDY_ID,
        {"backlog": _backlog()},
        expected_revision=study["revision"],
        actor=RPC_ACTOR,
        reason="Declare one finite W01 discovery target.",
    )
    request["study_revision"] = study["revision"]
    request["selected_item_ids"] = ["quote"]


def _execute(service: ResearchService, request: dict[str, Any], key: str) -> dict[str, Any]:
    plan = service.plan_run(request)
    submitted = service.submit_run(
        request, request_key=key, expected_plan_hash=plan["plan_hash"],
    )
    return service.execute_run(submitted["run_id"])


def _result_ref(run: dict[str, Any]) -> str:
    work = next(
        item for item in run["item_executions"] if "quote" in item.get("item_ids", [])
    )
    assert len(work["result_refs"]) == 1
    return work["result_refs"][0]


def test_empty_registry_builtin_catalog_horizons_and_environment_are_honest(tmp_path):
    registry = Registry(tmp_path / "research.duckdb")
    try:
        service = ResearchService(registry)
        providers = _paginate(
            lambda **page: service.list_capabilities(
                category="provider", **page,
            ),
            limit=2,
        )
        expected_providers = {
            f"{module.provider_document()['provider_id']}@"
            f"{module.provider_document()['version']}"
            for module in (l2_primitives, business_windows, statistical_windows)
        }
        assert {item["ref"] for item in providers} == expected_providers
        assert all(item["registration_status"] == "unregistered" for item in providers)

        metrics = _paginate(
            lambda **page: service.list_capabilities(category="metric", **page),
            limit=7,
        )
        expected_metrics = {
            f"{item['metric_id']}@{item['version']}"
            for item in statistical_windows.metric_documents()
        }
        assert {item["ref"] for item in metrics} == expected_metrics
        assert len(metrics) == 47
        assert sum(item["kind"] == "descriptive" for item in metrics) == 17
        assert sum(item["kind"] == "catch22" for item in metrics) == 22
        assert sum(item["kind"] == "tsfeatures" for item in metrics) == 8
        assert all(item["implementation_status"] == "ready" for item in metrics)
        assert all(item["backend_status"]["status"] == "unknown" for item in metrics)

        templates = _paginate(
            lambda **page: service.list_capabilities(category="template", **page),
            limit=100,
        )
        assert sum(
            item["origin_ref"].endswith("snapshot_catalog_entries")
            for item in templates
        ) == len(l2_primitives.snapshot_catalog_entries())
        assert sum(
            item["origin_ref"].endswith("business_catalog_entries")
            for item in templates
        ) == len(business_windows.business_catalog_entries())
        assert any(item["status"] == "pending_semantics" for item in templates)

        horizons = service.list_capabilities(category="horizon", limit=100)["items"]
        business = [
            item for item in horizons if item["kind"] == "business_lookback"
        ]
        assert {
            item["document"]["value"] for item in business
        } == set(business_windows.LOOKBACKS)
        roles = {item["document"]["role"] for item in horizons}
        assert {
            "business_lookback", "statistical_window", "sampling_interval",
            "evaluation_stride", "future_response_horizon",
        } == roles
        future = next(
            item for item in horizons
            if item["kind"] == "future_response_horizon"
        )
        assert future["status"] == "unavailable"
        assert future["document"]["domain"]["kind"] == "unsupported"

        before = service.get_environment()
        assert before["probe"] is False
        assert all(item["status"] == "unknown" for item in before["items"])
        after = service.get_environment(probe=True)
        assert after["probe"] is True
        assert after["checked_at"]
        assert {
            item["backend_id"]: item["status"] for item in after["items"]
        } == {
            "python_descriptive": "available",
            "python_catch22": "available",
            "r_tsfeatures": "available",
        }
        catch22 = service.list_capabilities(
            category="metric", kind="catch22", q="f1ecac", limit=10,
        )
        assert [item["id"] for item in catch22["items"]] == ["c22.CO_f1ecac"]
        assert all(
            item["backend_status"]["status"] == "available"
            for item in catch22["items"]
        )
    finally:
        registry.close()


def test_registered_pending_and_mismatched_capabilities_stay_separate(tmp_path):
    registry, service, _, _, _ = make_execution_environment(tmp_path)
    try:
        registered_metric = service.list_capabilities(
            category="metric", q="metric_mean", origin="registered", limit=10,
        )["items"]
        assert len(registered_metric) == 1
        assert registered_metric[0]["ref"] == "metric_mean@pycatch22-0.4.5"
        assert registered_metric[0]["registration_status"] == "registered"
        assert registered_metric[0]["backend_status"]["status"] == "unknown"

        pending = service.register_template({
            **service.get_template("scaled_value@1"),
            "template_id": "custom_pending",
            "version": 1,
            "status": "pending_semantics",
            "reason": "Fixture semantics remain pending.",
        })
        pending_page = service.list_capabilities(
            q=pending["template_id"], status="pending_semantics", limit=10,
        )
        assert [item["ref"] for item in pending_page["items"]] == ["custom_pending@1"]
        assert pending_page["items"][0]["registration_status"] == "registered"
        assert pending_page["items"][0]["origin"] == "registered"

        service.register_provider(l2_primitives.provider_document())
        builtin = next(
            item for item in l2_primitives.primitive_template_documents()
            if item["template_id"] == "l2_mid"
        )
        changed = copy.deepcopy(builtin)
        changed["name"] = "Local conflicting L2 mid definition"
        service.register_template(changed)
        compared = service.list_capabilities(
            category="template", q="l2_mid", limit=10,
        )["items"]
        assert len(compared) == 1
        assert compared[0]["origin"] == "builtin"
        assert compared[0]["registration_status"] == "mismatch"
        assert compared[0]["registered_definition_hash"] != compared[0]["definition_hash"]
    finally:
        registry.close()


def test_study_keyset_pagination_filters_and_cursor_binding(tmp_path):
    registry = Registry(tmp_path / "research.duckdb")
    try:
        service = ResearchService(registry)
        source = make_source_fixture(tmp_path / "source")
        service.register_source(source.document)
        registered_source_ref = (
            f"{source.document['source_id']}@{source.document['version']}"
        )
        for index in range(105):
            study = make_study_document(study_id=f"study_{index:03d}")
            if index % 2:
                study["status"] = "paused"
            service.create_study(study)

        first = service.list_studies(limit=40)
        assert len(first["items"]) == 40
        assert first["truncated"] is True
        assert first["next_cursor"]
        seen = _paginate(
            lambda **page: service.list_studies(**page),
            limit=40,
        )
        assert len(seen) == 105
        assert len({item["study_id"] for item in seen}) == 105
        assert [item["study_id"] for item in seen] == sorted(
            item["study_id"] for item in seen
        )
        assert all(item["status"] == "active" for item in seen if int(
            item["study_id"].removeprefix("study_")
        ) % 2 == 0)

        paused = _paginate(
            lambda **page: service.list_studies(status="paused", **page),
            limit=17,
        )
        assert len(paused) == 52
        assert all(item["status"] == "paused" for item in paused)
        assert len(service.list_studies(q="104")["items"]) == 1
        assert len(service.list_studies(
            source_ref=registered_source_ref, limit=100,
        )["items"]) == 100

        with pytest.raises(ResearchValidationError, match="does not match this query"):
            service.list_studies(status="paused", cursor=first["next_cursor"])
        with pytest.raises(ResearchValidationError, match="malformed|signature"):
            service.list_studies(cursor="not-a-cursor")
        with pytest.raises(ResearchValidationError, match="at most 128"):
            service.list_studies(q="x" * 129)
        with pytest.raises(ResearchValidationError, match="1 through 100"):
            service.list_studies(limit=101)
    finally:
        registry.close()


def test_source_study_set_run_filters_history_and_time_validation(tmp_path):
    registry, service, _, _, request = make_execution_environment(tmp_path)
    try:
        _prepare_runnable_study(service, request)
        run = _execute(service, request, "discovery-list-run")

        source_page = service.list_sources(q="synthetic")
        assert [item["source_ref"] for item in source_page["items"]] == [SOURCE_REF]
        source = source_page["items"][0]
        assert source["coverage"]["partition_count"] == 3
        assert source["quality_limitations"]["availability_unknown"] is True

        studies = service.list_studies(q="order-book", source_ref=SOURCE_REF)
        assert [item["study_id"] for item in studies["items"]] == [STUDY_ID]
        assert studies["items"][0]["revision"] == 2
        history = _paginate(
            lambda **page: service.list_study_history(study_id=STUDY_ID, **page),
            limit=1,
        )
        assert [item["revision"] for item in history] == [2, 1]

        sets = service.list_feature_sets(
            q="planning", study_id=STUDY_ID, status="frozen",
        )
        assert [item["feature_set_ref"] for item in sets["items"]] == [FEATURE_SET_REF]
        assert sets["items"][0]["item_count"] == 3
        assert sets["items"][0]["resolved_output_count"] == 4

        runs = service.list_research_runs(
            study_id=STUDY_ID,
            feature_set_ref=FEATURE_SET_REF,
            status="COMPLETE",
            source_ref=SOURCE_REF,
            instrument_id="SYNTH2406",
            start="2024-06-03T13:09:00+00:00",
            end="2024-06-03T13:12:00+00:00",
        )
        assert [item["run_id"] for item in runs["items"]] == [run["run_id"]]
        assert runs["items"][0]["scope"]["session_filter"] == ["night"]

        empty = service.list_research_runs(
            feature_set_ref=FEATURE_SET_REF,
            start="2025-01-01T00:00:00+00:00",
            end="2025-01-02T00:00:00+00:00",
        )
        assert empty["items"] == []
        with pytest.raises(ResearchValidationError, match="supplied together"):
            service.list_research_runs(start="2025-01-01T00:00:00+00:00")
        with pytest.raises(ResearchValidationError, match="timezone offset"):
            service.list_research_runs(
                start="2025-01-01T00:00:00", end="2025-01-02T00:00:00",
            )
        with pytest.raises(ResearchValidationError, match="earlier"):
            service.list_research_runs(
                start="2025-01-02T00:00:00+00:00",
                end="2025-01-01T00:00:00+00:00",
            )
    finally:
        registry.close()


def test_lineage_preserves_true_producer_and_current_study_cache_consumer(tmp_path):
    registry, service, source, _, request = make_execution_environment(tmp_path)
    try:
        _prepare_runnable_study(service, request)
        producer_run = _execute(service, request, "lineage-producer")
        consumer_run = _execute(service, request, "lineage-consumer")
        result_id = _result_ref(producer_run)
        assert _result_ref(consumer_run) == result_id

        lineage = service.result_lineage(
            result_id=result_id, study_id=STUDY_ID,
        )
        assert lineage["result_id"] == result_id
        assert lineage["producer"]["run_id"] == producer_run["run_id"]
        assert lineage["producer"]["study_id"] == STUDY_ID
        assert lineage["producer"]["source_refs"] == [SOURCE_REF]
        assert lineage["producer"]["split_ref"]["split_id"] == "synthetic_train_v1"
        assert lineage["result"]["source_ref"] == SOURCE_REF
        assert lineage["result"]["split_ref"]["split_id"] == "synthetic_train_v1"
        assert lineage["result"]["input_result_refs"] == []
        assert len(lineage["items"]) == 1
        consumer = lineage["items"][0]
        assert consumer["consumer_run_id"] == consumer_run["run_id"]
        assert consumer["consumer_study_id"] == STUDY_ID
        assert consumer["relation"] == "CACHED"
        assert consumer["source_refs"] == [SOURCE_REF]
        assert consumer["split_ref"]["split_id"] == "synthetic_train_v1"

        other_study = make_planning_study_document(study_id="other_study")
        other_study["backlog"] = _backlog()
        service.create_study(other_study)
        other_request = make_plan_request(
            split_ref_from_fixture(source),
            study_id="other_study",
            study_revision=1,
            source_refs=(SOURCE_REF,),
            feature_set_ref=FEATURE_SET_REF,
            selected_item_ids=["quote"],
            include_selection=True,
        )
        other_run = _execute(service, other_request, "lineage-other-study")
        assert _result_ref(other_run) == result_id
        other_lineage = service.result_lineage(
            result_id=result_id, study_id="other_study",
        )
        assert other_lineage["producer"]["study_id"] == STUDY_ID
        assert len(other_lineage["items"]) == 1
        assert other_lineage["items"][0]["consumer_study_id"] == "other_study"
        assert other_lineage["items"][0]["relation"] == "CACHED"
        planning_lineage = service.result_lineage(
            result_id=result_id, study_id=STUDY_ID,
        )
        assert {
            item["consumer_run_id"] for item in planning_lineage["items"]
        } == {consumer_run["run_id"]}

        with pytest.raises(UnknownReferenceError):
            service.result_lineage(result_id="result_missing", study_id=STUDY_ID)
        with pytest.raises(UnknownReferenceError):
            service.result_lineage(result_id=result_id, study_id="study_missing")
    finally:
        registry.close()


def test_registered_feature_search_is_case_insensitive_and_cursor_bound(tmp_path):
    registry, service, _, _, _ = make_execution_environment(tmp_path)
    try:
        initial = service.list_features({"kind": "primitive", "step": 3})
        assert initial
        target = initial[0]
        feature_id = target["feature_id"]
        name_fragment = target["name"][:8]

        by_id = service.list_feature_page({"q": feature_id.upper()}, limit=100)
        assert [item["feature_id"] for item in by_id["items"]] == [feature_id]
        by_name = service.list_features({"q": name_fragment.casefold()})
        assert feature_id in {item["feature_id"] for item in by_name}

        paged = service.list_feature_page(limit=1)
        assert paged["next_cursor"]
        with pytest.raises(ResearchValidationError, match="does not match this query"):
            service.list_feature_page(
                {"q": feature_id}, limit=1, cursor=paged["next_cursor"]
            )
        with pytest.raises(ResearchValidationError, match="at most 128"):
            service.list_feature_page({"q": "x" * 129})
    finally:
        registry.close()


def test_coverage_partition_budget_and_error_codes_are_owner_side(tmp_path, monkeypatch):
    registry, service, _, _, request = make_execution_environment(tmp_path)
    try:
        _prepare_runnable_study(service, request)
        source = service.get_source(SOURCE_REF)
        scope = {
            "instruments": source["instruments"],
            "start": "2024-06-02T21:00:00+08:00",
            "end": "2024-06-05T02:30:00+08:00",
            "session_filter": ["night"],
        }
        monkeypatch.setattr(discovery_module, "MAX_PAGE_SIZE", 100)
        from quantsage_discovery.research import queries as queries_module

        monkeypatch.setattr(queries_module, "_MAX_COVERAGE_PARTITIONS", 1)
        with pytest.raises(QueryScopeTooLargeError) as error:
            service.study_coverage(
                STUDY_ID,
                revision=request["study_revision"],
                source_refs=[SOURCE_REF],
                scope=scope,
                feature_set_ref=FEATURE_SET_REF,
                verify=False,
            )
        assert error.value.code == "QUERY_SCOPE_TOO_LARGE"
        assert error.value.details["estimated_partitions"] == 3
        assert error.value.details["maximum_partitions"] == 1
        assert QueryBudgetExceededError.code == "QUERY_BUDGET_EXCEEDED"
    finally:
        registry.close()


def _rpc_call(database: Path, socket_path: Path, method: str,
              params: dict[str, Any]) -> dict[str, Any]:
    request_id = uuid.uuid4().hex
    payload = json.dumps({
        "schema_version": RPC_SCHEMA,
        "request_id": request_id,
        "database": str(database.resolve()),
        "method": method,
        "params": params,
    }, separators=(",", ":"), allow_nan=False).encode() + b"\n"
    with socket.socket(socket.AF_UNIX, socket.SOCK_STREAM) as client:
        client.settimeout(8)
        client.connect(str(socket_path))
        client.sendall(payload)
        response = bytearray()
        while b"\n" not in response:
            block = client.recv(65_536)
            if not block:
                break
            response.extend(block)
    assert response.endswith(b"\n")
    envelope = json.loads(response.split(b"\n", 1)[0])
    assert envelope["schema_version"] == RPC_SCHEMA
    assert envelope["request_id"] == request_id
    return envelope


def test_new_queries_cross_real_owner_socket_and_reject_unknown_fields(tmp_path):
    workspace = tmp_path / "rpc"
    registry = Registry(workspace / "research.duckdb")
    registry.close()
    socket_path = workspace / "socket" / "owner.sock"
    socket_path.parent.mkdir(mode=0o700)
    owner = subprocess.Popen(
        [
            sys.executable,
            "-m",
            "quantsage_discovery.cli",
            "research",
            "owner",
            "serve",
            "--database",
            str(workspace / "research.duckdb"),
            "--socket",
            str(socket_path),
        ],
        cwd=REPO_ROOT,
        text=True,
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
    )
    try:
        deadline = time.monotonic() + 10
        while time.monotonic() < deadline:
            if owner.poll() is not None:
                stdout, stderr = owner.communicate(timeout=1)
                pytest.fail(f"owner exited early: {stdout}\n{stderr}")
            if socket_path.exists():
                try:
                    ready = _rpc_call(
                        workspace / "research.duckdb",
                        socket_path,
                        "catalog.environment.get",
                        {"probe": False},
                    )
                except OSError:
                    time.sleep(0.02)
                    continue
                if ready["ok"]:
                    break
            time.sleep(0.02)
        else:
            pytest.fail("owner socket did not become ready")

        requests = (
            ("catalog.capabilities.list", {"category": "horizon", "limit": 20}),
            ("sources.list", {"limit": 20}),
            ("studies.list", {"limit": 20}),
            ("feature_sets.list", {"limit": 20}),
            ("runs.list", {"limit": 20}),
            ("catalog.environment.get", {"probe": False}),
            ("catalog.environment.get", {"probe": True}),
        )
        for method, params in requests:
            response = _rpc_call(
                workspace / "research.duckdb", socket_path, method, params,
            )
            assert response["ok"] is True, (method, response)
            assert "queried_at" in response["data"] or "items" in response["data"]

        invalid = _rpc_call(
            workspace / "research.duckdb",
            socket_path,
            "studies.list",
            {"unknown_filter": "bad"},
        )
        assert invalid["ok"] is False
        assert invalid["error"]["code"] == "INVALID_REQUEST"
        assert invalid["error"]["details"]["unknown"] == ["unknown_filter"]

        sql = _rpc_call(
            workspace / "research.duckdb",
            socket_path,
            "sql.query",
            {"sql": "select 1"},
        )
        assert sql["ok"] is False
        assert sql["error"]["code"] == "INVALID_REQUEST"

        history = _rpc_call(
            workspace / "research.duckdb",
            socket_path,
            "studies.history",
            {"study_id": "missing_study"},
        )
        assert history["ok"] is False
        assert history["error"]["code"] == "UNKNOWN_REF"

        lineage = _rpc_call(
            workspace / "research.duckdb",
            socket_path,
            "results.lineage",
            {"result_id": "missing_result", "study_id": "missing_study"},
        )
        assert lineage["ok"] is False
        assert lineage["error"]["code"] == "UNKNOWN_REF"
    finally:
        if owner.poll() is None:
            owner.send_signal(signal.SIGTERM)
            try:
                owner.wait(timeout=5)
            except subprocess.TimeoutExpired:
                owner.kill()
                owner.wait(timeout=5)
        assert not socket_path.exists()
