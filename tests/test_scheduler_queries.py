"""S01 unified Scheduler query and projection tests."""

from __future__ import annotations

import json

import pytest

from quantsage_discovery.core import Registry
from quantsage_discovery.research.errors import QueryBudgetExceededError, ResearchValidationError
from quantsage_discovery.research.scheduler_queries import (
    InvalidCursorError,
    SchedulerQueries,
)


def _insert_run(
    registry: Registry,
    run_id: str,
    *,
    task_kind: str | None,
    run_status: str,
    created_at: str,
    research_study_id: str | None = None,
    graph: dict | None = None,
    graph_json: str | None = None,
) -> None:
    if graph_json is None:
        graph_json = json.dumps(
            graph if graph is not None else (
                {"task_kind": task_kind} if task_kind is not None else {}
            ),
            separators=(",", ":"),
        )

    def insert(connection):
        connection.execute(
            """
            INSERT INTO runs(
                run_id, config_json, config_hash, code_revision, graph_json,
                execution_json, status, created_at, updated_at, research_study_id
            ) VALUES(?, '{}', 'sha256:config', 'test-revision', ?, '{}', ?, ?, ?, ?)
            """,
            (
                run_id,
                graph_json,
                run_status,
                created_at,
                created_at,
                research_study_id,
            ),
        )

    registry._call(insert)


def _insert_queue(
    registry: Registry,
    run_id: str,
    *,
    status: str,
    task_kind: str,
    requested_at: str,
    attempt: int = 0,
) -> None:
    def insert(connection):
        connection.execute(
            """
            INSERT INTO research_dispatch_queue(
                run_id, status, requested_at, updated_at, attempt, error_json, task_kind
            ) VALUES(?, ?, ?, ?, ?, NULL, ?)
            """,
            (run_id, status, requested_at, requested_at, attempt, task_kind),
        )

    registry._call(insert)


def _fixture(registry: Registry) -> None:
    _insert_run(
        registry,
        "run_feature_queued",
        task_kind="feature",
        run_status="COMPLETE",
        created_at="2026-01-01T00:00:01+00:00",
    )
    _insert_queue(
        registry,
        "run_feature_queued",
        status="QUEUED",
        task_kind="feature",
        requested_at="2026-01-01T00:01:05+00:00",
    )
    registry.ensure_stage_run(
        run_id="run_feature_queued",
        stage_name="feature_stage_1",
        stage_version="1",
        partition={},
        stage_run_id="stage_feature_1",
        cache_key=None,
        config_hash=None,
        code_revision=None,
    )
    registry.ensure_stage_run(
        run_id="run_feature_queued",
        stage_name="feature_stage_2",
        stage_version="1",
        partition={"part": "b"},
        stage_run_id="stage_feature_2",
        cache_key=None,
        config_hash=None,
        code_revision=None,
    )
    registry._call(lambda connection: connection.execute(
        "UPDATE stage_runs SET status='RUNNING',attempt=3 "
        "WHERE stage_run_id='stage_feature_2'"
    ))

    _insert_run(
        registry,
        "run_event_running",
        task_kind="event",
        run_status="RUNNING",
        created_at="2026-01-01T00:00:02+00:00",
    )
    _insert_queue(
        registry,
        "run_event_running",
        status="RUNNING",
        task_kind="event",
        requested_at="2026-01-01T00:00:50+00:00",
        attempt=2,
    )
    _insert_run(
        registry,
        "run_composite_done",
        task_kind="composite",
        run_status="PARTIAL",
        created_at="2026-01-01T00:00:03+00:00",
    )
    _insert_queue(
        registry,
        "run_composite_done",
        status="DONE",
        task_kind="composite",
        requested_at="2026-01-01T00:00:40+00:00",
        attempt=1,
    )
    _insert_run(
        registry,
        "run_phenomenon_failed",
        task_kind="phenomenon",
        run_status="FAILED",
        created_at="2026-01-01T00:00:04+00:00",
    )
    _insert_queue(
        registry,
        "run_phenomenon_failed",
        status="FAILED",
        task_kind="phenomenon",
        requested_at="2026-01-01T00:00:30+00:00",
        attempt=1,
    )
    _insert_run(
        registry,
        "run_feature_unqueued",
        task_kind="feature",
        run_status="COMPLETE",
        created_at="2026-01-01T00:00:05+00:00",
    )
    _insert_run(
        registry,
        "run_event_registered",
        task_kind="event",
        run_status="REGISTERED",
        created_at="2026-01-01T00:00:06+00:00",
    )
    _insert_queue(
        registry,
        "run_orphan_queued",
        status="QUEUED",
        task_kind="feature",
        requested_at="2026-01-01T00:00:00+00:00",
    )
    _insert_run(
        registry,
        "run_event_mismatch",
        task_kind="event",
        run_status="RUNNING",
        created_at="2026-01-01T00:00:07+00:00",
    )
    _insert_queue(
        registry,
        "run_event_mismatch",
        status="QUEUED",
        task_kind="feature",
        requested_at="2026-01-01T00:00:00+00:00",
    )
    _insert_run(
        registry,
        "run_phenomenon_unknown_dispatch",
        task_kind="phenomenon",
        run_status="COMPLETE",
        created_at="2026-01-01T00:00:08+00:00",
    )
    _insert_queue(
        registry,
        "run_phenomenon_unknown_dispatch",
        status="CANCELLED",
        task_kind="phenomenon",
        requested_at="2026-01-01T00:00:20+00:00",
    )
    _insert_run(
        registry,
        "run_study_event",
        task_kind="event",
        run_status="RUNNING",
        created_at="2026-01-01T00:00:09+00:00",
        research_study_id="study_event",
    )
    _insert_queue(
        registry,
        "run_study_event",
        status="QUEUED",
        task_kind="event",
        requested_at="2026-01-01T00:02:00+00:00",
    )
    _insert_run(
        registry,
        "run_event_legacy",
        task_kind=None,
        run_status="COMPLETE",
        created_at="2026-01-01T00:00:10+00:00",
    )
    _insert_run(
        registry,
        "run_phenomenon_bad_graph",
        task_kind=None,
        run_status="COMPLETE",
        created_at="2026-01-01T00:00:11+00:00",
        graph_json="{not-json",
    )
    _insert_run(
        registry,
        "run_unknown_mismatch",
        task_kind=None,
        run_status="REGISTERED",
        created_at="2026-01-01T00:00:12+00:00",
        graph={"task_kind": "mystery"},
    )
    _insert_queue(
        registry,
        "run_unknown_mismatch",
        status="DONE",
        task_kind="event",
        requested_at="2026-01-01T00:00:10+00:00",
    )
    _insert_queue(
        registry,
        "run_orphan_unknown",
        status="DONE",
        task_kind="mystery",
        requested_at="2026-01-01T00:00:15+00:00",
    )
    _insert_run(
        registry,
        "run_falsification_excluded",
        task_kind="falsification",
        run_status="COMPLETE",
        created_at="2026-01-01T00:00:13+00:00",
    )


def _all_items(queries: SchedulerQueries, **kwargs):
    page = queries.list_tasks(limit=100, **kwargs)
    return {item["run_id"]: item for item in page["items"]}


def test_empty_registry_summary_and_page_do_not_create_tasks(tmp_path):
    with Registry(tmp_path / "empty.duckdb") as registry:
        queries = SchedulerQueries(registry)
        summary = queries.summary(owner={
            "connected": True,
            "owner_sampled_at": "2026-01-01T00:00:00+00:00",
            "execution_workers": 2,
            "active_tasks": {},
            "dispatch_capacity": 32,
            "recovery": {"phase": "READY"},
        })
        page = queries.list_tasks()
        assert summary["task_counts"]["total"] == 0
        assert summary["owner"]["connected"] is True
        assert summary["owner"]["capacity_used"] == 0
        assert summary["owner"]["active_tasks"] == {}
        assert page["items"] == []
        assert page["matched_count"] == 0
        assert page["truncated"] is False
        assert page["next_cursor"] is None
        assert registry._call(lambda connection: connection.execute(
            "SELECT count(*) FROM runs"
        ).fetchone()[0]) == 0
        assert registry._call(lambda connection: connection.execute(
            "SELECT count(*) FROM research_dispatch_queue"
        ).fetchone()[0]) == 0


def test_four_task_kinds_views_statuses_orphans_and_count_conservation(tmp_path):
    with Registry(tmp_path / "mixed.duckdb") as registry:
        _fixture(registry)
        queries = SchedulerQueries(registry)
        summary = queries.summary()
        assert summary["task_counts"] == {
            "total": 14,
            "not_queued": 4,
            "unknown": 1,
            "orphaned": 2,
        }
        assert summary["dispatch_counts"] == {
            "not_queued": 4,
            "queued": 4,
            "running": 1,
            "done": 3,
            "failed": 1,
            "unknown": 1,
        }
        assert summary["kind_counts"]["feature"]["total"] == 3
        assert summary["kind_counts"]["event"]["total"] == 6
        assert summary["kind_counts"]["composite"]["total"] == 1
        assert summary["kind_counts"]["phenomenon"]["total"] == 3
        assert summary["kind_counts"]["unknown"]["total"] == 1
        assert summary["task_counts"]["total"] == sum(
            summary["dispatch_counts"].values()
        )

        assert queries.list_tasks(view="running")["matched_count"] == 1
        assert queries.list_tasks(view="queued")["matched_count"] == 4
        assert queries.list_tasks(view="not_queued")["matched_count"] == 4
        assert queries.list_tasks(view="terminal")["matched_count"] == 4
        assert queries.list_tasks(task_kind="feature")["matched_count"] == 3
        assert queries.list_tasks(run_status="COMPLETE")["matched_count"] == 5
        assert queries.list_tasks(dispatch_status="UNKNOWN")["matched_count"] == 1
        assert queries.list_tasks(task_kind="feature", view="queued")["matched_count"] == 2
        assert queries.list_tasks(task_kind="feature", view="terminal")["matched_count"] == 0

        items = _all_items(queries)
        assert "run_falsification_excluded" not in items
        assert items["run_composite_done"]["run_status"] == "PARTIAL"
        assert items["run_composite_done"]["dispatch_status"] == "DONE"
        assert items["run_feature_unqueued"]["dispatch_status"] == "NOT_QUEUED"
        assert items["run_feature_unqueued"]["dispatch_attempt"] is None
        assert items["run_event_running"]["dispatch_attempt"] == 2
        assert items["run_study_event"]["task_kind"] == "event"
        assert items["run_event_legacy"]["task_kind"] == "event"
        assert items["run_phenomenon_bad_graph"]["task_kind"] == "phenomenon"
        assert "GRAPH_JSON_INVALID" in items["run_phenomenon_bad_graph"]["integrity_warnings"]
        assert "RUN_MISSING" in items["run_orphan_queued"]["integrity_warnings"]
        assert "KIND_MISMATCH" in items["run_event_mismatch"]["integrity_warnings"]
        assert "KIND_UNRECOGNIZED" in items["run_unknown_mismatch"]["integrity_warnings"]
        assert "UNKNOWN_DISPATCH_STATUS" in items[
            "run_phenomenon_unknown_dispatch"
        ]["integrity_warnings"]
        assert items["run_orphan_unknown"]["task_kind"] == "unknown"
        assert items["run_orphan_unknown"]["raw_task_kind"] == "mystery"
        assert items["run_feature_queued"]["stage_summary"] == {
            "stage_run_id": "stage_feature_2",
            "name": "feature_stage_2",
            "status": "RUNNING",
            "attempt": 3,
        }


def test_queue_position_is_global_before_filters_and_running_has_none(tmp_path):
    with Registry(tmp_path / "positions.duckdb") as registry:
        _fixture(registry)
        queries = SchedulerQueries(registry)
        all_queued = _all_items(queries, view="queued")
        assert all_queued["run_event_mismatch"]["queue_position"] == 1
        assert all_queued["run_orphan_queued"]["queue_position"] == 2
        assert all_queued["run_feature_queued"]["queue_position"] == 3
        assert all_queued["run_study_event"]["queue_position"] == 4

        feature_queued = _all_items(queries, view="queued", task_kind="feature")
        assert feature_queued["run_orphan_queued"]["queue_position"] == 2
        assert feature_queued["run_feature_queued"]["queue_position"] == 3
        running = _all_items(queries, view="running")
        assert running["run_event_running"]["queue_position"] is None


def test_explicit_falsification_is_not_reclassified_by_study_identity(tmp_path):
    with Registry(tmp_path / "unsupported-kind.duckdb") as registry:
        _insert_run(
            registry,
            "run_falsification_study",
            task_kind="falsification",
            run_status="COMPLETE",
            created_at="2026-01-01T00:00:00+00:00",
            research_study_id="study_falsification",
        )
        queries = SchedulerQueries(registry)
        page = queries.list_tasks()
        assert page["items"] == []
        assert page["matched_count"] == 0
        assert queries.summary()["task_counts"]["total"] == 0


def test_queue_positions_match_owner_claim_order(tmp_path):
    with Registry(tmp_path / "claim-order.duckdb") as registry:
        for index, requested_at in enumerate(
            (
                "2026-01-01T00:00:02+00:00",
                "2026-01-01T00:00:01+00:00",
                "2026-01-01T00:00:01+00:00",
            )
        ):
            run_id = f"run_claim_{index}"
            _insert_run(
                registry,
                run_id,
                task_kind="feature",
                run_status="COMPLETE",
                created_at="2026-01-01T00:00:00+00:00",
            )
            _insert_queue(
                registry,
                run_id,
                status="QUEUED",
                task_kind="feature",
                requested_at=requested_at,
            )
        queries = SchedulerQueries(registry)
        page = queries.list_tasks(view="queued", limit=10)
        browsed = [
            (item["queue_position"], item["run_id"]) for item in page["items"]
        ]
        claimed = registry.claim_research_tasks(limit=3)
        assert browsed == [
            (1, "run_claim_1"),
            (2, "run_claim_2"),
            (3, "run_claim_0"),
        ]
        assert [item["run_id"] for item in claimed] == [
            run_id for _position, run_id in browsed
        ]


def test_owner_active_evidence_is_independent_from_persisted_running(tmp_path):
    with Registry(tmp_path / "active.duckdb") as registry:
        _fixture(registry)
        queries = SchedulerQueries(registry)
        summary = queries.summary(owner={
            "connected": True,
            "owner_sampled_at": "2026-01-01T00:03:00+00:00",
            "execution_workers": 2,
            "active_tasks": {
                "run_event_running": "event",
                "run_feature_unqueued": "feature",
            },
            "dispatch_capacity": 32,
            "recovery": {
                "phase": "HISTORICAL_RECOVERY",
                "historical_complete": False,
                "error": {"code": "SCAN_WARNING", "message": "partial"},
                "pid": 123,
                "socket": "/private/owner.sock",
            },
        })
        owner = summary["owner"]
        assert summary["dispatch_counts"]["running"] == 1
        assert owner["active_count"] == 2
        assert owner["active_tasks"]["run_feature_unqueued"] == "feature"
        assert owner["capacity_used"] == 5
        assert owner["recovery"]["phase"] == "HISTORICAL_RECOVERY"
        assert "pid" not in owner["recovery"]
        assert "socket" not in owner["recovery"]
        assert "independently" in owner["consistency_note"]


def test_keyset_pagination_stable_ties_and_cursor_binding(tmp_path):
    with Registry(tmp_path / "pages.duckdb") as registry:
        for index in range(125):
            _insert_run(
                registry,
                f"run_page_{index:03d}",
                task_kind="feature",
                run_status="COMPLETE",
                created_at="2026-02-01T00:00:00+00:00",
            )
        queries = SchedulerQueries(registry)
        seen: list[str] = []
        cursor = None
        first_page = None
        while True:
            page = queries.list_tasks(task_kind="feature", limit=40, cursor=cursor)
            if first_page is None:
                first_page = page
            assert page["matched_count"] == 125
            seen.extend(item["run_id"] for item in page["items"])
            if not page["truncated"]:
                break
            cursor = page["next_cursor"]
            assert cursor
        assert len(seen) == 125
        assert len(set(seen)) == 125
        assert seen == sorted(seen, reverse=True)

        first_cursor = first_page["next_cursor"]
        with pytest.raises(InvalidCursorError):
            queries.list_tasks(task_kind="feature", limit=41, cursor=first_cursor)
        with pytest.raises(InvalidCursorError):
            queries.list_tasks(task_kind="event", limit=40, cursor=first_cursor)
        with pytest.raises(InvalidCursorError):
            queries.list_tasks(task_kind="feature", limit=40, cursor="not-a-cursor")


def test_literal_prefix_time_filter_and_invalid_arguments(tmp_path):
    with Registry(tmp_path / "filters.duckdb") as registry:
        _insert_run(
            registry,
            "run_literal_%_one",
            task_kind="feature",
            run_status="COMPLETE",
            created_at="2026-03-01T00:00:00+08:00",
        )
        _insert_run(
            registry,
            "run_literal_XA_one",
            task_kind="feature",
            run_status="COMPLETE",
            created_at="2026-03-02T00:00:00+00:00",
        )
        _insert_queue(
            registry,
            "run_orphan_time",
            status="QUEUED",
            task_kind="feature",
            requested_at="2026-03-01T00:00:00+00:00",
        )
        queries = SchedulerQueries(registry)
        literal = queries.list_tasks(run_id_prefix="run_literal_%_")
        assert [item["run_id"] for item in literal["items"]] == ["run_literal_%_one"]

        filtered = queries.list_tasks(
            created_from="2026-02-28T16:00:00+00:00",
            created_to="2026-03-01T16:00:01+00:00",
        )
        assert [item["run_id"] for item in filtered["items"]] == ["run_literal_%_one"]
        assert filtered["items"][0]["created_at"] == "2026-03-01T00:00:00+08:00"

        with pytest.raises(ResearchValidationError, match="mutually exclusive"):
            queries.list_tasks(run_id="a", run_id_prefix="b")
        with pytest.raises(ResearchValidationError, match="earlier"):
            queries.list_tasks(
                created_from="2026-03-02T00:00:00+00:00",
                created_to="2026-03-02T00:00:00+00:00",
            )
        with pytest.raises(ResearchValidationError, match="timezone"):
            queries.list_tasks(
                created_from="2026-03-01T00:00:00",
                created_to="2026-03-02T00:00:00",
            )
        with pytest.raises(ResearchValidationError):
            queries.list_tasks(view="waiting")
        with pytest.raises(ResearchValidationError):
            queries.list_tasks(task_kind="falsification")
        with pytest.raises(ResearchValidationError):
            queries.list_tasks(run_status="MYSTERY")
        with pytest.raises(ResearchValidationError):
            queries.list_tasks(dispatch_status="PENDING")
        with pytest.raises(ResearchValidationError):
            queries.list_tasks(limit=0)
        with pytest.raises(ResearchValidationError):
            queries.list_tasks(limit=101)


def test_browse_is_bounded_read_only_and_avoids_heavy_run_loaders(tmp_path, monkeypatch):
    with Registry(tmp_path / "readonly.duckdb") as registry:
        _fixture(registry)
        before = registry._call(lambda connection: (
            connection.execute(
                "SELECT run_id,status,updated_at FROM runs ORDER BY run_id"
            ).fetchall(),
            connection.execute(
                "SELECT run_id,status,attempt,updated_at FROM research_dispatch_queue "
                "ORDER BY run_id"
            ).fetchall(),
            connection.execute(
                "SELECT stage_run_id,status,attempt FROM stage_runs ORDER BY stage_run_id"
            ).fetchall(),
        ))

        def heavy(*_args, **_kwargs):
            raise AssertionError("Scheduler list must not call a heavy Run loader")

        monkeypatch.setattr(registry, "get_run", heavy)
        monkeypatch.setattr(registry, "get_run_stages", heavy)
        monkeypatch.setattr(registry, "get_research_dispatch", heavy)
        queries = SchedulerQueries(registry)
        page = queries.list_tasks(limit=5)
        summary = queries.summary()
        assert page["matched_count"] == 14
        assert summary["task_counts"]["total"] == 14
        after = registry._call(lambda connection: (
            connection.execute(
                "SELECT run_id,status,updated_at FROM runs ORDER BY run_id"
            ).fetchall(),
            connection.execute(
                "SELECT run_id,status,attempt,updated_at FROM research_dispatch_queue "
                "ORDER BY run_id"
            ).fetchall(),
            connection.execute(
                "SELECT stage_run_id,status,attempt FROM stage_runs ORDER BY stage_run_id"
            ).fetchall(),
        ))
        assert after == before


def test_query_budget_exceeded_is_stable(tmp_path, monkeypatch):
    with Registry(tmp_path / "budget.duckdb") as registry:
        queries = SchedulerQueries(registry, budget_seconds=2)
        ticks = iter([0.0, 3.0])
        monkeypatch.setattr(
            "quantsage_discovery.research.scheduler_queries.time.monotonic",
            lambda: next(ticks),
        )
        with pytest.raises(QueryBudgetExceededError) as error:
            queries.summary()
        assert error.value.code == "QUERY_BUDGET_EXCEEDED"


def test_query_budget_interrupts_owner_database_work(tmp_path):
    with Registry(tmp_path / "interrupt.duckdb") as registry:
        queries = SchedulerQueries(registry, budget_seconds=0.05)

        def slow_query(connection):
            return connection.execute(
                "SELECT sum(range) FROM range(1000000000000)"
            ).fetchall()

        with pytest.raises(QueryBudgetExceededError) as error:
            queries._read(slow_query)
        assert error.value.code == "QUERY_BUDGET_EXCEEDED"
        # The interrupted owner transaction rolls back and remains usable.
        assert queries.summary()["task_counts"]["total"] == 0


def test_large_registered_feature_graphs_are_not_parsed_for_list_projection(tmp_path):
    with Registry(tmp_path / "large-graphs.duckdb") as registry:
        payload = json.dumps(
            {"padding": "x" * (4 * 1024 * 1024), "vertices": []},
            separators=(",", ":"),
        )
        for index in range(12):
            _insert_run(
                registry,
                f"run_{index:032x}",
                task_kind=None,
                run_status="COMPLETE",
                created_at=f"2026-06-01T00:00:{index:02d}+00:00",
                research_study_id="study_large_graph",
                graph_json=payload,
            )
            registry._call(lambda connection, run_id=f"run_{index:032x}": (
                connection.execute(
                    "UPDATE runs SET research_plan_json=? WHERE run_id=?",
                    (
                        json.dumps(
                            {"feature_set_ref": "large_graph_set@1"},
                            separators=(",", ":"),
                        ),
                        run_id,
                    ),
                )
            ))
        queries = SchedulerQueries(registry, budget_seconds=1.0)
        page = queries.list_tasks(task_kind="feature", limit=5)
        assert page["matched_count"] == 12
        assert len(page["items"]) == 5
