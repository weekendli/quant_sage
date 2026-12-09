"""Deterministic in-process reader for Web UI HTTP tests."""

from __future__ import annotations

from copy import deepcopy
from typing import Any

from module.webui.reader import ReadOnlyRpcError

QUERIED_AT = "2026-11-08T04:40:00+00:00"


def page(
    schema: str,
    items: list[dict[str, Any]],
    *,
    truncated: bool = False,
    next_cursor: str | None = None,
) -> dict[str, Any]:
    return {
        "schema_version": schema,
        "items": items,
        "next_cursor": next_cursor,
        "truncated": truncated,
        "queried_at": QUERIED_AT,
    }


class FakeReader:
    def __init__(self):
        self.probed = False
        self.calls: list[tuple[str, dict[str, Any]]] = []
        self.source = {
            "schema_version": "data_source_v1",
            "source_id": "synthetic_l2",
            "version": 2,
            "name": "Fixture Treasury L2 <unsafe>",
            "format": "parquet",
            "instruments": ["SYNTH2406"],
            "coverage": {
                "partitioning": "trade_date_v1",
                "partitions": [{"instrument_id": "SYNTH2406", "trade_date": "2024-06-04"}],
            },
            "time_rules": {"timezone": "Asia/Shanghai", "event_time_field": "event_time"},
            "availability_mode": "research_only",
            "content_hash": "sha256:source",
            "schema_ref": {"uri": "file:///schema.json", "content_hash": "sha256:schema"},
            "calendar_ref": {"uri": "file:///calendar.json", "content_hash": "sha256:calendar"},
            "session_policy_ref": {
                "uri": "file:///sessions.json",
                "content_hash": "sha256:sessions",
            },
            "access_policy_ref": {
                "uri": "file:///access.json",
                "content_hash": "sha256:access",
            },
            "market_metadata_ref": None,
            "gap_manifest_ref": None,
            "quality_ref": None,
        }
        self.study = {
            "schema_version": "study_v1",
            "study_id": "fixture_study",
            "name": "Fixture liquidity study",
            "objective": "Inspect a bounded fixture without inventing results.",
            "status": "active",
            "revision": 2,
            "source_refs": ["synthetic_l2@2"],
            "feature_set_refs": ["fixture_set@1"],
            "backlog": [
                {
                    "feature_set_ref": "fixture_set@1",
                    "item_id": "obi",
                    "priority": 1,
                    "state": "active",
                    "reason": "Fixture backlog.",
                }
            ],
            "limits": {
                "allowed_steps": [3, 4, 5],
                "allowed_scope": [
                    {
                        "instruments": ["SYNTH2406"],
                        "start": "2024-06-03T21:00:00+08:00",
                        "end": "2024-06-04T15:00:00+08:00",
                    }
                ],
                "budget": {"max_work_units": 4, "max_partitions": 1},
            },
            "default_feature_set_ref": "fixture_set@1",
            "default_scope": {
                "instruments": ["SYNTH2406"],
                "start": "2024-06-03T21:00:00+08:00",
                "end": "2024-06-04T15:00:00+08:00",
            },
            "created_by": {"kind": "human", "id": "fixture"},
            "updated_by": {"kind": "human", "id": "fixture"},
            "created_at": "2026-11-08T01:00:00+00:00",
            "updated_at": "2026-11-08T02:00:00+00:00",
            "change_reason": "Fixture revision.",
        }
        self.feature_set = {
            "schema_version": "feature_set_v1",
            "feature_set_id": "fixture_set",
            "version": 1,
            "name": "Fixture FeatureSet",
            "description": "Resolved fixture definitions.",
            "status": "frozen",
            "draft_revision": 2,
            "config_hash": "sha256:set",
            "parent_ref": None,
            "items": [{"item_id": "obi", "alias": "order book imbalance"}],
            "resolved_items": [
                {
                    "item_id": "obi",
                    "alias": "order book imbalance",
                    "outputs": [
                        {
                            "output_id": "value",
                            "feature_ref": "feature_obi@1",
                            "definition_hash": "sha256:feature",
                            "status": "ready",
                        }
                    ],
                }
            ],
            "created_by": {"kind": "human", "id": "fixture"},
            "frozen_at": "2026-11-08T01:30:00+00:00",
            "updated_at": "2026-11-08T01:30:00+00:00",
        }
        self.feature = {
            "schema_version": "feature_v1",
            "feature_id": "feature_obi",
            "version": 1,
            "name": "Fixture OBI",
            "description": "Fixture definition.",
            "kind": "primitive",
            "step": 3,
            "status": "ready",
            "unit": "dimensionless",
            "formula_ref": "fixture.obi@1",
            "provider_ref": "fixture_provider@1",
            "template_ref": "l2_obi_snapshot@2.0.0",
            "definition_hash": "sha256:feature",
            "time_policy": {},
            "source_requirements": {"required_columns": ["BIDP1", "ASKP1"]},
            "validity": {"reason_codes": ["ZERO_DENOMINATOR"]},
        }
        self.run = {
            "schema_version": "run_v1",
            "run_id": "run_fixture",
            "study_id": "fixture_study",
            "study_revision": 2,
            "feature_set_ref": "fixture_set@1",
            "selected_item_ids": ["obi"],
            "source_refs": ["synthetic_l2@2"],
            "split_ref": {"split_id": "synthetic_train_v1", "content_hash": "sha256:split"},
            "scope": {
                "instruments": ["SYNTH2406"],
                "start": "2024-06-03T21:00:00+08:00",
                "end": "2024-06-03T22:00:00+08:00",
                "session_filter": ["night"],
            },
            "plan_hash": "sha256:plan",
            "config_hash": "sha256:config",
            "request_key": "fixture-key",
            "code_revision": "fixture-code",
            "parent_run_id": None,
            "status": "COMPLETE",
            "created_at": "2026-11-08T01:40:00+00:00",
            "updated_at": "2026-11-08T01:41:00+00:00",
            "item_executions": [
                {
                    "item_ids": ["obi"],
                    "feature_ref": "feature_obi@1",
                    "definition_hash": "sha256:feature",
                    "role": "requested",
                    "state": "SUCCEEDED",
                    "attempt": 1,
                    "blocked_reason": None,
                    "result_refs": ["result_fixture"],
                }
            ],
            "plan": {"scope": {}, "work": []},
            "summary": {"requested": 1},
        }
        self.scheduler_items = [
            self._scheduler_item(
                "run_fixture",
                "feature",
                "COMPLETE",
                "NOT_QUEUED",
                created_at="2026-11-08T01:40:00+00:00",
            ),
            self._scheduler_item(
                "run_event_running",
                "event",
                "PARTIAL",
                "RUNNING",
                created_at="2026-11-08T02:00:00+00:00",
                requested_at="2026-11-08T02:01:00+00:00",
                updated_at="2026-11-08T02:04:00+00:00",
                attempt=2,
            ),
            self._scheduler_item(
                "run_feature_queued",
                "feature",
                "REGISTERED",
                "QUEUED",
                created_at="2026-11-08T02:10:00+00:00",
                requested_at="2026-11-08T02:12:00+00:00",
            ),
            self._scheduler_item(
                "run_orphan_queued",
                "feature",
                None,
                "QUEUED",
                created_at=None,
                requested_at="2026-11-08T02:11:00+00:00",
                warnings=["RUN_MISSING"],
            ),
            self._scheduler_item(
                "run_composite_done",
                "composite",
                "PARTIAL",
                "DONE",
                created_at="2026-11-08T00:30:00+00:00",
                requested_at="2026-11-08T00:31:00+00:00",
                attempt=1,
            ),
            self._scheduler_item(
                "run_phenomenon_failed",
                "phenomenon",
                "FAILED",
                "FAILED",
                created_at="2026-11-08T00:20:00+00:00",
                requested_at="2026-11-08T00:21:00+00:00",
                updated_at="2026-11-08T00:25:00+00:00",
                attempt=1,
            ),
            self._scheduler_item(
                "run_event_unknown",
                "event",
                "RUNNING",
                "UNKNOWN",
                created_at="2026-11-08T00:10:00+00:00",
                requested_at="2026-11-08T00:11:00+00:00",
                raw_dispatch_status="CANCELLED",
                warnings=["UNKNOWN_DISPATCH_STATUS"],
            ),
        ]
        self.scheduler_stage_rows = [
            {
                "stage_run_id": "stage_fixture_001",
                "name": "research_step_3",
                "status": "SUCCEEDED",
                "attempt": 1,
                "work_key": "work_001",
                "role": "requested",
                "started_at": "2026-11-08T01:40:10+00:00",
                "finished_at": "2026-11-08T01:40:20+00:00",
                "time_sources": {
                    "started_at": "stage_runs.started_at",
                    "finished_at": "stage_runs.finished_at",
                },
                "metrics": {"rows": 120},
                "warnings": [],
                "error": None,
            },
            {
                "stage_run_id": "stage_fixture_002",
                "name": "research_step_4",
                "status": "FAILED",
                "attempt": 2,
                "work_key": "work_002",
                "role": "dependency",
                "started_at": "2026-11-08T01:41:00+00:00",
                "finished_at": "2026-11-08T01:41:05+00:00",
                "time_sources": {
                    "started_at": "stage_runs.started_at",
                    "finished_at": "stage_runs.finished_at",
                },
                "metrics": {},
                "warnings": [],
                "error": {
                    "code": "FIXTURE_FAILURE",
                    "message": "bounded fixture error",
                    "source": "stage",
                    "observed_at": QUERIED_AT,
                    "truncated": False,
                },
            },
        ]

    def _record(self, name: str, params: dict[str, Any]) -> None:
        self.calls.append((name, params))

    @staticmethod
    def _scheduler_item(
        run_id: str,
        task_kind: str,
        run_status: str | None,
        dispatch_status: str,
        *,
        created_at: str | None,
        requested_at: str | None = None,
        updated_at: str | None = None,
        attempt: int | None = None,
        raw_dispatch_status: str | None = None,
        warnings: list[str] | None = None,
    ) -> dict[str, Any]:
        return {
            "run_id": run_id,
            "task_kind": task_kind,
            "raw_task_kind": task_kind,
            "run_status": run_status,
            "dispatch_status": dispatch_status,
            "raw_dispatch_status": raw_dispatch_status,
            "created_at": created_at,
            "dispatch_requested_at": requested_at,
            "dispatch_updated_at": updated_at,
            "dispatch_attempt": attempt,
            "queue_position": None,
            "stage_summary": (
                None
                if dispatch_status == "NOT_QUEUED"
                else {
                    "stage_run_id": f"stage_{run_id}",
                    "name": "fixture_stage",
                    "status": (
                        "FAILED" if dispatch_status == "FAILED"
                        else "RUNNING" if dispatch_status == "RUNNING"
                        else "SUCCEEDED"
                    ),
                    "attempt": 1,
                }
            ),
            "integrity_warnings": list(warnings or []),
        }

    def capabilities(self, **filters):
        self._record("capabilities", filters)
        category = filters.get("category")
        if category == "horizon":
            items = [
                {
                    "category": "horizon",
                    "id": "horizon:L",
                    "version": "1",
                    "ref": "horizon:L@1",
                    "name": "L",
                    "kind": "business_lookback",
                    "status": "available",
                    "implementation_status": "available",
                    "registration_status": "not_applicable",
                    "origin": "builtin",
                    "origin_ref": "business_windows.LOOKBACKS",
                    "definition_hash": "sha256:L",
                    "document": {
                        "role": "business_lookback",
                        "value": "30s",
                        "domain": {"kind": "enum", "values": ["30s"]},
                        "constraint": "Business lookback L.",
                    },
                },
                {
                    "category": "horizon",
                    "id": "horizon:H",
                    "version": "1",
                    "ref": "horizon:H@1",
                    "name": "H",
                    "kind": "future_response_horizon",
                    "status": "unavailable",
                    "implementation_status": "unavailable",
                    "registration_status": "not_applicable",
                    "origin": "builtin",
                    "origin_ref": "docs",
                    "definition_hash": "sha256:H",
                    "document": {
                        "role": "future_response_horizon",
                        "value": None,
                        "domain": {"kind": "unsupported"},
                        "constraint": "Not implemented.",
                    },
                },
            ]
        elif category == "metric":
            items = [
                {
                    "category": "metric",
                    "id": "c22.CO_f1ecac",
                    "version": "2.0.0",
                    "ref": "c22.CO_f1ecac@2.0.0",
                    "name": "CO_f1ecac",
                    "kind": "catch22",
                    "status": "ready",
                    "implementation_status": "ready",
                    "registration_status": "registered",
                    "origin": "builtin",
                    "origin_ref": "statistical_windows.metric_documents",
                    "definition_hash": "sha256:metric",
                    "backend_status": {
                        "backend_id": "python_catch22",
                        "kind": "python",
                        "status": "unknown",
                        "version": None,
                        "checked_at": None,
                        "reason": "environment_not_checked",
                    },
                    "document": {
                        "resource": {
                            "metric_id": "c22.CO_f1ecac",
                            "name": "CO_f1ecac",
                            "description": "Fixture metric.",
                            "unit": "sample_lag",
                            "parameters": {},
                            "validity": {"min_samples": 256},
                        },
                        "entry": None,
                    },
                }
            ]
        elif category == "provider":
            items = [
                {
                    "category": "provider",
                    "id": "fixture_provider",
                    "version": "1",
                    "ref": "fixture_provider@1",
                    "name": "Fixture provider",
                    "kind": "provider",
                    "status": "available",
                    "implementation_status": "available",
                    "registration_status": "registered",
                    "origin": "registered",
                    "origin_ref": "registry.providers",
                    "definition_hash": "sha256:provider",
                    "document": {"resource": {}, "entry": None},
                }
            ]
        else:
            items = [
                {
                    "category": "template",
                    "id": "l2_obi_snapshot",
                    "version": "2.0.0",
                    "ref": "l2_obi_snapshot@2.0.0",
                    "name": "OBI snapshot",
                    "kind": "primitive",
                    "status": "ready",
                    "implementation_status": "ready",
                    "registration_status": "registered",
                    "origin": "builtin",
                    "origin_ref": "l2_primitives.primitive_template_documents",
                    "definition_hash": "sha256:template",
                    "document": {
                        "resource": {
                            "template_id": "l2_obi_snapshot",
                            "name": "OBI snapshot",
                            "formula_ref": "fixture.obi@1",
                            "unit": "dimensionless",
                            "step": 3,
                            "status": "ready",
                        },
                        "entry": None,
                    },
                }
            ]
        return page("capability_page_v1", items)

    def environment(self):
        self._record("environment", {})
        return {
            "schema_version": "catalog_environment_v1",
            "items": [
                {
                    "backend_id": "python_catch22",
                    "kind": "python",
                    "status": "unknown",
                    "version": None,
                    "checked_at": None,
                    "reason": "environment_not_checked",
                }
            ],
            "checked_at": None,
            "probe": False,
            "probe_timeout_seconds": 5,
            "queried_at": QUERIED_AT,
        }

    def probe_environment(self):
        self._record("probe_environment", {})
        self.probed = True
        return {
            "schema_version": "catalog_environment_v1",
            "items": [
                {
                    "backend_id": "python_catch22",
                    "kind": "python",
                    "status": "available",
                    "version": "0.4.5",
                    "checked_at": QUERIED_AT,
                    "reason": None,
                }
            ],
            "checked_at": QUERIED_AT,
            "probe": True,
            "probe_timeout_seconds": 5,
            "queried_at": QUERIED_AT,
        }

    def sources(self, **filters):
        self._record("sources", filters)
        summary = {
            **self.source,
            "source_ref": "synthetic_l2@2",
            "coverage": {
                "partitioning": "trade_date_v1",
                "partition_count": 1,
                "trade_date_start": "2024-06-04",
                "trade_date_end": "2024-06-04",
            },
            "quality_limitations": {
                "quality_summary_registered": False,
                "gap_manifest_registered": False,
                "availability_unknown": True,
            },
        }
        return page("source_page_v1", [summary])

    def get_source(self, ref):
        self._record("get_source", {"ref": ref})
        if ref != "synthetic_l2@2":
            raise ReadOnlyRpcError("UNKNOWN_REF", "unknown DataSource")
        return deepcopy(self.source)

    def studies(self, **filters):
        self._record("studies", filters)
        summary = {
            "study_id": "fixture_study",
            "name": self.study["name"],
            "objective": self.study["objective"],
            "status": "active",
            "revision": 2,
            "source_refs": ["synthetic_l2@2"],
            "feature_set_refs": ["fixture_set@1"],
            "default_feature_set_ref": "fixture_set@1",
            "created_at": self.study["created_at"],
            "updated_at": self.study["updated_at"],
            "revision_created_at": self.study["updated_at"],
            "tags": [],
        }
        return page("study_page_v1", [summary])

    def get_study(self, study_id, revision=None):
        self._record("get_study", {"study_id": study_id, "revision": revision})
        if study_id != "fixture_study":
            raise ReadOnlyRpcError("UNKNOWN_REF", "unknown Study")
        study = deepcopy(self.study)
        if revision is not None:
            study["revision"] = revision
        return study

    def study_history(self, study_id, *, limit=50, cursor=None):
        self._record(
            "study_history",
            {
                "study_id": study_id,
                "limit": limit,
                "cursor": cursor,
            },
        )
        return page(
            "study_history_page_v1",
            [
                {
                    "revision": 2,
                    "document": self.study,
                    "actor": {"kind": "human", "id": "fixture"},
                    "reason": "Fixture revision.",
                    "created_at": QUERIED_AT,
                }
            ],
        )

    def feature_sets(self, **filters):
        self._record("feature_sets", filters)
        return page(
            "feature_set_page_v1",
            [
                {
                    "feature_set_ref": "fixture_set@1",
                    "feature_set_id": "fixture_set",
                    "version": 1,
                    "name": "Fixture FeatureSet",
                    "status": "frozen",
                    "parent_ref": None,
                    "draft_revision": 2,
                    "item_count": 1,
                    "resolved_output_count": 1,
                    "config_hash": "sha256:set",
                    "created_at": QUERIED_AT,
                    "updated_at": QUERIED_AT,
                }
            ],
        )

    def get_feature_set(self, ref):
        self._record("get_feature_set", {"ref": ref})
        if ref != "fixture_set@1":
            raise ReadOnlyRpcError("UNKNOWN_REF", "unknown FeatureSet")
        return deepcopy(self.feature_set)

    def runs(self, **filters):
        self._record("runs", filters)
        return page(
            "run_page_v1",
            [
                {
                    "run_id": "run_fixture",
                    "study_id": "fixture_study",
                    "study_revision": 2,
                    "feature_set_ref": "fixture_set@1",
                    "status": "COMPLETE",
                    "source_refs": ["synthetic_l2@2"],
                    "scope": self.run["scope"],
                    "split_ref": self.run["split_ref"],
                    "selected_item_ids": ["obi"],
                    "plan_hash": "sha256:plan",
                    "config_hash": "sha256:config",
                    "created_at": QUERIED_AT,
                    "updated_at": QUERIED_AT,
                }
            ],
        )

    def get_run(self, run_id):
        self._record("get_run", {"run_id": run_id})
        if run_id != "run_fixture":
            raise ReadOnlyRpcError("UNKNOWN_REF", "unknown Run")
        return deepcopy(self.run)

    def features(self, **filters):
        self._record("features", filters)
        return page("feature_page_v1", [self.feature])

    def get_feature(self, ref):
        self._record("get_feature", {"ref": ref})
        if ref != "feature_obi@1":
            raise ReadOnlyRpcError("UNKNOWN_REF", "unknown Feature")
        return deepcopy(self.feature)

    def reviews(self, study_id, **filters):
        self._record("reviews", {"study_id": study_id, **filters})
        return page("review_page_v1", [])

    def scheduler_summary(self):
        self._record("scheduler_summary", {})
        dispatch_counts = {
            "not_queued": 0,
            "queued": 0,
            "running": 0,
            "done": 0,
            "failed": 0,
            "unknown": 0,
        }
        kind_counts = {
            kind: {
                "total": 0,
                "not_queued": 0,
                "queued": 0,
                "running": 0,
                "done": 0,
                "failed": 0,
                "unknown": 0,
                "orphaned": 0,
            }
            for kind in ("feature", "event", "composite", "phenomenon", "unknown")
        }
        orphaned = 0
        for item in self.scheduler_items:
            dispatch = item["dispatch_status"].lower()
            dispatch_counts[dispatch] += 1
            kind = item["task_kind"]
            kind_counts[kind]["total"] += 1
            kind_counts[kind][dispatch] += 1
            if item["run_status"] is None:
                orphaned += 1
                kind_counts[kind]["orphaned"] += 1
        return {
            "schema_version": "scheduler_summary_v1",
            "queried_at": QUERIED_AT,
            "task_counts": {
                "total": len(self.scheduler_items),
                "not_queued": dispatch_counts["not_queued"],
                "unknown": dispatch_counts["unknown"],
                "orphaned": orphaned,
            },
            "dispatch_counts": dispatch_counts,
            "kind_counts": kind_counts,
            "owner": {
                "connected": True,
                "owner_sampled_at": QUERIED_AT,
                "execution_workers": 2,
                "active_count": 1,
                "active_tasks": {"run_event_running": "event"},
                "dispatch_capacity": 32,
                "capacity_used": dispatch_counts["queued"] + dispatch_counts["running"],
                "recovery": {
                    "phase": "READY",
                    "socket_ready": True,
                    "candidate_recovery_complete": True,
                    "background_scan_complete": True,
                    "candidate_runs": 1,
                    "runs_recovered": 1,
                    "historical_complete": True,
                    "inventory_ready": True,
                    "inventory_page": 2,
                    "inventory_files": 8,
                    "files_scanned": 10,
                    "files_quarantined": 0,
                    "orphan_scan_complete": True,
                    "error": None,
                    "updated_at": QUERIED_AT,
                },
                "consistency_note": (
                    "database dispatch counts and owner active_tasks are sampled independently"
                ),
            },
        }

    def _scheduler_page_items(self, **filters):
        view = filters.get("view") or "all"
        task_kind = filters.get("task_kind")
        dispatch = filters.get("dispatch_status")
        run_status = filters.get("run_status")
        run_id = filters.get("run_id")
        prefix = filters.get("run_id_prefix")
        items = [dict(item) for item in self.scheduler_items]
        positions = {
            item["run_id"]: index
            for index, item in enumerate(
                sorted(
                    (row for row in items if row["dispatch_status"] == "QUEUED"),
                    key=lambda row: (row["dispatch_requested_at"] or "", row["run_id"]),
                ),
                start=1,
            )
        }
        for item in items:
            item["queue_position"] = (
                positions.get(item["run_id"]) if view == "queued" else None
            )
        if view == "running":
            items = [item for item in items if item["dispatch_status"] == "RUNNING"]
        elif view == "queued":
            items = [item for item in items if item["dispatch_status"] == "QUEUED"]
        elif view == "not_queued":
            items = [
                item for item in items if item["dispatch_status"] == "NOT_QUEUED"
            ]
        elif view == "terminal":
            items = [
                item
                for item in items
                if item["dispatch_status"] in {"DONE", "FAILED"}
            ]
        if task_kind and task_kind != "all":
            items = [item for item in items if item["task_kind"] == task_kind]
        if dispatch:
            items = [item for item in items if item["dispatch_status"] == dispatch]
        if run_status:
            items = [item for item in items if item["run_status"] == run_status]
        if run_id:
            items = [item for item in items if item["run_id"] == run_id]
        if prefix:
            items = [
                item for item in items if item["run_id"].startswith(prefix)
            ]
        if view == "queued":
            items.sort(
                key=lambda item: (
                    item["dispatch_requested_at"] or "",
                    item["run_id"],
                )
            )
        else:
            items.sort(
                key=lambda item: (
                    item["created_at"] or item["dispatch_requested_at"] or "",
                    item["run_id"],
                ),
                reverse=True,
            )
        return items

    def scheduler_tasks(self, **filters):
        self._record("scheduler_tasks", filters)
        if filters.get("run_id") and filters.get("run_id_prefix"):
            raise ReadOnlyRpcError(
                "INVALID_REQUEST",
                "run_id 与 run_id_prefix 不能同时使用",
            )
        matched = self._scheduler_page_items(**filters)
        limit = int(filters.get("limit", 50))
        cursor = filters.get("cursor")
        offset = 0
        if cursor is not None:
            if not str(cursor).startswith("offset:"):
                raise ReadOnlyRpcError("INVALID_CURSOR", "cursor is malformed")
            try:
                offset = int(str(cursor).split(":", 1)[1])
            except ValueError as exc:
                raise ReadOnlyRpcError("INVALID_CURSOR", "cursor is malformed") from exc
        selected = matched[offset : offset + limit]
        truncated = offset + len(selected) < len(matched)
        return {
            "schema_version": "scheduler_task_page_v1",
            "items": selected,
            "next_cursor": (
                f"offset:{offset + len(selected)}" if truncated else None
            ),
            "truncated": truncated,
            "queried_at": QUERIED_AT,
            "matched_count": len(matched),
        }

    def scheduler_task(self, run_id):
        self._record("scheduler_task", {"run_id": run_id})
        item = next(
            (row for row in self.scheduler_items if row["run_id"] == run_id),
            None,
        )
        if item is None:
            raise ReadOnlyRpcError(
                "SCHEDULER_TASK_NOT_FOUND",
                f"unknown scheduler task: {run_id}",
            )
        kind = item["task_kind"]
        has_study = kind in {"feature", "event", "composite"}
        unknown_progress = item["run_status"] is None or kind == "phenomenon"
        if item["dispatch_status"] == "RUNNING":
            progress = {
                "completed": 2,
                "total": 4,
                "unit": "groups",
                "percent": 0.5,
                "phase": "RUNNING",
                "metrics": {"scores": 12, "triggers": 1},
                "source": "event_checkpoint",
                "sampled_at": QUERIED_AT,
                "last_progress_at": "2026-11-08T02:03:00+00:00",
                "warnings": [],
                "zero_work": False,
            }
        elif item["dispatch_status"] == "DONE":
            progress = {
                "completed": 0,
                "total": 0,
                "unit": "work_items",
                "percent": None,
                "phase": "DONE",
                "metrics": {},
                "source": "stage_runs.aggregate",
                "sampled_at": QUERIED_AT,
                "last_progress_at": None,
                "warnings": ["NO_WORK"],
                "zero_work": True,
            }
        else:
            progress = {
                "completed": None,
                "total": None,
                "unit": None,
                "percent": None,
                "phase": item["dispatch_status"],
                "metrics": {},
                "source": None,
                "sampled_at": QUERIED_AT,
                "last_progress_at": None,
                "warnings": ["PROGRESS_UNKNOWN"] if unknown_progress else [],
                "zero_work": False,
            }
        warnings = [
            {
                "code": code,
                "message": "Fixture integrity warning.",
                "source": "scheduler",
            }
            for code in item["integrity_warnings"]
        ]
        errors = {
            "dispatch": (
                {
                    "code": "DISPATCH_FAILURE",
                    "message": "fixture dispatch failed",
                    "source": "dispatch",
                    "observed_at": QUERIED_AT,
                    "truncated": False,
                }
                if item["dispatch_status"] == "FAILED"
                else None
            ),
            "run": None,
            "stage": (
                {
                    "code": "FIXTURE_FAILURE",
                    "message": "bounded fixture error",
                    "source": "stage",
                    "observed_at": QUERIED_AT,
                    "truncated": False,
                }
                if item["run_status"] == "FAILED"
                else None
            ),
        }
        return {
            "schema_version": "scheduler_task_detail_v1",
            "run_id": run_id,
            "task_kind": kind,
            "queried_at": QUERIED_AT,
            "summary": {**item, "queue_position": None},
            "context": {
                "study_id": (
                    {"value": "fixture_study", "source": "research_plan"}
                    if has_study
                    else None
                ),
                "study_revision": (
                    {"value": 2, "source": "research_plan"}
                    if has_study
                    else None
                ),
                "feature_set_ref": (
                    {"value": "fixture_set@1", "source": "research_plan"}
                    if kind != "phenomenon" and item["run_status"] is not None
                    else None
                ),
                "source_refs": {
                    "items": ["synthetic_l2@2"] if item["run_status"] else [],
                    "count": 1 if item["run_status"] else 0,
                    "truncated": False,
                    "source": "research_plan",
                },
                "split_ref": {
                    "value": (
                        {
                            "split_id": "synthetic_train_v1",
                            "content_hash": "sha256:split",
                        }
                        if item["run_status"]
                        else None
                    ),
                    "source": "research_plan",
                },
                "scope": {
                    "value": (
                        {
                            "instruments": ["SYNTH2406"],
                            "start": "2024-06-03T21:00:00+08:00",
                            "end": "2024-06-03T22:00:00+08:00",
                            "session_filter": ["night"],
                        }
                        if item["run_status"]
                        else None
                    ),
                    "source": "research_plan",
                    "truncated": False,
                },
            },
            "configuration": {
                "schema_versions": [f"{kind}_config_v1"],
                "hashes": {
                    "config": f"sha256:config:{run_id}",
                    "request": f"sha256:request:{run_id}",
                },
                "summary": {"selected_item_count": 1},
                "refs": [],
                "restrictions": {
                    "availability_mode": "research_only",
                    "quality_flags": ["availability_unverified"],
                    "research_only": True,
                    "availability_unverified": True,
                },
                "truncated": False,
            },
            "execution": {
                "owner_sampled_at": QUERIED_AT,
                "active_in_owner": item["dispatch_status"] == "RUNNING",
                "current_stage": item["stage_summary"],
                "stage_attempt": (
                    item["stage_summary"]["attempt"]
                    if item["stage_summary"]
                    else 0
                ),
            },
            "times": {
                "created_at": {
                    "value": item["created_at"],
                    "source": "run.created_at" if item["created_at"] else None,
                },
                "dispatch_requested_at": {
                    "value": item["dispatch_requested_at"],
                    "source": (
                        "queue.requested_at"
                        if item["dispatch_requested_at"]
                        else None
                    ),
                },
                "dispatch_updated_at": {
                    "value": item["dispatch_updated_at"],
                    "source": (
                        "queue.updated_at"
                        if item["dispatch_updated_at"]
                        else None
                    ),
                },
                "started_at": {"value": None, "source": None},
                "finished_at": {"value": None, "source": None},
            },
            "progress": progress,
            "errors": errors,
            "references": {
                "inputs_count": 2,
                "artifacts_count": 2,
                "stages_count": len(self.scheduler_stage_rows),
                "artifacts_health": "unverified",
                "checked_at": None,
                "sections": {
                    "stages": {"rpc": "scheduler.tasks.stages"},
                    "inputs": {"rpc": "scheduler.tasks.refs", "section": "inputs"},
                    "artifacts": {
                        "rpc": "scheduler.tasks.refs",
                        "section": "artifacts",
                    },
                },
            },
            "warnings": warnings,
        }

    def scheduler_stages(self, run_id, *, limit=50, cursor=None):
        self._record(
            "scheduler_stages",
            {"run_id": run_id, "limit": limit, "cursor": cursor},
        )
        self.scheduler_task(run_id)
        offset = 0
        if cursor is not None:
            if not str(cursor).startswith("stage:"):
                raise ReadOnlyRpcError("INVALID_CURSOR", "cursor is malformed")
            offset = int(str(cursor).split(":", 1)[1])
        selected = self.scheduler_stage_rows[offset : offset + limit]
        truncated = offset + len(selected) < len(self.scheduler_stage_rows)
        return {
            "schema_version": "scheduler_stage_page_v1",
            "run_id": run_id,
            "items": deepcopy(selected),
            "next_cursor": f"stage:{offset + len(selected)}" if truncated else None,
            "truncated": truncated,
            "queried_at": QUERIED_AT,
            "matched_count": len(self.scheduler_stage_rows),
        }

    def scheduler_refs(self, run_id, *, section, limit=50, cursor=None):
        self._record(
            "scheduler_refs",
            {
                "run_id": run_id,
                "section": section,
                "limit": limit,
                "cursor": cursor,
            },
        )
        self.scheduler_task(run_id)
        if section not in {"inputs", "artifacts"}:
            raise ReadOnlyRpcError(
                "INVALID_REQUEST",
                "section 必须是 inputs 或 artifacts",
            )
        role = "input" if section == "inputs" else "artifact"
        rows = [
            {
                "role": role,
                "alias": f"{section}_{index}",
                "ref_id": f"ref_{section}_{index}",
                "artifact_type": "parquet",
                "schema_version": "fixture_table_v1",
                "content_hash": f"sha256:{section}:{index}",
                "stage_run_id": "stage_fixture_001",
                "stage_name": "research_step_3",
                "stage_attempt": 1,
                "source": f"stage_runs.{section}_json",
                "health": {"status": "unverified", "checked_at": None},
            }
            for index in (1, 2)
        ]
        offset = 0
        if cursor is not None:
            prefix = f"refs:{section}:"
            if not str(cursor).startswith(prefix):
                raise ReadOnlyRpcError("INVALID_CURSOR", "cursor does not match section")
            offset = int(str(cursor).split(":")[-1])
        selected = rows[offset : offset + limit]
        truncated = offset + len(selected) < len(rows)
        return {
            "schema_version": "scheduler_ref_page_v1",
            "run_id": run_id,
            "section": section,
            "items": selected,
            "next_cursor": (
                f"refs:{section}:{offset + len(selected)}"
                if truncated
                else None
            ),
            "truncated": truncated,
            "queried_at": QUERIED_AT,
            "matched_count": len(rows),
            "warnings": [],
        }


class OfflineReader(FakeReader):
    def environment(self):
        raise ReadOnlyRpcError(
            "OWNER_UNAVAILABLE",
            "OWNER_UNAVAILABLE: no ResearchService owner is reachable",
            retryable=True,
        )


__all__ = ["QUERIED_AT", "FakeReader", "OfflineReader", "page"]
