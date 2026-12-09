"""W03 HTTP acceptance tests for Study results, lineage, and set comparison."""

from __future__ import annotations

from copy import deepcopy
from typing import Any
from urllib.parse import urlencode

import pytest
from fastapi.testclient import TestClient

from module.webui.app import create_app
from module.webui.reader import ReadOnlyRpcError
from tests.webui_fixtures import FakeReader, page

QUERIED_AT = "2026-11-08T06:00:00+00:00"
STUDY_ID = "abc_study"
SOURCE_REF = "source@1"
SET_AB = "set_ab@1"
SET_ABC = "set_abc@1"
SET_C = "set_c@1"
INSTRUMENT = "T2603"
START = "2026-01-05T09:00:00+08:00"
END = "2026-01-05T11:30:00+08:00"


def _client(reader) -> TestClient:
    return TestClient(
        create_app(reader, enforce_host=False),
        base_url="http://localhost",
    )


def _definition(item_id: str, feature_ref: str, definition_hash: str) -> dict[str, Any]:
    return {
        "item_id": item_id,
        "alias": f"{item_id} alias",
        "outputs": [
            {
                "output_id": "value",
                "feature_ref": feature_ref,
                "definition_hash": definition_hash,
                "status": "ready",
            }
        ],
    }


def _feature_set(
    set_id: str,
    items: list[dict[str, Any]],
    *,
    parent_ref: str | None = None,
) -> dict[str, Any]:
    return {
        "schema_version": "feature_set_v1",
        "feature_set_id": set_id,
        "version": 1,
        "name": f"{set_id} frozen",
        "description": "HTTP result fixture.",
        "status": "frozen",
        "draft_revision": 1,
        "config_hash": f"sha256:{set_id}",
        "parent_ref": parent_ref,
        "items": [{"item_id": item["item_id"]} for item in items],
        "resolved_items": items,
        "created_by": {"kind": "human", "id": "fixture"},
        "frozen_at": QUERIED_AT,
    }


A_ITEM = _definition("a", "feature_A@1", "sha256:A")
B_ITEM = _definition("b", "feature_B@1", "sha256:B")
C_ITEM = _definition("c", "feature_C@1", "sha256:C")


class ResultReader(FakeReader):
    """Reader seam with A/B/C reuse, partial coverage, and bounded numeric rows."""

    def __init__(self):
        super().__init__()
        self.study_id = STUDY_ID
        self.coverage_calls: list[dict[str, Any]] = []
        self.preview_calls: list[dict[str, Any]] = []
        self.result_calls: list[dict[str, Any]] = []
        self.missing_preview = False
        self.empty_preview = False
        self.timeout_coverage = False
        self.study = {
            "schema_version": "study_v1",
            "study_id": STUDY_ID,
            "name": "A B C liquidity study",
            "objective": "Verify reuse and definition extension in the Web UI.",
            "status": "active",
            "revision": 3,
            "source_refs": [SOURCE_REF],
            "feature_set_refs": [SET_AB, SET_ABC, SET_C],
            "backlog": [
                {
                    "feature_set_ref": SET_ABC,
                    "item_id": item_id,
                    "state": "active",
                }
                for item_id in ("a", "b", "c")
            ],
            "limits": {
                "allowed_scope": [
                    {
                        "instruments": [INSTRUMENT],
                        "start": START,
                        "end": END,
                        "session_filter": ["morning"],
                    }
                ]
            },
            "default_feature_set_ref": SET_ABC,
            "default_scope": {
                "instruments": [INSTRUMENT],
                "start": START,
                "end": END,
                "session_filter": ["morning"],
            },
            "created_by": {"kind": "human", "id": "fixture"},
            "updated_by": {"kind": "human", "id": "fixture"},
            "created_at": QUERIED_AT,
            "updated_at": QUERIED_AT,
        }
        self.sets = {
            SET_AB: _feature_set("set_ab", [A_ITEM, B_ITEM]),
            SET_ABC: _feature_set("set_abc", [A_ITEM, B_ITEM, C_ITEM], parent_ref=SET_AB),
            SET_C: _feature_set("set_c", [C_ITEM]),
        }
        self.results_by_id = {
            result_id: {
                "result_id": result_id,
                "feature_ref": feature_ref,
                "definition_hash": definition_hash,
                "source_ref": SOURCE_REF,
                "split_ref": {
                    "split_id": "train_v1",
                    "uri": "file:///fixture-split.json",
                },
                "processed_scope": {
                    "instrument_id": INSTRUMENT,
                    "trade_date": "2026-01-05",
                    "session_id": "morning",
                    "start": START,
                    "end": END,
                },
                "producer_run_id": producer,
                "quality": {"n_total": 2, "n_valid": 2},
                "health_checks": [],
                "health": {
                    "status": "unverified",
                    "checked_at": None,
                    "health_unverified_since_check": True,
                },
                "artifacts": [
                    {
                        "artifact_role": "feature_values",
                        "artifact_ref": {
                            "artifact_type": "feature_values",
                            "uri": f"file:///results/{result_id}.parquet",
                        },
                    }
                ],
            }
            for result_id, feature_ref, definition_hash, producer in (
                ("result_A", "feature_A@1", "sha256:A", "run_A"),
                ("result_B", "feature_B@1", "sha256:B", "run_A"),
                ("result_C", "feature_C@1", "sha256:C", "run_B"),
            )
        }

    def get_study(self, study_id, revision=None):
        self._record("get_study", {"study_id": study_id, "revision": revision})
        if study_id != STUDY_ID:
            raise ReadOnlyRpcError("UNKNOWN_REF", "unknown Study")
        study = deepcopy(self.study)
        if revision is not None:
            study["revision"] = revision
        return study

    def get_feature_set(self, ref):
        self._record("get_feature_set", {"ref": ref})
        if ref not in self.sets:
            raise ReadOnlyRpcError("UNKNOWN_REF", f"unknown FeatureSet: {ref}")
        return deepcopy(self.sets[ref])

    def feature_sets(self, **filters):
        self._record("feature_sets", filters)
        return page(
            "feature_set_page_v1",
            [
                {
                    "feature_set_ref": ref,
                    "feature_set_id": item["feature_set_id"],
                    "version": 1,
                    "name": item["name"],
                    "status": "frozen",
                    "parent_ref": item["parent_ref"],
                    "draft_revision": 1,
                    "item_count": len(item["items"]),
                    "resolved_output_count": len(item["resolved_items"]),
                    "config_hash": item["config_hash"],
                    "created_at": QUERIED_AT,
                    "updated_at": QUERIED_AT,
                }
                for ref, item in self.sets.items()
            ],
        )

    def _target(self, item, result_ref, producer, *, partial=False):
        requested = [
            {
                "instrument_id": INSTRUMENT,
                "trade_date": "2026-01-05",
                "session_id": "morning",
                "start": START,
                "end": END,
            }
        ]
        processed = deepcopy(requested)
        if partial:
            processed[0]["end"] = "2026-01-05T10:00:00+08:00"
        return {
            "feature_ref": item["outputs"][0]["feature_ref"],
            "definition_hash": item["outputs"][0]["definition_hash"],
            "source_ref": SOURCE_REF,
            "item_ids": [item["item_id"]],
            "feature_set_refs": [SET_ABC],
            "status": "PARTIAL" if partial else "COMPLETE",
            "execution_status": "PARTIAL" if partial else "COMPLETE",
            "available": not partial,
            "backlog_state": "active",
            "requested_intervals": requested,
            "processed_intervals": processed,
            "unprocessed_intervals": (
                [
                    {
                        **requested[0],
                        "start": "2026-01-05T10:00:00+08:00",
                    }
                ]
                if partial
                else []
            ),
            "source_gaps": [
                {
                    **requested[0],
                    "reason": "SOURCE_PARTITION_MISSING",
                }
            ]
            if partial
            else [],
            "observed_points": 1,
            "valid_points": 1,
            "na_points": 0,
            "counts_unverified": False,
            "result_refs": [result_ref],
            "producer_run_ids": [producer],
            "active_result_refs": [result_ref],
            "health_verification": {
                "status": "unverified",
                "checked_at": None,
                "health_unverified_since_check": True,
            },
            "health_history": [],
            "needs_repair": False,
            "diagnostics": ["SOURCE_GAP_OBSERVED"] if partial else [],
            "suggested_work": [],
        }

    def coverage(
        self,
        study_id,
        *,
        revision=None,
        source_refs=None,
        scope=None,
        feature_set_ref=None,
        item_ids=None,
        verify=False,
    ):
        call = {
            "study_id": study_id,
            "revision": revision,
            "source_refs": source_refs,
            "scope": scope,
            "feature_set_ref": feature_set_ref,
            "item_ids": item_ids,
            "verify": verify,
        }
        self.coverage_calls.append(call)
        if self.timeout_coverage:
            raise ReadOnlyRpcError("REQUEST_TIMEOUT", "owner request timed out", retryable=True)
        feature_set = self.get_feature_set(feature_set_ref)
        items = feature_set["resolved_items"]
        targets = []
        for item in items:
            if item["item_id"] == "a":
                targets.append(self._target(item, "result_A", "run_A"))
            elif item["item_id"] == "b":
                targets.append(self._target(item, "result_B", "run_A"))
            elif item["item_id"] == "c":
                targets.append(self._target(item, "result_C", "run_B", partial=True))
        return {
            "schema_version": "study_coverage_v1",
            "study_id": study_id,
            "revision": revision or self.study["revision"],
            "source_refs": source_refs or [SOURCE_REF],
            "scope": scope or self.study["default_scope"],
            "targets": targets,
            "summary": {
                "target_count": len(targets),
                "requested_intervals": len(targets),
                "processed_intervals": len(targets),
                "available_results": len(targets),
                "observed_points": len(targets),
                "valid_points": len(targets),
                "unprocessed_intervals": 1 if len(targets) == 3 else 0,
                "source_gaps": 1 if len(targets) == 3 else 0,
                "needs_repair": 0,
                "reason_counts": {},
            },
            "health_verification": "verified" if verify else "unverified",
            "health_unverified_since_check": not verify,
            "checked_at": QUERIED_AT if verify else None,
            "queried_at": QUERIED_AT,
        }

    def results(self, *, filters=None, limit=50, cursor=None, verify=False):
        self.result_calls.append(
            {
                "filters": deepcopy(filters),
                "limit": limit,
                "cursor": cursor,
                "verify": verify,
            }
        )
        refs = (filters or {}).get("result_ids")
        if refs is None:
            selected = list(self.results_by_id.values())
        else:
            selected = [self.results_by_id[ref] for ref in refs if ref in self.results_by_id]
        return page("result_page_v1", [deepcopy(item) for item in selected[:limit]])

    def preview_results(
        self,
        result_refs,
        *,
        columns=None,
        scope=None,
        limit=100,
        cursor=None,
    ):
        self.preview_calls.append(
            {
                "result_refs": list(result_refs),
                "columns": columns,
                "scope": deepcopy(scope),
                "limit": limit,
                "cursor": cursor,
            }
        )
        if self.missing_preview:
            raise ReadOnlyRpcError(
                "ARTIFACT_INVALID",
                "FeatureResult artifact is missing",
                details={"result_id": result_refs[0], "reason": "missing"},
            )
        output_columns = [
            "result_id",
            "feature_ref",
            "definition_hash",
            "source_ref",
            "producer_run_id",
            *(columns or ["event_time", "available_time", "instrument_id", "value"]),
        ]
        if self.empty_preview:
            return {
                "schema_version": "result_rows_v1",
                "result_refs": list(result_refs),
                "columns": output_columns,
                "rows": [],
                "next_cursor": None,
                "truncated": False,
                "checked_at": QUERIED_AT,
                "health_verification": "verified",
            }
        rows = []
        for ref in result_refs:
            item = self.results_by_id[ref]
            row = {
                "result_id": ref,
                "feature_ref": item["feature_ref"],
                "definition_hash": item["definition_hash"],
                "source_ref": SOURCE_REF,
                "producer_run_id": item["producer_run_id"],
            }
            if "event_time" in output_columns:
                row["event_time"] = "2026-01-05T01:01:00+00:00"
            if "available_time" in output_columns:
                row["available_time"] = None
            if "instrument_id" in output_columns:
                row["instrument_id"] = INSTRUMENT
            if "value" in output_columns:
                row["value"] = 1.25
            rows.append(row)
        truncated = len(rows) > limit
        return {
            "schema_version": "result_rows_v1",
            "result_refs": list(result_refs),
            "columns": output_columns,
            "rows": rows[:limit],
            "next_cursor": ("next-preview-page" if truncated and cursor is None else None),
            "truncated": truncated,
            "checked_at": QUERIED_AT,
            "health_verification": "verified",
        }

    def result_lineage(self, result_id, study_id, *, limit=50, cursor=None):
        self._record(
            "result_lineage",
            {
                "result_id": result_id,
                "study_id": study_id,
                "limit": limit,
                "cursor": cursor,
            },
        )
        result = deepcopy(self.results_by_id[result_id])
        return {
            "schema_version": "result_lineage_page_v1",
            "result_id": result_id,
            "result": result,
            "producer": {
                "run_id": result["producer_run_id"],
                "study_id": STUDY_ID,
                "study_revision": 3,
                "feature_set_ref": SET_AB,
                "status": "COMPLETE",
                "source_refs": [SOURCE_REF],
                "split_ref": {"split_id": "train_v1"},
                "scope": self.study["default_scope"],
            },
            "consumer_study_id": study_id,
            "items": [
                {
                    "consumer_run_id": "run_B",
                    "consumer_study_id": study_id,
                    "study_revision": 3,
                    "feature_set_ref": SET_ABC,
                    "relation": "CACHED",
                    "run_status": "COMPLETE",
                    "source_refs": [SOURCE_REF],
                    "split_ref": {"split_id": "train_v1"},
                    "scope": self.study["default_scope"],
                    "created_at": QUERIED_AT,
                }
            ],
            "next_cursor": None,
            "truncated": False,
            "queried_at": QUERIED_AT,
        }


def _context_query(**overrides: str) -> str:
    values = {
        "tab": "results",
        "revision": "3",
        "source": SOURCE_REF,
        "feature_set": SET_ABC,
        "instrument": INSTRUMENT,
        "start": START,
        "end": END,
        "session": "morning",
    }
    values.update(overrides)
    return urlencode(values)


def test_study_results_render_abc_reuse_and_partial_source_gap():
    reader = ResultReader()
    client = _client(reader)
    response = client.get(f"/studies/{STUDY_ID}?{_context_query()}")
    assert response.status_code == 200, response.text[:1200]
    text = response.text
    for value in (
        "feature_A@1",
        "feature_B@1",
        "feature_C@1",
        "result_A",
        "result_B",
        "result_C",
        "run_A",
        "run_B",
        "PARTIAL",
        "SOURCE_GAP_OBSERVED",
        "1 unprocessed",
        "health unverified",
    ):
        assert value in text
    assert reader.coverage_calls[0]["feature_set_ref"] == SET_ABC
    assert reader.coverage_calls[0]["verify"] is False
    assert reader.coverage_calls[0]["revision"] == 3


def test_results_require_explicit_set_and_scope_when_defaults_are_missing():
    reader = ResultReader()
    reader.study.pop("default_feature_set_ref")
    reader.study.pop("default_scope")
    client = _client(reader)
    response = client.get(f"/studies/{STUDY_ID}?tab=results&revision=3")
    assert response.status_code == 200
    assert "必须显式选择" in response.text
    assert "不会自动选择全历史" in response.text
    assert reader.coverage_calls == []


def test_comparison_api_distinguishes_common_left_only_and_right_only():
    reader = ResultReader()
    client = _client(reader)
    response = client.post(
        "/api/v1/feature-set-comparison/query",
        json={
            "study_id": STUDY_ID,
            "revision": 3,
            "left_ref": SET_AB,
            "right_ref": SET_ABC,
            "source_refs": [SOURCE_REF],
            "scope": reader.study["default_scope"],
            "verify": False,
        },
    )
    assert response.status_code == 200, response.text
    data = response.json()["data"]
    assert data["schema_version"] == "feature_set_comparison_v1"
    assert [item["feature_ref"] for item in data["common_definitions"]] == [
        "feature_A@1",
        "feature_B@1",
    ]
    assert data["left_only"] == []
    assert [item["feature_ref"] for item in data["right_only"]] == ["feature_C@1"]
    assert data["joint_result_refs"] == ["result_A", "result_B", "result_C"]
    assert data["left"]["result_refs"] == ["result_A", "result_B"]
    assert data["right"]["result_refs"] == ["result_A", "result_B", "result_C"]
    assert data["health_verification"] == "unverified"

    only_c = client.post(
        "/api/v1/feature-set-comparison/query",
        json={
            "study_id": STUDY_ID,
            "left_ref": SET_AB,
            "right_ref": SET_C,
            "source_refs": [SOURCE_REF],
            "scope": reader.study["default_scope"],
        },
    ).json()["data"]
    assert [item["feature_ref"] for item in only_c["left_only"]] == [
        "feature_A@1",
        "feature_B@1",
    ]
    assert [item["feature_ref"] for item in only_c["right_only"]] == ["feature_C@1"]
    assert only_c["joint_result_refs"] == ["result_A", "result_B", "result_C"]


def test_comparison_page_exposes_joint_preview_without_wide_table_join():
    reader = ResultReader()
    client = _client(reader)
    query = urlencode(
        {
            "left": SET_AB,
            "right": SET_ABC,
            "source": SOURCE_REF,
            "instrument": INSTRUMENT,
            "start": START,
            "end": END,
            "session": "morning",
            "preview": "1",
        }
    )
    response = client.get(f"/studies/{STUDY_ID}/compare?{query}")
    assert response.status_code == 200, response.text[:1200]
    assert "共同定义" in response.text
    assert "仅右侧" in response.text
    assert "feature_C@1" in response.text
    assert "result_A" in response.text
    assert "不自动构造可回测宽表" in response.text
    assert "自动填充后的宽表" in response.text
    assert reader.preview_calls[-1]["result_refs"] == [
        "result_A",
        "result_B",
        "result_C",
    ]


def test_preview_deduplicates_result_ids_and_preserves_source_split_metadata():
    reader = ResultReader()
    client = _client(reader)
    response = client.post(
        "/api/v1/results/preview",
        json={
            "result_refs": ["result_A", "result_A", "result_B"],
            "limit": 100,
        },
    )
    assert response.status_code == 200, response.text
    data = response.json()["data"]
    assert reader.preview_calls[-1]["result_refs"] == ["result_A", "result_B"]
    assert data["unique_result_refs"] == ["result_A", "result_B"]
    assert len(data["result_metadata"]) == 2
    assert {item["source_ref"] for item in data["result_metadata"]} == {SOURCE_REF}
    assert {item["split_id"] for item in data["result_metadata"]} == {"train_v1"}
    assert data["rows"][0]["available_time"] is None
    assert data["preview_scope"].startswith("current page only")


def test_preview_keeps_different_source_and_split_groups_distinct():
    reader = ResultReader()
    alternative = deepcopy(reader.results_by_id["result_A"])
    alternative.update(
        {
            "result_id": "result_alt",
            "source_ref": "source_alt@1",
            "split_ref": {"split_id": "development_v1"},
            "producer_run_id": "run_alt",
        }
    )
    reader.results_by_id["result_alt"] = alternative
    client = _client(reader)
    response = client.post(
        "/api/v1/results/preview",
        json={"result_refs": ["result_A", "result_alt"]},
    )
    assert response.status_code == 200, response.text
    metadata = response.json()["data"]["result_metadata"]
    assert {(item["source_ref"], item["split_id"]) for item in metadata} == {
        (SOURCE_REF, "train_v1"),
        ("source_alt@1", "development_v1"),
    }
    assert len(response.json()["data"]["rows"]) == 2


def test_preview_rejects_reference_and_row_limits_before_owner_call():
    reader = ResultReader()
    client = _client(reader)
    refs = [f"result_{index}" for index in range(101)]
    too_many = client.post(
        "/api/v1/results/preview",
        json={"result_refs": refs, "limit": 100},
    )
    assert too_many.status_code == 422
    assert too_many.json()["error"]["code"] == "INVALID_CONFIG"
    assert reader.preview_calls == []

    repeated = client.post(
        "/api/v1/results/preview",
        json={"result_refs": ["result_A"] * 101, "limit": 100},
    )
    assert repeated.status_code == 422
    assert repeated.json()["error"]["code"] == "INVALID_CONFIG"
    assert reader.preview_calls == []

    too_large = client.post(
        "/api/v1/results/preview",
        json={"result_refs": ["result_A"], "limit": 501},
    )
    assert too_large.status_code == 422
    assert reader.preview_calls == []

    unknown = client.post(
        "/api/v1/results/preview",
        json={"result_refs": ["result_A"], "sql": "select *"},
    )
    assert unknown.status_code == 422
    assert unknown.json()["error"]["details"]["unknown"] == ["sql"]


def test_study_results_group_coverage_by_real_split_metadata():
    reader = ResultReader()
    reader.results_by_id["result_B"]["split_ref"] = {
        "split_id": "development_v1",
        "uri": "file:///fixture-development-split.json",
    }
    reader.results_by_id["result_C"]["split_ref"] = {
        "split_id": "development_v1",
        "uri": "file:///fixture-development-split.json",
    }
    response = _client(reader).get(
        f"/studies/{STUDY_ID}",
        params={"tab": "results", "revision": 3, "tz": "utc"},
    )
    assert response.status_code == 200, response.text[:1200]
    assert "Source / split 分组" in response.text
    assert "split train_v1" in response.text
    assert "split development_v1" in response.text


def test_result_detail_traces_producer_consumer_and_preserves_unknown_available_time():
    reader = ResultReader()
    client = _client(reader)
    response = client.get(f"/results/result_A?study_id={STUDY_ID}")
    assert response.status_code == 200, response.text[:1200]
    for value in (
        "result_A",
        "feature_A@1",
        "source@1",
        "train_v1",
        "run_A",
        "run_B",
        "PRODUCER",
        "CACHED",
        "null / 未知",
    ):
        assert value in response.text
    assert reader.preview_calls[-1]["result_refs"] == ["result_A"]


def test_missing_artifact_is_explicit_and_does_not_become_zero_rows():
    reader = ResultReader()
    reader.missing_preview = True
    client = _client(reader)
    page_response = client.get(f"/results/result_A?study_id={STUDY_ID}")
    assert page_response.status_code == 200
    assert "ARTIFACT_INVALID" in page_response.text
    assert "不会被旧缓存、零行或空表替代" in page_response.text

    api_response = client.post(
        "/api/v1/results/preview",
        json={"result_refs": ["result_A"]},
    )
    assert api_response.status_code == 422
    assert api_response.json()["error"]["code"] == "ARTIFACT_INVALID"


def test_zero_row_preview_is_distinct_from_missing_artifact():
    reader = ResultReader()
    reader.empty_preview = True
    client = _client(reader)
    response = client.post(
        "/api/v1/results/preview",
        json={"result_refs": ["result_A"]},
    )
    assert response.status_code == 200
    data = response.json()["data"]
    assert data["rows"] == []
    assert data["health_verification"] == "verified"

    page_response = client.get(f"/results/result_A?study_id={STUDY_ID}")
    assert page_response.status_code == 200
    assert "当前页为 0 行" in page_response.text
    assert "ARTIFACT_INVALID" not in page_response.text


def test_coverage_lineage_errors_and_timeout_map_to_stable_http_codes():
    reader = ResultReader()
    client = _client(reader)
    coverage = client.post(
        "/api/v1/coverage/query",
        json={
            "study_id": STUDY_ID,
            "source_refs": [SOURCE_REF],
            "scope": reader.study["default_scope"],
            "feature_set_ref": SET_ABC,
            "verify": False,
        },
    )
    assert coverage.status_code == 200
    assert coverage.json()["data"]["targets"][2]["status"] == "PARTIAL"

    lineage = client.get(f"/api/v1/results/result_A/lineage?study_id={STUDY_ID}")
    assert lineage.status_code == 200
    assert lineage.json()["data"]["producer"]["run_id"] == "run_A"
    assert lineage.json()["data"]["items"][0]["consumer_run_id"] == "run_B"

    reader.timeout_coverage = True
    timed_out = client.post(
        "/api/v1/coverage/query",
        json={
            "study_id": STUDY_ID,
            "source_refs": [SOURCE_REF],
            "scope": reader.study["default_scope"],
            "feature_set_ref": SET_ABC,
        },
    )
    assert timed_out.status_code == 504
    assert timed_out.json()["error"]["retryable"] is True


def test_results_query_and_lineage_reject_unknown_fields():
    client = _client(ResultReader())
    response = client.post(
        "/api/v1/results/query",
        json={"filters": {"study_id": STUDY_ID}, "verify": False, "raw_sql": "x"},
    )
    assert response.status_code == 422
    assert response.json()["error"]["details"]["unknown"] == ["raw_sql"]

    missing_study = client.get("/api/v1/results/result_A/lineage")
    assert missing_study.status_code == 422
    assert missing_study.json()["error"]["code"] == "INVALID_REQUEST"

    unknown_query = client.get(
        f"/api/v1/results/result_A/lineage?study_id={STUDY_ID}&path=/etc/passwd"
    )
    assert unknown_query.status_code == 422
    assert unknown_query.json()["error"]["details"]["unknown"] == ["path"]


@pytest.mark.parametrize(
    "query,expected",
    [
        (
            "tab=results&source="
            + SOURCE_REF
            + "&feature_set="
            + SET_ABC
            + "&start=2026-01-05T09:00:00%2B08:00",
            "同时提供",
        ),
        (
            "tab=not-real",
            "Study tab 无效",
        ),
    ],
)
def test_study_results_context_errors(query, expected):
    response = _client(ResultReader()).get(f"/studies/{STUDY_ID}?{query}")
    assert response.status_code in {200, 422}
    assert expected in response.text
