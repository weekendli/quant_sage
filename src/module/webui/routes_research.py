"""Study result workbench, set comparison, and bounded result preview routes."""

from __future__ import annotations

from collections import OrderedDict
from collections.abc import Mapping, Sequence
from typing import Any

from fastapi import APIRouter, Request

from quantsage_discovery.core.registry import utc_now

from .http import (
    json_object,
    optional_int,
    optional_text,
    page_limit,
    query_only,
    render,
    request_id,
)
from .projections import api_envelope, page_query_links
from .reader import ReadOnlyRpcError, ResearchReader

router = APIRouter()

MAX_RESULT_REFS = 100
MAX_PREVIEW_ROWS = 500
PREVIEW_COLUMNS = {
    "event_time",
    "available_time",
    "instrument_id",
    "trade_date",
    "session_id",
    "value",
}


def _reader(request: Request) -> ResearchReader:
    return request.app.state.reader


def _text(value: Any, field: str) -> str:
    if not isinstance(value, str) or not value.strip() or value != value.strip():
        raise ReadOnlyRpcError("INVALID_REQUEST", f"{field} 必须是非空字符串")
    return value


def _string_list(
    value: Any,
    field: str,
    *,
    allow_empty: bool = False,
    allow_duplicates: bool = False,
) -> list[str]:
    if not isinstance(value, list) or (not value and not allow_empty):
        raise ReadOnlyRpcError("INVALID_REQUEST", f"{field} 必须是非空字符串数组")
    result = [_text(item, f"{field}[]") for item in value]
    if not allow_duplicates and len(set(result)) != len(result):
        raise ReadOnlyRpcError("INVALID_REQUEST", f"{field} 不得包含重复值")
    return result


def _bounded_int(value: Any, field: str, *, minimum: int, maximum: int) -> int:
    if type(value) is not int or not minimum <= value <= maximum:
        raise ReadOnlyRpcError("INVALID_REQUEST", f"{field} 必须是 {minimum} 到 {maximum} 的整数")
    return value


def _query_bool(request: Request, name: str = "verify") -> bool:
    value = optional_text(request, name)
    if value is None:
        return False
    if value.casefold() in {"0", "false", "no", "off"}:
        return False
    if value.casefold() in {"1", "true", "yes", "on"}:
        return True
    raise ReadOnlyRpcError("INVALID_REQUEST", f"{name} 必须是布尔值")


def _request_limit(request: Request, name: str, default: int, maximum: int) -> int:
    value = optional_text(request, name)
    if value is None:
        return default
    try:
        parsed = int(value)
    except ValueError as exc:
        raise ReadOnlyRpcError("INVALID_REQUEST", f"{name} 必须是整数") from exc
    return _bounded_int(parsed, name, minimum=1, maximum=maximum)


def _csv(value: str | None) -> list[str] | None:
    if value is None:
        return None
    items = [item.strip() for item in value.split(",") if item.strip()]
    return list(dict.fromkeys(items)) or None


def _unique_refs(values: Sequence[str]) -> list[str]:
    return list(OrderedDict.fromkeys(values))


def _scope_from_query(request: Request, default_scope: Mapping[str, Any] | None) -> dict[str, Any]:
    scope: dict[str, Any] = {}
    instrument = optional_text(request, "instrument")
    if instrument:
        scope["instruments"] = _csv(instrument) or []
    elif isinstance(default_scope, Mapping) and default_scope.get("instruments"):
        scope["instruments"] = list(default_scope["instruments"])

    start = optional_text(request, "start")
    end = optional_text(request, "end")
    if start is not None or end is not None:
        if start is None or end is None:
            raise ReadOnlyRpcError("INVALID_REQUEST", "start 与 end 必须同时提供")
        scope["start"] = start
        scope["end"] = end
    elif (
        isinstance(default_scope, Mapping)
        and default_scope.get("start")
        and default_scope.get("end")
    ):
        scope["start"] = default_scope["start"]
        scope["end"] = default_scope["end"]

    trade_dates = _csv(optional_text(request, "trade_date"))
    if trade_dates is not None:
        scope["trade_dates"] = trade_dates
    sessions = _csv(optional_text(request, "session"))
    if sessions is not None:
        scope["session_filter"] = sessions
    elif isinstance(default_scope, Mapping) and default_scope.get("session_filter"):
        scope["session_filter"] = list(default_scope["session_filter"])
    return scope


def _scope_ready(scope: Mapping[str, Any]) -> bool:
    return bool(scope.get("instruments") and scope.get("start") and scope.get("end"))


def _definition_rows(feature_set: Mapping[str, Any]) -> list[dict[str, Any]]:
    rows = []
    for item in feature_set.get("resolved_items") or []:
        if not isinstance(item, Mapping):
            continue
        for output in item.get("outputs") or []:
            if not isinstance(output, Mapping):
                continue
            rows.append(
                {
                    "item_id": item.get("item_id"),
                    "alias": item.get("alias") or item.get("item_id"),
                    "output_id": output.get("output_id"),
                    "feature_ref": output.get("feature_ref"),
                    "definition_hash": output.get("definition_hash"),
                    "state": output.get("status") or item.get("status"),
                }
            )
    return rows


def _definition_key(row: Mapping[str, Any]) -> tuple[str, str]:
    return str(row.get("feature_ref") or ""), str(row.get("definition_hash") or "")


def _definition_view(rows: Sequence[Mapping[str, Any]]) -> list[dict[str, Any]]:
    grouped: OrderedDict[tuple[str, str], dict[str, Any]] = OrderedDict()
    for row in sorted(
        rows,
        key=lambda item: (
            str(item.get("feature_ref") or ""),
            str(item.get("definition_hash") or ""),
            str(item.get("item_id") or ""),
            str(item.get("output_id") or ""),
        ),
    ):
        key = _definition_key(row)
        current = grouped.setdefault(
            key,
            {
                "feature_ref": key[0],
                "definition_hash": key[1],
                "references": [],
            },
        )
        current["references"].append(
            {
                "item_id": row.get("item_id"),
                "alias": row.get("alias"),
                "output_id": row.get("output_id"),
                "state": row.get("state"),
            }
        )
    return list(grouped.values())


def _definition_diff(
    left_rows: Sequence[Mapping[str, Any]], right_rows: Sequence[Mapping[str, Any]]
) -> dict[str, Any]:
    left = {_definition_key(row): row for row in _definition_view(left_rows)}
    right = {_definition_key(row): row for row in _definition_view(right_rows)}
    common = [left[key] for key in sorted(left.keys() & right.keys())]
    left_only = [left[key] for key in sorted(left.keys() - right.keys())]
    right_only = [right[key] for key in sorted(right.keys() - left.keys())]
    return {
        "common_definitions": common,
        "left_only": left_only,
        "right_only": right_only,
        "added_definitions": {"left": left_only, "right": right_only},
        "removed_definitions": {"left": right_only, "right": left_only},
        "matching_rule": "feature_ref + definition_hash; names are never merged",
    }


def _target_result_refs(coverage: Mapping[str, Any]) -> list[str]:
    refs: list[str] = []
    for target in coverage.get("targets") or []:
        if not isinstance(target, Mapping):
            continue
        for ref in target.get("result_refs") or []:
            if isinstance(ref, str) and ref:
                refs.append(ref)
    return _unique_refs(refs)


def _split_metadata(
    result_refs: Sequence[str],
    metadata_by_id: Mapping[str, Mapping[str, Any]],
) -> dict[str, Any]:
    split_ids = sorted({
        str(item["split_id"])
        for ref in result_refs
        for item in [metadata_by_id.get(ref)]
        if isinstance(item, Mapping)
        and isinstance(item.get("split_id"), str)
        and item["split_id"]
    })
    return {
        "split_ids": split_ids,
        "split_id": split_ids[0] if len(split_ids) == 1 else None,
        "split_label": (
            split_ids[0]
            if len(split_ids) == 1
            else ("MIXED SPLITS: " + " + ".join(split_ids) if split_ids else "unknown")
        ),
        "split_mixed": len(split_ids) > 1,
    }


def _coverage_groups(
    coverage: Mapping[str, Any],
    *,
    result_metadata: Sequence[Mapping[str, Any]] | None = None,
) -> list[dict[str, Any]]:
    metadata_by_id = {
        str(item["result_id"]): item
        for item in result_metadata or []
        if isinstance(item, Mapping) and isinstance(item.get("result_id"), str)
    }
    grouped: dict[str, list[dict[str, Any]]] = {}
    for target in coverage.get("targets") or []:
        if not isinstance(target, Mapping):
            continue
        source_ref = str(target.get("source_ref") or "unknown")
        split = _split_metadata(target.get("result_refs") or [], metadata_by_id)
        key = (
            source_ref
            + " · split "
            + (split["split_label"] if split["split_ids"] else "unknown")
        )
        grouped.setdefault(key, []).append({**dict(target), **split})
    return [
        {
            "source_ref": targets[0].get("source_ref"),
            "split_ids": sorted({
                split_id for target in targets for split_id in target["split_ids"]
            }),
            "split_label": (
                targets[0]["split_label"]
                if all(
                    target["split_label"] == targets[0]["split_label"]
                    for target in targets
                )
                else "MIXED SPLITS"
            ),
            "split_mixed": any(target["split_mixed"] for target in targets),
            "group_label": group_key,
            "targets": targets,
            "status_counts": _status_counts(targets),
        }
        for group_key, targets in sorted(grouped.items())
    ]


def _status_counts(items: Sequence[Mapping[str, Any]]) -> dict[str, int]:
    counts: dict[str, int] = {}
    for item in items:
        key = str(item.get("status") or "UNKNOWN")
        counts[key] = counts.get(key, 0) + 1
    return dict(sorted(counts.items()))


def _result_metadata(
    reader: ResearchReader,
    coverage_items: Sequence[Mapping[str, Any]],
    *,
    study_id: str | None = None,
) -> tuple[list[dict[str, Any]], bool]:
    refs: list[str] = []
    for coverage in coverage_items:
        refs.extend(_target_result_refs(coverage))
    refs = _unique_refs(refs)
    included = refs[:MAX_RESULT_REFS]
    if not included:
        return [], len(refs) > len(included)
    filters: dict[str, Any] = {"result_ids": included}
    if study_id:
        filters["study_id"] = study_id
    page = reader.results(filters=filters, limit=len(included), verify=False)
    metadata = []
    for item in page.get("items") or []:
        split_ref = item.get("split_ref")
        if not isinstance(split_ref, Mapping):
            split_ref = {}
        metadata.append(
            {
                "result_id": item.get("result_id"),
                "feature_ref": item.get("feature_ref"),
                "definition_hash": item.get("definition_hash"),
                "source_ref": item.get("source_ref"),
                "split_id": split_ref.get("split_id"),
                "split_ref": dict(split_ref),
                "producer_run_id": item.get("producer_run_id"),
                "processed_scope": item.get("processed_scope"),
                "health": item.get("health"),
                "quality": item.get("quality"),
            }
        )
    return metadata, len(refs) > len(included)


def _comparison_data(
    reader: ResearchReader,
    *,
    study_id: str,
    left_ref: str,
    right_ref: str,
    source_refs: list[str],
    scope: Mapping[str, Any],
    revision: int | None = None,
    verify: bool = False,
) -> dict[str, Any]:
    study = reader.get_study(study_id, revision=revision)
    if left_ref not in study.get("feature_set_refs", []):
        raise ReadOnlyRpcError("UNKNOWN_REF", f"FeatureSet 未关联到 Study: {left_ref}")
    if right_ref not in study.get("feature_set_refs", []):
        raise ReadOnlyRpcError("UNKNOWN_REF", f"FeatureSet 未关联到 Study: {right_ref}")
    if not set(source_refs).issubset(set(study.get("source_refs") or [])):
        raise ReadOnlyRpcError("INVALID_CONFIG", "source_refs 超出 Study 登记范围")
    if not scope.get("instruments") or "start" not in scope or "end" not in scope:
        raise ReadOnlyRpcError("INVALID_CONFIG", "对照必须提供 instruments、start、end")

    left_set = reader.get_feature_set(left_ref)
    right_set = reader.get_feature_set(right_ref)
    if left_set.get("status") != "frozen" or right_set.get("status") != "frozen":
        raise ReadOnlyRpcError("INVALID_CONFIG", "集合对照只接受 frozen FeatureSet")

    left_coverage = reader.coverage(
        study_id,
        revision=study.get("revision"),
        source_refs=source_refs,
        scope=dict(scope),
        feature_set_ref=left_ref,
        verify=verify,
    )
    right_coverage = reader.coverage(
        study_id,
        revision=study.get("revision"),
        source_refs=source_refs,
        scope=dict(scope),
        feature_set_ref=right_ref,
        verify=verify,
    )
    diff = _definition_diff(_definition_rows(left_set), _definition_rows(right_set))
    result_meta, meta_truncated = _result_metadata(
        reader, [left_coverage, right_coverage], study_id=study_id
    )
    joint_refs = _unique_refs(
        _target_result_refs(left_coverage) + _target_result_refs(right_coverage)
    )
    return {
        "schema_version": "feature_set_comparison_v1",
        "study_id": study_id,
        "revision": study.get("revision"),
        "source_refs": source_refs,
        "scope": dict(scope),
        "left": {
            "feature_set_ref": left_ref,
            "name": left_set.get("name"),
            "config_hash": left_set.get("config_hash"),
            "definitions": _definition_view(_definition_rows(left_set)),
            "coverage": left_coverage,
            "coverage_groups": _coverage_groups(
                left_coverage, result_metadata=result_meta
            ),
            "result_refs": _target_result_refs(left_coverage),
        },
        "right": {
            "feature_set_ref": right_ref,
            "name": right_set.get("name"),
            "config_hash": right_set.get("config_hash"),
            "definitions": _definition_view(_definition_rows(right_set)),
            "coverage": right_coverage,
            "coverage_groups": _coverage_groups(
                right_coverage, result_metadata=result_meta
            ),
            "result_refs": _target_result_refs(right_coverage),
        },
        **diff,
        "joint_result_refs": joint_refs,
        "result_metadata": result_meta,
        "result_metadata_truncated": meta_truncated,
        "preview_policy": (
            "Long-table preview only; no fill, as-of join, wide-table construction, "
            "or cross-source/split substitution."
        ),
        "health_verification": "verified" if verify else "unverified",
        "queried_at": utc_now(),
    }


def _coverage_rows(
    feature_set: Mapping[str, Any],
    coverage: Mapping[str, Any],
    *,
    result_metadata: Sequence[Mapping[str, Any]] | None = None,
) -> list[dict[str, Any]]:
    targets = [item for item in coverage.get("targets") or [] if isinstance(item, Mapping)]
    metadata_by_id = {
        str(item["result_id"]): item
        for item in result_metadata or []
        if isinstance(item, Mapping) and isinstance(item.get("result_id"), str)
    }
    rows = []
    for definition in _definition_rows(feature_set):
        matches = [
            target
            for target in targets
            if target.get("feature_ref") == definition["feature_ref"]
            and target.get("definition_hash") == definition["definition_hash"]
        ]
        if not matches:
            rows.append(
                {
                    **definition,
                    "source_ref": "未匹配",
                    "status": "UNKNOWN",
                    "execution_status": "UNKNOWN",
                    "requested_intervals": [],
                    "processed_intervals": [],
                    "unprocessed_intervals": [],
                    "source_gaps": [],
                    "result_refs": [],
                    "producer_run_ids": [],
                    "health_verification": {"status": "unverified"},
                    "observed_points": None,
                    "valid_points": None,
                    "na_points": None,
                    "counts_unverified": True,
                    "split_ids": [],
                    "split_id": None,
                    "split_label": "unknown",
                    "split_mixed": False,
                }
            )
            continue
        for target in matches:
            split = _split_metadata(target.get("result_refs") or [], metadata_by_id)
            rows.append(
                {
                    **definition,
                    **{
                        key: target.get(key)
                        for key in (
                            "source_ref",
                            "status",
                            "execution_status",
                            "available",
                            "backlog_state",
                            "requested_intervals",
                            "processed_intervals",
                            "unprocessed_intervals",
                            "source_gaps",
                            "result_refs",
                            "producer_run_ids",
                            "health_verification",
                            "health_history",
                            "observed_points",
                            "valid_points",
                            "na_points",
                            "counts_unverified",
                            "needs_repair",
                            "diagnostics",
                            "suggested_work",
                        )
                    },
                    **split,
                }
            )
    return rows


def _study_results_context(
    request: Request,
    reader: ResearchReader,
    study: Mapping[str, Any],
) -> dict[str, Any]:
    query_source = optional_text(request, "source")
    query_feature_set = optional_text(request, "feature_set")
    source_refs = list(study.get("source_refs") or [])
    set_refs = list(study.get("feature_set_refs") or [])
    reasons: list[str] = []

    source_ref = query_source
    if source_ref is None:
        if len(source_refs) == 1:
            source_ref = source_refs[0]
        elif source_refs:
            reasons.append("Study 有多个 DataSource，必须显式选择")
        else:
            reasons.append("Study 未登记 DataSource")
    elif source_ref not in source_refs:
        raise ReadOnlyRpcError("INVALID_CONFIG", "所选 DataSource 不属于当前 Study")

    feature_set_ref = query_feature_set
    if feature_set_ref is None:
        feature_set_ref = study.get("default_feature_set_ref")
    if feature_set_ref is None:
        if set_refs:
            reasons.append("Study 未提供 default_feature_set_ref，必须显式选择")
        else:
            reasons.append("Study 未关联 FeatureSet")
    elif feature_set_ref not in set_refs:
        raise ReadOnlyRpcError("INVALID_CONFIG", "所选 FeatureSet 不属于当前 Study")

    scope = _scope_from_query(request, study.get("default_scope"))
    if not _scope_ready(scope):
        reasons.append("必须提供 instruments、start、end；不会自动选择全历史")

    context: dict[str, Any] = {
        "source_refs": source_refs,
        "feature_set_refs": set_refs,
        "source_ref": source_ref,
        "feature_set_ref": feature_set_ref,
        "scope": scope,
        "scope_ready": _scope_ready(scope),
        "selection_reasons": reasons,
        "verify": _query_bool(request),
        "feature_set": None,
        "coverage": None,
        "rows": [],
        "coverage_groups": [],
        "form": {
            "source": source_ref or "",
            "feature_set": feature_set_ref or "",
            "instrument": ", ".join(
                scope.get("instruments")
                or (
                    study.get("default_scope", {}).get("instruments", [])
                    if isinstance(study.get("default_scope"), Mapping)
                    else []
                )
            ),
            "start": scope.get("start")
            or (
                study.get("default_scope", {}).get("start")
                if isinstance(study.get("default_scope"), Mapping)
                else ""
            )
            or "",
            "end": scope.get("end")
            or (
                study.get("default_scope", {}).get("end")
                if isinstance(study.get("default_scope"), Mapping)
                else ""
            )
            or "",
            "trade_date": ", ".join(scope.get("trade_dates") or []),
            "session": ", ".join(scope.get("session_filter") or []),
        },
    }
    if reasons:
        return context

    assert source_ref is not None and feature_set_ref is not None
    feature_set = reader.get_feature_set(feature_set_ref)
    context["feature_set"] = feature_set
    if feature_set.get("status") != "frozen":
        context["selection_reasons"] = ["draft FeatureSet 只展示配置；冻结后才可查询结果覆盖"]
        return context
    coverage = reader.coverage(
        str(study["study_id"]),
        revision=study.get("revision"),
        source_refs=[source_ref],
        scope=scope,
        feature_set_ref=feature_set_ref,
        verify=context["verify"],
    )
    context["coverage"] = coverage
    result_meta, result_meta_truncated = _result_metadata(
        reader, [coverage], study_id=str(study["study_id"])
    )
    context["result_metadata"] = result_meta
    context["result_metadata_truncated"] = result_meta_truncated
    context["rows"] = _coverage_rows(
        feature_set, coverage, result_metadata=result_meta
    )
    context["coverage_groups"] = _coverage_groups(
        coverage, result_metadata=result_meta
    )
    return context


def _preview_body(
    body: Mapping[str, Any],
) -> tuple[list[str], list[str] | None, dict[str, Any] | None, int, str | None]:
    supplied_refs = _string_list(
        body.get("result_refs"),
        "result_refs",
        allow_empty=True,
        allow_duplicates=True,
    )
    if len(supplied_refs) > MAX_RESULT_REFS:
        raise ReadOnlyRpcError(
            "INVALID_CONFIG",
            f"result_refs 最多 {MAX_RESULT_REFS} 个引用",
        )
    refs = _unique_refs(supplied_refs)
    columns = body.get("columns")
    if columns is not None:
        columns = _string_list(columns, "columns", allow_empty=False)
        if len(columns) > 6:
            raise ReadOnlyRpcError("INVALID_CONFIG", "columns 最多包含 6 个字段")
        unknown = sorted(set(columns) - PREVIEW_COLUMNS)
        if unknown:
            raise ReadOnlyRpcError(
                "INVALID_CONFIG",
                "columns 包含不支持字段",
                details={"unknown": unknown},
            )
    scope = body.get("scope")
    if scope is not None and not isinstance(scope, Mapping):
        raise ReadOnlyRpcError("INVALID_CONFIG", "scope 必须是对象")
    limit = _bounded_int(body.get("limit", 100), "limit", minimum=1, maximum=MAX_PREVIEW_ROWS)
    cursor = body.get("cursor")
    if cursor is not None:
        cursor = _text(cursor, "cursor")
    return refs, columns, dict(scope) if scope is not None else None, limit, cursor


def _preview_data(
    reader: ResearchReader,
    *,
    result_refs: list[str],
    columns: list[str] | None,
    scope: dict[str, Any] | None,
    limit: int,
    cursor: str | None,
    study_id: str | None = None,
) -> dict[str, Any]:
    page = reader.preview_results(
        result_refs,
        columns=columns,
        scope=scope,
        limit=limit,
        cursor=cursor,
    )
    metadata, truncated = _result_metadata(
        reader,
        [
            {
                "targets": [
                    {"result_refs": result_refs},
                ]
            }
        ],
        study_id=study_id,
    )
    page["result_metadata"] = metadata
    page["result_metadata_truncated"] = truncated
    page["preview_scope"] = "current page only; not a full-range or backtest matrix"
    page["unique_result_refs"] = result_refs
    return page


@router.get("/studies/{study_id}/compare")
def study_compare_page(request: Request, study_id: str):
    query_only(
        request,
        {
            "left",
            "right",
            "revision",
            "source",
            "instrument",
            "start",
            "end",
            "trade_date",
            "session",
            "verify",
            "preview",
            "tz",
        },
    )
    reader = _reader(request)
    revision = optional_int(request, "revision")
    study = reader.get_study(study_id, revision=revision)
    left_ref = optional_text(request, "left")
    right_ref = optional_text(request, "right")
    source_ref = optional_text(request, "source")
    if source_ref is None and len(study.get("source_refs") or []) == 1:
        source_ref = study["source_refs"][0]
    comparison = None
    preview = None
    preview_error = None
    selection_reasons: list[str] = []
    scope = _scope_from_query(request, study.get("default_scope"))
    if left_ref is None or right_ref is None:
        selection_reasons.append("必须选择两个 frozen FeatureSet")
    if source_ref is None:
        selection_reasons.append("必须选择 DataSource")
    if not _scope_ready(scope):
        selection_reasons.append("必须提供 instruments、start、end")
    if not selection_reasons:
        comparison = _comparison_data(
            reader,
            study_id=study_id,
            left_ref=left_ref,
            right_ref=right_ref,
            source_refs=[source_ref],
            scope=scope,
            revision=study.get("revision"),
            verify=_query_bool(request),
        )
        if request.query_params.get("preview") in {"1", "true"}:
            try:
                preview = _preview_data(
                    reader,
                    result_refs=comparison["joint_result_refs"],
                    columns=None,
                    scope=None,
                    limit=100,
                    cursor=None,
                    study_id=study_id,
                )
            except ReadOnlyRpcError as exc:
                preview_error = exc
    return render(
        request,
        "study_compare.html",
        active_nav="studies",
        page_title=f"{study.get('name') or study_id} · 集合对照",
        study=study,
        study_id=study_id,
        comparison=comparison,
        preview=preview,
        preview_error=preview_error,
        selection_reasons=selection_reasons,
        scope=scope,
        source_ref=source_ref,
        left_ref=left_ref,
        right_ref=right_ref,
    )


@router.get("/results/{result_id}")
def result_detail_page(request: Request, result_id: str):
    query_only(
        request,
        {"study_id", "preview_limit", "preview_cursor", "lineage_cursor", "tz"},
    )
    reader = _reader(request)
    result_page = reader.results(
        filters={"result_ids": [result_id]},
        limit=1,
        verify=False,
    )
    items = result_page.get("items") or []
    if not items:
        raise ReadOnlyRpcError("UNKNOWN_REF", f"unknown FeatureResult: {result_id}")
    result = items[0]
    study_id = optional_text(request, "study_id")
    lineage = None
    if study_id is not None:
        lineage = reader.result_lineage(
            result_id,
            study_id,
            limit=50,
            cursor=optional_text(request, "lineage_cursor"),
        )
    limit = _request_limit(request, "preview_limit", 100, MAX_PREVIEW_ROWS)
    preview = None
    preview_error = None
    try:
        preview = _preview_data(
            reader,
            result_refs=[result_id],
            columns=None,
            scope=None,
            limit=limit,
            cursor=optional_text(request, "preview_cursor"),
            study_id=study_id,
        )
    except ReadOnlyRpcError as exc:
        preview_error = exc
    return render(
        request,
        "result_detail.html",
        active_nav="studies",
        page_title=f"Result {result_id}",
        result=result,
        result_id=result_id,
        study_id=study_id,
        lineage=lineage,
        preview=preview,
        preview_error=preview_error,
        lineage_links=(
            page_query_links(lineage, request, cursor_name="lineage_cursor") if lineage else {}
        ),
        preview_links=(
            page_query_links(preview, request, cursor_name="preview_cursor") if preview else {}
        ),
    )


# --- Fixed structured-query JSON API -----------------------------------------


@router.post("/api/v1/coverage/query")
async def coverage_query_api(request: Request):
    query_only(request, set())
    body = await json_object(
        request,
        required={"study_id", "source_refs", "scope", "feature_set_ref"},
        optional={"revision", "item_ids", "verify"},
    )
    source_refs = _string_list(body["source_refs"], "source_refs")
    if not isinstance(body["scope"], Mapping):
        raise ReadOnlyRpcError("INVALID_CONFIG", "scope 必须是对象")
    item_ids = body.get("item_ids")
    if item_ids is not None:
        item_ids = _string_list(item_ids, "item_ids")
    verify = body.get("verify", False)
    if type(verify) is not bool:
        raise ReadOnlyRpcError("INVALID_CONFIG", "verify 必须是布尔值")
    data = _reader(request).coverage(
        _text(body["study_id"], "study_id"),
        revision=body.get("revision"),
        source_refs=source_refs,
        scope=dict(body["scope"]),
        feature_set_ref=_text(body["feature_set_ref"], "feature_set_ref"),
        item_ids=item_ids,
        verify=verify,
    )
    return api_envelope(data, request_id=request_id(request))


@router.post("/api/v1/feature-set-comparison/query")
async def feature_set_comparison_api(request: Request):
    query_only(request, set())
    body = await json_object(
        request,
        required={"study_id", "left_ref", "right_ref", "source_refs", "scope"},
        optional={"revision", "verify"},
    )
    verify = body.get("verify", False)
    if type(verify) is not bool:
        raise ReadOnlyRpcError("INVALID_CONFIG", "verify 必须是布尔值")
    data = _comparison_data(
        _reader(request),
        study_id=_text(body["study_id"], "study_id"),
        left_ref=_text(body["left_ref"], "left_ref"),
        right_ref=_text(body["right_ref"], "right_ref"),
        source_refs=_string_list(body["source_refs"], "source_refs"),
        scope=dict(body["scope"]) if isinstance(body["scope"], Mapping) else _invalid_scope(),
        revision=body.get("revision"),
        verify=verify,
    )
    return api_envelope(data, request_id=request_id(request))


@router.post("/api/v1/results/query")
async def results_query_api(request: Request):
    query_only(request, set())
    body = await json_object(
        request,
        optional={"filters", "limit", "cursor", "verify"},
    )
    filters = body.get("filters", {})
    if not isinstance(filters, Mapping):
        raise ReadOnlyRpcError("INVALID_CONFIG", "filters 必须是对象")
    limit = _bounded_int(body.get("limit", 50), "limit", minimum=1, maximum=100)
    cursor = body.get("cursor")
    if cursor is not None:
        cursor = _text(cursor, "cursor")
    verify = body.get("verify", False)
    if type(verify) is not bool:
        raise ReadOnlyRpcError("INVALID_CONFIG", "verify 必须是布尔值")
    data = _reader(request).results(
        filters=dict(filters),
        limit=limit,
        cursor=cursor,
        verify=verify,
    )
    return api_envelope(data, request_id=request_id(request))


@router.post("/api/v1/results/preview")
async def results_preview_api(request: Request):
    query_only(request, set())
    body = await json_object(
        request,
        required={"result_refs"},
        optional={"columns", "scope", "limit", "cursor"},
    )
    refs, columns, scope, limit, cursor = _preview_body(body)
    data = _preview_data(
        _reader(request),
        result_refs=refs,
        columns=columns,
        scope=scope,
        limit=limit,
        cursor=cursor,
    )
    return api_envelope(data, request_id=request_id(request))


@router.get("/api/v1/results/{result_id}/lineage")
def result_lineage_api(request: Request, result_id: str):
    query_only(request, {"study_id", "limit", "cursor"})
    study_id = optional_text(request, "study_id")
    if study_id is None:
        raise ReadOnlyRpcError("INVALID_REQUEST", "study_id 是必填字段")
    data = _reader(request).result_lineage(
        result_id,
        study_id,
        limit=page_limit(request),
        cursor=optional_text(request, "cursor"),
    )
    return api_envelope(data, request_id=request_id(request))


def _invalid_scope() -> dict[str, Any]:
    raise ReadOnlyRpcError("INVALID_CONFIG", "scope 必须是对象")


__all__ = ["router", "study_results_context"]

# Imported by routes_catalog after this module is initialized; keeping the public
# alias avoids exposing implementation helpers as part of the reader contract.
study_results_context = _study_results_context
