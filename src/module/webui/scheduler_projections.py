"""Display-only projections and safe links for the Scheduler WebUI."""

from __future__ import annotations

from typing import Any
from urllib.parse import quote, urlencode

from fastapi import Request

from .projections import status_tone

LIST_FILTER_PARAMS = (
    "view",
    "task_kind",
    "dispatch_status",
    "run_status",
    "run_id",
    "run_id_prefix",
    "created_from",
    "created_to",
    "limit",
    "cursor",
)
RETURN_PARAMS = (*LIST_FILTER_PARAMS, "tz")
VIEW_LABELS = {
    "all": "全部",
    "running": "执行中",
    "queued": "待执行",
    "not_queued": "未入队",
    "terminal": "已结束调度",
}
TASK_KIND_LABELS = {
    "feature": "Feature",
    "event": "Event",
    "composite": "Composite",
    "phenomenon": "Phenomenon",
    "unknown": "Unknown",
    "all": "全部类型",
}


def _present(values: dict[str, Any]) -> dict[str, str]:
    return {
        key: str(value)
        for key, value in values.items()
        if value is not None and str(value) != ""
    }


def scheduler_filters(request: Request, *, include_cursor: bool = True) -> dict[str, str]:
    """Copy only public Scheduler filters; never accept an external return URL."""
    params = {
        key: request.query_params.get(key)
        for key in LIST_FILTER_PARAMS
        if include_cursor or key != "cursor"
    }
    if request.query_params.get("tz"):
        params["tz"] = request.query_params.get("tz")
    return _present(params)


def scheduler_list_url(params: dict[str, Any] | None = None) -> str:
    values = _present(dict(params or {}))
    return "/scheduler" + (f"?{urlencode(values)}" if values else "")


def scheduler_detail_url(run_id: str, params: dict[str, Any] | None = None) -> str:
    path = f"/scheduler/tasks/{quote(str(run_id), safe='@._:-')}"
    values = _present(dict(params or {}))
    return path + (f"?{urlencode(values)}" if values else "")


def scheduler_view_url(
    request: Request,
    view: str,
    *,
    dispatch_status: str | None = None,
) -> str:
    params = scheduler_filters(request, include_cursor=False)
    params.pop("dispatch_status", None)
    params["view"] = view
    if view == "all":
        params.pop("view", None)
    if dispatch_status is not None:
        params["dispatch_status"] = dispatch_status
    return scheduler_list_url(params)


def scheduler_clear_url(request: Request) -> str:
    tz = request.query_params.get("tz")
    return scheduler_list_url({"tz": tz} if tz else {})


def scheduler_section_url(request: Request, section: str) -> str:
    params = scheduler_filters(request)
    params.pop("section_cursor", None)
    params["section"] = section
    params["section_limit"] = request.query_params.get("section_limit", "50")
    return str(request.url.replace_query_params(**params))


def scheduler_section_links(
    request: Request,
    page: dict[str, Any] | None,
) -> dict[str, str | None]:
    if not isinstance(page, dict):
        return {"first": None, "next": None}
    params = dict(request.query_params)
    params.pop("section_cursor", None)
    first = str(request.url.replace_query_params(**params))
    next_cursor = page.get("next_cursor")
    if not next_cursor:
        return {"first": first, "next": None}
    params["section_cursor"] = str(next_cursor)
    return {
        "first": first,
        "next": str(request.url.replace_query_params(**params)),
    }


def scheduler_study_url(study_id: Any, revision: Any = None) -> str | None:
    if not isinstance(study_id, str) or not study_id:
        return None
    params: dict[str, str] = {"tab": "runs"}
    if revision is not None:
        params["revision"] = str(revision)
    return f"/studies/{quote(study_id, safe='@._:-')}?{urlencode(params)}"


def scheduler_feature_set_url(ref: Any) -> str | None:
    if not isinstance(ref, str) or not ref:
        return None
    return f"/feature-sets/{quote(ref, safe='@._:-')}"


def scheduler_dataset_url(ref: Any) -> str | None:
    if not isinstance(ref, str) or not ref:
        return None
    return f"/datasets/{quote(ref, safe='@._:-')}"


def scheduler_run_url(run_id: Any) -> str | None:
    if not isinstance(run_id, str) or not run_id:
        return None
    return f"/runs/{quote(run_id, safe='@._:-')}"


def dispatch_tone(value: Any) -> str:
    status = str(value or "unknown").casefold()
    if status == "done":
        return "neutral"
    if status == "failed":
        return "bad"
    if status == "unknown":
        return "bad"
    if status in {"running", "queued"}:
        return "warn"
    if status == "not_queued":
        return "muted"
    return status_tone(status)


def run_tone(value: Any) -> str:
    if str(value or "").casefold() == "partial":
        return "warn"
    return status_tone(value)


def task_kind_label(value: Any) -> str:
    key = str(value or "unknown")
    return TASK_KIND_LABELS.get(key, key)


def progress_percent(value: Any) -> str:
    if value is None or isinstance(value, bool):
        return "未知"
    try:
        numeric = float(value)
    except (TypeError, ValueError):
        return "未知"
    return f"{numeric * 100:.1f}%"


def progress_count(progress: dict[str, Any] | None) -> str:
    if not isinstance(progress, dict):
        return "未知"
    completed = progress.get("completed")
    total = progress.get("total")
    unit = progress.get("unit")
    if completed is None and total is None:
        return "未知"
    if total is None:
        return f"{completed} / 总量未知{(' ' + str(unit)) if unit else ''}"
    if completed is None:
        return f"完成数未知 / {total}{(' ' + str(unit)) if unit else ''}"
    return f"{completed} / {total}{(' ' + str(unit)) if unit else ''}"


def warning_text(item: Any) -> str:
    if isinstance(item, dict):
        code = item.get("code")
        message = item.get("message")
        if code and message:
            return f"{code}: {message}"
        return str(code or message or item)
    return str(item)


__all__ = [
    "LIST_FILTER_PARAMS",
    "RETURN_PARAMS",
    "TASK_KIND_LABELS",
    "VIEW_LABELS",
    "dispatch_tone",
    "progress_count",
    "progress_percent",
    "run_tone",
    "scheduler_clear_url",
    "scheduler_dataset_url",
    "scheduler_detail_url",
    "scheduler_feature_set_url",
    "scheduler_filters",
    "scheduler_list_url",
    "scheduler_run_url",
    "scheduler_section_links",
    "scheduler_section_url",
    "scheduler_study_url",
    "scheduler_view_url",
    "task_kind_label",
    "warning_text",
]
