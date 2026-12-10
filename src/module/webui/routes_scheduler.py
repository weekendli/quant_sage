"""Fixed, read-only Scheduler pages and JSON API."""

from __future__ import annotations

from typing import Any

from fastapi import APIRouter, Request

from .http import optional_text, page_limit, query_only, render, request_id
from .projections import api_envelope
from .reader import ReadOnlyRpcError, ResearchReader
from .scheduler_projections import (
    LIST_FILTER_PARAMS,
    VIEW_LABELS,
    scheduler_clear_url,
    scheduler_detail_url,
    scheduler_feature_set_url,
    scheduler_filters,
    scheduler_list_url,
    scheduler_run_url,
    scheduler_section_links,
    scheduler_section_url,
    scheduler_study_url,
    scheduler_view_url,
)

router = APIRouter()

_LIST_PARAMS = set(LIST_FILTER_PARAMS)
_PAGE_PARAMS = _LIST_PARAMS | {"tz", "section", "section_cursor", "section_limit"}
_SECTIONS = {"stages", "inputs", "artifacts"}


def _reader(request: Request) -> ResearchReader:
    return request.app.state.reader


def _bounded_query(
    request: Request,
    name: str,
    *,
    default: int,
    maximum: int = 100,
) -> int:
    value = optional_text(request, name)
    if value is None:
        return default
    try:
        parsed = int(value)
    except ValueError as exc:
        raise ReadOnlyRpcError("INVALID_REQUEST", f"{name} 必须是整数") from exc
    if not 1 <= parsed <= maximum:
        raise ReadOnlyRpcError(
            "INVALID_REQUEST",
            f"{name} 必须在 1 到 {maximum} 之间",
        )
    return parsed


def _task_filters(request: Request) -> dict[str, Any]:
    values = {
        name: optional_text(request, name)
        for name in (
            "view",
            "task_kind",
            "dispatch_status",
            "run_status",
            "run_id",
            "run_id_prefix",
            "created_from",
            "created_to",
        )
    }
    if values["run_id"] is not None and values["run_id_prefix"] is not None:
        raise ReadOnlyRpcError(
            "INVALID_REQUEST",
            "run_id 与 run_id_prefix 不能同时使用",
        )
    values["limit"] = page_limit(request)
    values["cursor"] = optional_text(request, "cursor")
    return {key: value for key, value in values.items() if value is not None}


def _section_args(request: Request) -> tuple[str | None, int, str | None]:
    section = optional_text(request, "section")
    if section is not None and section not in _SECTIONS:
        raise ReadOnlyRpcError(
            "INVALID_REQUEST",
            "section 必须是 stages、inputs 或 artifacts",
        )
    return (
        section,
        _bounded_query(request, "section_limit", default=50),
        optional_text(request, "section_cursor"),
    )


@router.get("/scheduler")
def scheduler_page(request: Request):
    query_only(request, _LIST_PARAMS | {"tz"})
    reader = _reader(request)
    filters = _task_filters(request)
    summary = reader.scheduler_summary()
    tasks = reader.scheduler_tasks(**filters)
    return render(
        request,
        "scheduler/overview.html",
        active_nav="scheduler",
        page_title="Scheduler",
        summary=summary,
        page=tasks,
        filters=filters,
        view_labels=VIEW_LABELS,
        view_url=lambda view, status=None: scheduler_view_url(
            request, view, dispatch_status=status
        ),
        clear_url=scheduler_clear_url(request),
        detail_url=lambda run_id: scheduler_detail_url(
            run_id, scheduler_filters(request)
        ),
    )


@router.get("/scheduler/tasks/{run_id}")
def scheduler_detail_page(request: Request, run_id: str):
    query_only(request, _PAGE_PARAMS)
    reader = _reader(request)
    section, section_limit, section_cursor = _section_args(request)
    detail = reader.scheduler_task(run_id)
    section_page = None
    if section == "stages":
        section_page = reader.scheduler_stages(
            run_id,
            limit=section_limit,
            cursor=section_cursor,
        )
    elif section in {"inputs", "artifacts"}:
        section_page = reader.scheduler_refs(
            run_id,
            section=section,
            limit=section_limit,
            cursor=section_cursor,
        )
    context = detail.get("context") or {}
    study = context.get("study_id") or {}
    revision = context.get("study_revision") or {}
    feature_set = context.get("feature_set_ref") or {}
    summary = detail.get("summary") or {}
    can_open_run = (
        detail.get("task_kind") == "feature"
        and summary.get("run_status") is not None
    )
    return render(
        request,
        "scheduler/detail.html",
        active_nav="scheduler",
        page_title=f"Scheduler {run_id}",
        detail=detail,
        times=detail.get("times") or {},
        errors=detail.get("errors") or {},
        section=section,
        section_page=section_page,
        section_links=scheduler_section_links(request, section_page),
        section_url=lambda name: scheduler_section_url(request, name),
        back_url=scheduler_list_url(scheduler_filters(request)),
        study_url=scheduler_study_url(study.get("value"), revision.get("value")),
        feature_set_url=scheduler_feature_set_url(feature_set.get("value")),
        run_url=scheduler_run_url(run_id) if can_open_run else None,
    )


@router.get("/api/scheduler/summary")
def scheduler_summary_api(request: Request):
    query_only(request, set())
    return api_envelope(
        _reader(request).scheduler_summary(),
        request_id=request_id(request),
    )


@router.get("/api/scheduler/tasks")
def scheduler_tasks_api(request: Request):
    query_only(request, _LIST_PARAMS)
    data = _reader(request).scheduler_tasks(**_task_filters(request))
    return api_envelope(data, request_id=request_id(request))


@router.get("/api/scheduler/tasks/{run_id}")
def scheduler_task_api(request: Request, run_id: str):
    query_only(request, set())
    return api_envelope(
        _reader(request).scheduler_task(run_id),
        request_id=request_id(request),
    )


@router.get("/api/scheduler/tasks/{run_id}/stages")
def scheduler_stages_api(request: Request, run_id: str):
    query_only(request, {"limit", "cursor"})
    return api_envelope(
        _reader(request).scheduler_stages(
            run_id,
            limit=page_limit(request),
            cursor=optional_text(request, "cursor"),
        ),
        request_id=request_id(request),
    )


@router.get("/api/scheduler/tasks/{run_id}/refs")
def scheduler_refs_api(request: Request, run_id: str):
    query_only(request, {"section", "limit", "cursor"})
    section = optional_text(request, "section")
    if section not in {"inputs", "artifacts"}:
        raise ReadOnlyRpcError(
            "INVALID_REQUEST",
            "section 必须是 inputs 或 artifacts",
        )
    return api_envelope(
        _reader(request).scheduler_refs(
            run_id,
            section=section,
            limit=page_limit(request),
            cursor=optional_text(request, "cursor"),
        ),
        request_id=request_id(request),
    )


__all__ = ["router"]
