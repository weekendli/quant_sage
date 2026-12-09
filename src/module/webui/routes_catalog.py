"""Read-only directory, detail, and discovery API routes."""

from __future__ import annotations

from typing import Any

from fastapi import APIRouter, Request

from .http import (
    json_object,
    optional_int,
    optional_text,
    page_limit,
    query_only,
    render,
    request_id,
)
from .projections import api_envelope, definition_summary
from .reader import ResearchReader
from .routes_research import study_results_context

router = APIRouter()


def _reader(request: Request) -> ResearchReader:
    return request.app.state.reader


def _feature_filters(request: Request) -> dict[str, Any]:
    q = optional_text(request, "q")
    kind = optional_text(request, "kind")
    status = optional_text(request, "status")
    step = optional_int(request, "step")
    return {
        key: value
        for key, value in {
            "q": q,
            "kind": kind,
            "status": status,
            "step": step,
            "limit": page_limit(request),
            "cursor": optional_text(request, "cursor"),
        }.items()
        if value is not None
    }


@router.get("/")
def home(request: Request):
    query_only(request, {"tz"})
    reader = _reader(request)
    environment = reader.environment()
    capability_counts = {}
    for category in ("template", "metric", "provider", "horizon"):
        capability_counts[category] = reader.capabilities(category=category, limit=1)
    sources = reader.sources(limit=1)
    studies = reader.studies(limit=1)
    feature_sets = reader.feature_sets(limit=1)
    return render(
        request,
        "index.html",
        active_nav="home",
        page_title="研究总览",
        environment=environment,
        capability_counts=capability_counts,
        sources=sources,
        studies=studies,
        feature_sets=feature_sets,
    )


@router.get("/features")
def features_page(request: Request):
    query_only(request, {"tab", "q", "kind", "status", "step", "limit", "cursor", "tz"})
    reader = _reader(request)
    tab = request.query_params.get("tab", "templates")
    if tab not in {"templates", "registered"}:
        from .reader import ReadOnlyRpcError

        raise ReadOnlyRpcError("INVALID_REQUEST", "Features tab 必须是 templates 或 registered")
    q = optional_text(request, "q")
    kind = optional_text(request, "kind")
    status = optional_text(request, "status")
    limit = page_limit(request)
    cursor = optional_text(request, "cursor")
    if tab == "templates":
        page = reader.capabilities(
            category="template",
            q=q,
            kind=kind,
            status=status,
            limit=limit,
            cursor=cursor,
        )
        table_kind = "templates"
    else:
        filters = {
            key: value
            for key, value in {
                "q": q,
                "kind": kind,
                "status": status,
                "limit": limit,
                "cursor": cursor,
            }.items()
            if value is not None
        }
        page = reader.features(**filters)
        table_kind = "registered"
    return render(
        request,
        "features.html",
        active_nav="features",
        page_title="Features",
        page=page,
        tab=tab,
        table_kind=table_kind,
        q=q,
        kind=kind,
        status=status,
        empty_title="暂无 Feature 定义",
        empty_hint=("当前代码目录或登记库没有匹配项。公式模板与具体已登记定义是不同对象。"),
    )


@router.get("/features/{ref:path}")
def feature_detail(request: Request, ref: str):
    query_only(request, {"tz"})
    feature = _reader(request).get_feature(ref)
    return render(
        request,
        "feature_detail.html",
        active_nav="features",
        page_title=feature.get("name") or ref,
        feature=feature,
        feature_ref=ref,
    )


@router.get("/calculators")
def calculators_page(request: Request):
    query_only(request, {"q", "kind", "status", "origin", "limit", "cursor", "tz"})
    page = _reader(request).capabilities(
        category="metric",
        q=optional_text(request, "q"),
        kind=optional_text(request, "kind"),
        status=optional_text(request, "status"),
        origin=optional_text(request, "origin"),
        limit=page_limit(request),
        cursor=optional_text(request, "cursor"),
    )
    return render(
        request,
        "calculators.html",
        active_nav="calculators",
        page_title="Statistical calculators",
        page=page,
        empty_title="暂无统计计算器",
        empty_hint="当前代码版本没有匹配的统计指标目录。",
    )


@router.get("/horizons")
def horizons_page(request: Request):
    query_only(request, {"q", "kind", "limit", "cursor", "tz"})
    page = _reader(request).capabilities(
        category="horizon",
        q=optional_text(request, "q"),
        kind=optional_text(request, "kind"),
        limit=page_limit(request),
        cursor=optional_text(request, "cursor"),
    )
    return render(
        request,
        "horizons.html",
        active_nav="horizons",
        page_title="Time horizons",
        page=page,
        empty_title="暂无时间规则",
        empty_hint="owner 没有返回 L/W/sampling/stride/H 的权威投影。",
    )


@router.get("/datasets")
def datasets_page(request: Request):
    query_only(request, {"q", "source_id", "limit", "cursor", "tz"})
    page = _reader(request).sources(
        q=optional_text(request, "q"),
        source_id=optional_text(request, "source_id"),
        limit=page_limit(request),
        cursor=optional_text(request, "cursor"),
    )
    return render(
        request,
        "datasets.html",
        active_nav="datasets",
        page_title="Datasets",
        page=page,
        empty_title="暂无已登记 DataSource",
        empty_hint="磁盘中的未登记数据不会由 Web UI 自动发现或接入。",
    )


@router.get("/datasets/{ref:path}")
def dataset_detail(request: Request, ref: str):
    query_only(request, {"tz"})
    source = _reader(request).get_source(ref)
    return render(
        request,
        "dataset_detail.html",
        active_nav="datasets",
        page_title=source.get("name") or ref,
        source=source,
        source_ref=ref,
    )


@router.get("/studies")
def studies_page(request: Request):
    query_only(request, {"q", "status", "source_ref", "limit", "cursor", "tz"})
    page = _reader(request).studies(
        q=optional_text(request, "q"),
        status=optional_text(request, "status"),
        source_ref=optional_text(request, "source_ref"),
        limit=page_limit(request),
        cursor=optional_text(request, "cursor"),
    )
    return render(
        request,
        "studies.html",
        active_nav="studies",
        page_title="Studies",
        page=page,
        empty_title="暂无 Study",
        empty_hint="Web UI 仅浏览既有研究，不会自动创建 Study。",
    )


@router.get("/studies/{study_id}")
def study_detail(request: Request, study_id: str):
    query_only(
        request,
        {
            "revision",
            "tab",
            "history_cursor",
            "tz",
            "source",
            "feature_set",
            "instrument",
            "start",
            "end",
            "trade_date",
            "session",
            "verify",
        },
    )
    reader = _reader(request)
    revision = optional_int(request, "revision")
    study = reader.get_study(study_id, revision=revision)
    tab = request.query_params.get("tab", "overview")
    if tab not in {"overview", "feature-sets", "runs", "results", "reviews"}:
        from .reader import ReadOnlyRpcError

        raise ReadOnlyRpcError("INVALID_REQUEST", "Study tab 无效")
    history = reader.study_history(
        study_id, limit=20, cursor=optional_text(request, "history_cursor")
    )
    feature_sets = reader.feature_sets(study_id=study_id, limit=20)
    runs = reader.runs(study_id=study_id, limit=20)
    reviews = reader.reviews(study_id, limit=20)
    results_context = study_results_context(request, reader, study) if tab == "results" else None
    return render(
        request,
        "study_detail.html",
        active_nav="studies",
        page_title=study.get("name") or study_id,
        study=study,
        study_id=study_id,
        tab=tab,
        history=history,
        feature_sets=feature_sets,
        runs=runs,
        reviews=reviews,
        results_context=results_context,
    )


@router.get("/feature-sets")
def feature_sets_page(request: Request):
    query_only(
        request,
        {"q", "study_id", "feature_set_id", "status", "limit", "cursor", "tz"},
    )
    page = _reader(request).feature_sets(
        q=optional_text(request, "q"),
        study_id=optional_text(request, "study_id"),
        feature_set_id=optional_text(request, "feature_set_id"),
        status=optional_text(request, "status"),
        limit=page_limit(request),
        cursor=optional_text(request, "cursor"),
    )
    return render(
        request,
        "feature_sets.html",
        active_nav="feature-sets",
        page_title="FeatureSets",
        page=page,
        empty_title="暂无 FeatureSet",
        empty_hint="集合是版本化配置；draft 与 frozen 状态分开显示。",
    )


@router.get("/feature-sets/{ref:path}")
def feature_set_detail(request: Request, ref: str):
    query_only(request, {"tz"})
    feature_set = _reader(request).get_feature_set(ref)
    definitions = definition_summary(feature_set)
    return render(
        request,
        "feature_set_detail.html",
        active_nav="feature-sets",
        page_title=feature_set.get("name") or ref,
        feature_set=feature_set,
        feature_set_ref=ref,
        definitions=definitions,
    )


@router.get("/runs/{run_id}")
def run_detail(request: Request, run_id: str):
    query_only(request, {"tz"})
    run = _reader(request).get_run(run_id)
    return render(
        request,
        "run_detail.html",
        active_nav="studies",
        page_title=f"Run {run_id}",
        run=run,
        run_id=run_id,
    )


# --- Fixed, read-only JSON API ------------------------------------------------


@router.get("/api/v1/capabilities")
def capabilities_api(request: Request):
    query_only(request, {"category", "kind", "q", "status", "origin", "limit", "cursor"})
    data = _reader(request).capabilities(
        category=optional_text(request, "category"),
        kind=optional_text(request, "kind"),
        q=optional_text(request, "q"),
        status=optional_text(request, "status"),
        origin=optional_text(request, "origin"),
        limit=page_limit(request),
        cursor=optional_text(request, "cursor"),
    )
    return api_envelope(data, request_id=request_id(request))


@router.get("/api/v1/environment")
def environment_api(request: Request):
    query_only(request, set())
    return api_envelope(_reader(request).environment(), request_id=request_id(request))


@router.post("/api/v1/environment/check")
async def environment_check_api(request: Request):
    query_only(request, set())
    await json_object(request)
    return api_envelope(_reader(request).probe_environment(), request_id=request_id(request))


@router.get("/api/v1/datasets")
def datasets_api(request: Request):
    query_only(request, {"q", "source_id", "limit", "cursor"})
    data = _reader(request).sources(
        q=optional_text(request, "q"),
        source_id=optional_text(request, "source_id"),
        limit=page_limit(request),
        cursor=optional_text(request, "cursor"),
    )
    return api_envelope(data, request_id=request_id(request))


@router.get("/api/v1/datasets/{ref:path}")
def dataset_get_api(request: Request, ref: str):
    query_only(request, set())
    return api_envelope(_reader(request).get_source(ref), request_id=request_id(request))


@router.get("/api/v1/studies")
def studies_api(request: Request):
    query_only(request, {"q", "status", "source_ref", "limit", "cursor"})
    data = _reader(request).studies(
        q=optional_text(request, "q"),
        status=optional_text(request, "status"),
        source_ref=optional_text(request, "source_ref"),
        limit=page_limit(request),
        cursor=optional_text(request, "cursor"),
    )
    return api_envelope(data, request_id=request_id(request))


@router.get("/api/v1/studies/{study_id}")
def study_get_api(request: Request, study_id: str):
    query_only(request, {"revision"})
    data = _reader(request).get_study(study_id, revision=optional_int(request, "revision"))
    return api_envelope(data, request_id=request_id(request))


@router.get("/api/v1/studies/{study_id}/history")
def study_history_api(request: Request, study_id: str):
    query_only(request, {"limit", "cursor"})
    data = _reader(request).study_history(
        study_id,
        limit=page_limit(request),
        cursor=optional_text(request, "cursor"),
    )
    return api_envelope(data, request_id=request_id(request))


@router.get("/api/v1/studies/{study_id}/reviews")
def study_reviews_api(request: Request, study_id: str):
    query_only(request, {"run_id", "result_ref", "limit", "cursor"})
    data = _reader(request).reviews(
        study_id,
        run_id=optional_text(request, "run_id"),
        result_ref=optional_text(request, "result_ref"),
        limit=page_limit(request),
        cursor=optional_text(request, "cursor"),
    )
    return api_envelope(data, request_id=request_id(request))


@router.get("/api/v1/feature-sets")
def feature_sets_api(request: Request):
    query_only(request, {"q", "study_id", "feature_set_id", "status", "limit", "cursor"})
    data = _reader(request).feature_sets(
        q=optional_text(request, "q"),
        study_id=optional_text(request, "study_id"),
        feature_set_id=optional_text(request, "feature_set_id"),
        status=optional_text(request, "status"),
        limit=page_limit(request),
        cursor=optional_text(request, "cursor"),
    )
    return api_envelope(data, request_id=request_id(request))


@router.get("/api/v1/feature-sets/{ref:path}")
def feature_set_get_api(request: Request, ref: str):
    query_only(request, set())
    return api_envelope(_reader(request).get_feature_set(ref), request_id=request_id(request))


@router.get("/api/v1/runs")
def runs_api(request: Request):
    query_only(
        request,
        {
            "study_id",
            "feature_set_ref",
            "status",
            "source_ref",
            "instrument_id",
            "start",
            "end",
            "limit",
            "cursor",
        },
    )
    data = _reader(request).runs(
        study_id=optional_text(request, "study_id"),
        feature_set_ref=optional_text(request, "feature_set_ref"),
        status=optional_text(request, "status"),
        source_ref=optional_text(request, "source_ref"),
        instrument_id=optional_text(request, "instrument_id"),
        start=optional_text(request, "start"),
        end=optional_text(request, "end"),
        limit=page_limit(request),
        cursor=optional_text(request, "cursor"),
    )
    return api_envelope(data, request_id=request_id(request))


@router.get("/api/v1/runs/{run_id}")
def run_get_api(request: Request, run_id: str):
    query_only(request, set())
    return api_envelope(_reader(request).get_run(run_id), request_id=request_id(request))


@router.get("/api/v1/features")
def features_api(request: Request):
    query_only(request, {"q", "kind", "step", "status", "limit", "cursor"})
    data = _reader(request).features(**_feature_filters(request))
    return api_envelope(data, request_id=request_id(request))


@router.get("/api/v1/features/{ref:path}")
def feature_get_api(request: Request, ref: str):
    query_only(request, set())
    return api_envelope(_reader(request).get_feature(ref), request_id=request_id(request))


__all__ = ["router"]
