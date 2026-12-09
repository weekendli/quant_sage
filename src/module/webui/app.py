"""FastAPI application factory for the read-only QuantSage Research Web UI."""

from __future__ import annotations

import json
import logging
from collections.abc import Sequence
from pathlib import Path
from typing import Any
from uuid import uuid4

from fastapi import FastAPI, Request
from fastapi.exceptions import RequestValidationError
from fastapi.responses import JSONResponse
from fastapi.staticfiles import StaticFiles
from fastapi.templating import Jinja2Templates
from starlette.exceptions import HTTPException as StarletteHTTPException
from starlette.middleware.trustedhost import TrustedHostMiddleware

from .feature_guide import feature_guide, metric_guide
from .http import render, request_id
from .projections import (
    capability_document,
    count_hint,
    definition_summary,
    format_datetime,
    json_safe,
    page_query_links,
    scope_label,
    status_tone,
    truncate,
)
from .reader import (
    ReadOnlyRpcError,
    ResearchReader,
    RpcResearchReader,
    bounded_request_deadline,
)
from .routes_catalog import router as catalog_router
from .routes_research import router as research_router
from .routes_scheduler import router as scheduler_router
from .scheduler_projections import (
    dispatch_tone,
    progress_count,
    progress_percent,
    run_tone,
    scheduler_dataset_url,
    task_kind_label,
    warning_text,
)

_LOG = logging.getLogger(__name__)

_STATUS_BY_CODE = {
    "OWNER_UNAVAILABLE": 503,
    "WORKSPACE_BUSY": 503,
    "REQUEST_TIMEOUT": 504,
    "RESPONSE_TOO_LARGE": 502,
    "UNKNOWN_REF": 404,
    "INVALID_REQUEST": 422,
    "INVALID_CONFIG": 422,
    "QUERY_SCOPE_TOO_LARGE": 422,
    "QUERY_BUDGET_EXCEEDED": 422,
    "SOURCE_SCOPE_MISSING": 422,
    "ARTIFACT_INVALID": 422,
    "SCHEDULER_UNSUPPORTED": 501,
    "SCHEDULER_TASK_NOT_FOUND": 404,
    "INVALID_CURSOR": 422,
}


def _http_status(error: ReadOnlyRpcError) -> int:
    return _STATUS_BY_CODE.get(error.code, 500)


def _error_payload(error: ReadOnlyRpcError, *, http_request: Request) -> dict[str, Any]:
    details = json_safe(error.details)
    if error.owner_request_id:
        details = {**details, "owner_request_id": error.owner_request_id}
    return {
        "error": {
            "code": error.code,
            "message": str(error),
            "retryable": error.retryable,
            "details": details,
        },
        "meta": {"request_id": request_id(http_request)},
    }


def _wants_json(request: Request) -> bool:
    return request.url.path.startswith("/api/")


def create_app(
    reader: ResearchReader | None = None,
    *,
    database: str | Path | None = None,
    socket_path: str | Path | None = None,
    enforce_host: bool = True,
    allowed_hosts: Sequence[str] | None = None,
) -> FastAPI:
    """Build an app around an injected reader or the fixed Unix-socket adapter."""
    if reader is None:
        if database is None:
            raise ValueError("database is required when no reader is injected")
        reader = RpcResearchReader(database, socket_path=socket_path)

    package_root = Path(__file__).resolve().parent
    templates = Jinja2Templates(directory=str(package_root / "templates"))
    templates.env.filters.update(
        {
            "datetime": format_datetime,
            "status_tone": status_tone,
            "scope_label": scope_label,
            "truncate": truncate,
            "prettyjson": lambda value: json.dumps(
                json_safe(value), ensure_ascii=False, indent=2, sort_keys=True
            ),
            "capability_document": capability_document,
            "count_hint": count_hint,
            "definition_summary": definition_summary,
            "feature_guide": feature_guide,
            "metric_guide": metric_guide,
            "page_query_links": page_query_links,
            "dispatch_tone": dispatch_tone,
            "progress_count": progress_count,
            "progress_percent": progress_percent,
            "run_tone": run_tone,
            "scheduler_dataset_url": scheduler_dataset_url,
            "task_kind_label": task_kind_label,
            "warning_text": warning_text,
        }
    )

    app = FastAPI(
        title="QuantSage Research",
        version="0.1.0",
        docs_url=None,
        redoc_url=None,
        openapi_url=None,
    )
    app.state.reader = reader
    app.state.templates = templates
    app.mount("/static", StaticFiles(directory=str(package_root / "static")), name="static")

    if enforce_host:
        app.add_middleware(
            TrustedHostMiddleware,
            allowed_hosts=list(allowed_hosts or ["127.0.0.1", "localhost", "[::1]"]),
        )

    @app.middleware("http")
    async def request_context(request: Request, call_next):
        request.state.request_id = uuid4().hex
        with bounded_request_deadline():
            response = await call_next(request)
        response.headers["X-Request-ID"] = request_id(request)
        response.headers["X-Content-Type-Options"] = "nosniff"
        response.headers["Referrer-Policy"] = "same-origin"
        response.headers["Cache-Control"] = "no-store"
        response.headers["Content-Security-Policy"] = (
            "default-src 'self'; style-src 'self'; script-src 'self'; "
            "img-src 'self' data:; connect-src 'self'; frame-ancestors 'none'"
        )
        return response

    @app.exception_handler(ReadOnlyRpcError)
    async def rpc_error_handler(request: Request, exc: ReadOnlyRpcError):
        status = _http_status(exc)
        if _wants_json(request):
            return JSONResponse(_error_payload(exc, http_request=request), status_code=status)
        connection = "offline" if status in {502, 503, 504} else "connected"
        return render(
            request,
            "error.html",
            status_code=status,
            page_title=f"{exc.code} · QuantSage",
            connection_state=connection,
            code=exc.code,
            message=str(exc),
            details=json_safe(exc.details),
            retryable=exc.retryable,
            request_identifier=request_id(request),
        )

    @app.exception_handler(RequestValidationError)
    async def validation_error_handler(request: Request, exc: RequestValidationError):
        error = ReadOnlyRpcError(
            "INVALID_REQUEST",
            "HTTP 参数无效",
            details={"errors": json_safe(exc.errors())},
        )
        if _wants_json(request):
            return JSONResponse(_error_payload(error, http_request=request), status_code=422)
        return render(
            request,
            "error.html",
            status_code=422,
            page_title="INVALID_REQUEST · QuantSage",
            connection_state="connected",
            code=error.code,
            message=str(error),
            details=error.details,
            retryable=False,
            request_identifier=request_id(request),
        )

    @app.exception_handler(StarletteHTTPException)
    async def http_error_handler(request: Request, exc: StarletteHTTPException):
        if _wants_json(request):
            return JSONResponse(
                {
                    "error": {
                        "code": "NOT_FOUND" if exc.status_code == 404 else "HTTP_ERROR",
                        "message": str(exc.detail),
                        "retryable": False,
                        "details": {},
                    },
                    "meta": {"request_id": request_id(request)},
                },
                status_code=exc.status_code,
            )
        return render(
            request,
            "error.html",
            status_code=exc.status_code,
            page_title=f"{'NOT_FOUND' if exc.status_code == 404 else 'HTTP_ERROR'} · QuantSage",
            connection_state="connected",
            code="NOT_FOUND" if exc.status_code == 404 else "HTTP_ERROR",
            message=str(exc.detail),
            details={},
            retryable=False,
            request_identifier=request_id(request),
        )

    @app.exception_handler(Exception)
    async def internal_error_handler(request: Request, exc: Exception):
        _LOG.exception(
            "unhandled webui request failure request_id=%s path=%s",
            request_id(request),
            request.url.path,
            exc_info=exc,
        )
        error = ReadOnlyRpcError(
            "INTERNAL_ERROR",
            "页面请求失败；请使用 request_id 查询本地日志",
        )
        if _wants_json(request):
            return JSONResponse(_error_payload(error, http_request=request), status_code=500)
        return render(
            request,
            "error.html",
            status_code=500,
            page_title="INTERNAL_ERROR · QuantSage",
            connection_state="offline",
            code=error.code,
            message=str(error),
            details={},
            retryable=False,
            request_identifier=request_id(request),
        )

    app.include_router(catalog_router)
    app.include_router(research_router)
    app.include_router(scheduler_router)
    return app


__all__ = ["create_app"]
