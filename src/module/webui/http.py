"""HTTP helpers with explicit query allowlists and safe template context."""

from __future__ import annotations

import json
import uuid
from typing import Any

from fastapi import Request
from starlette.responses import Response

from .projections import json_safe, timezone_choice


def request_id(request: Request) -> str:
    value = getattr(request.state, "request_id", None)
    return value if isinstance(value, str) and value else uuid.uuid4().hex


def query_only(request: Request, allowed: set[str]) -> None:
    """Reject unknown query fields instead of silently changing query meaning."""
    unknown = sorted(set(request.query_params) - allowed)
    if unknown:
        from .reader import ReadOnlyRpcError

        raise ReadOnlyRpcError(
            "INVALID_REQUEST",
            "请求包含未知查询字段",
            details={"unknown": unknown, "allowed": sorted(allowed)},
        )


def optional_text(request: Request, name: str) -> str | None:
    value = request.query_params.get(name)
    return value if value not in {None, ""} else None


def optional_int(request: Request, name: str) -> int | None:
    value = optional_text(request, name)
    if value is None:
        return None
    try:
        return int(value)
    except ValueError as exc:
        from .reader import ReadOnlyRpcError

        raise ReadOnlyRpcError("INVALID_REQUEST", f"{name} 必须是整数") from exc


def page_limit(request: Request, *, default: int = 50) -> int:
    value = optional_text(request, "limit")
    if value is None:
        return default
    try:
        limit = int(value)
    except ValueError as exc:
        from .reader import ReadOnlyRpcError

        raise ReadOnlyRpcError("INVALID_REQUEST", "limit 必须是整数") from exc
    if not 1 <= limit <= 100:
        from .reader import ReadOnlyRpcError

        raise ReadOnlyRpcError("INVALID_REQUEST", "limit 必须在 1 到 100 之间")
    return limit


async def json_object(
    request: Request, *, required: set[str] | None = None, optional: set[str] | None = None
) -> dict[str, Any]:
    from .reader import ReadOnlyRpcError

    raw = await request.body()
    if not raw:
        body: Any = {}
    else:
        try:
            body = json.loads(raw)
        except (UnicodeDecodeError, json.JSONDecodeError) as exc:
            raise ReadOnlyRpcError("INVALID_REQUEST", "请求体必须是 JSON 对象") from exc
    if not isinstance(body, dict):
        raise ReadOnlyRpcError("INVALID_REQUEST", "请求体必须是 JSON 对象")
    required = required or set()
    optional = optional or set()
    missing = sorted(required - set(body))
    unknown = sorted(set(body) - required - optional)
    if missing or unknown:
        raise ReadOnlyRpcError(
            "INVALID_REQUEST",
            "请求体字段无效",
            details={
                key: value
                for key, value in (
                    ("missing", missing),
                    ("unknown", unknown),
                )
                if value
            },
        )
    return json_safe(body)


def render(request: Request, name: str, *, status_code: int = 200, **context: Any) -> Response:
    timezone_label, _ = timezone_choice(request.query_params.get("tz"))
    base = {
        "request": request,
        "timezone": timezone_label,
        "timezone_key": ("shanghai" if timezone_label == "Asia/Shanghai" else "utc"),
        "connection_state": "connected",
    }
    base.update(context)
    return request.app.state.templates.TemplateResponse(
        request=request,
        name=name,
        context=base,
        status_code=status_code,
    )


__all__ = [
    "json_object",
    "optional_int",
    "optional_text",
    "page_limit",
    "query_only",
    "render",
    "request_id",
]
