"""Small display projections shared by HTTP and HTML routes."""

from __future__ import annotations

import math
from datetime import UTC, datetime
from typing import Any
from zoneinfo import ZoneInfo

from quantsage_discovery.core.registry import utc_now

ALLOWED_TIMEZONES = {
    "utc": ("UTC", UTC),
    "shanghai": ("Asia/Shanghai", ZoneInfo("Asia/Shanghai")),
}


def timezone_choice(value: str | None) -> tuple[str, ZoneInfo | Any]:
    key = (value or "shanghai").casefold()
    if key not in ALLOWED_TIMEZONES:
        key = "shanghai"
    label, zone = ALLOWED_TIMEZONES[key]
    return label, zone


def format_datetime(value: Any, timezone: str | None = "shanghai") -> str:
    if value in {None, ""}:
        return "未知"
    if isinstance(value, datetime):
        parsed = value
    else:
        try:
            parsed = datetime.fromisoformat(str(value))
        except ValueError:
            return str(value)
    if parsed.tzinfo is None:
        return str(value)
    _, zone = timezone_choice(timezone)
    return parsed.astimezone(zone).isoformat(timespec="seconds")


def json_safe(value: Any) -> Any:
    if value is None or isinstance(value, (str, int, bool)):
        return value
    if isinstance(value, float):
        return value if math.isfinite(value) else None
    if isinstance(value, datetime):
        return value.isoformat()
    if isinstance(value, dict):
        return {str(key): json_safe(item) for key, item in value.items()}
    if isinstance(value, (list, tuple)):
        return [json_safe(item) for item in value]
    return str(value)


def page_meta(page: dict[str, Any] | None = None) -> dict[str, Any]:
    queried_at = page.get("queried_at") if isinstance(page, dict) else None
    return {"queried_at": queried_at or utc_now()}


def api_envelope(data: Any, *, request_id: str) -> dict[str, Any]:
    return {
        "data": json_safe(data),
        "meta": {
            "request_id": request_id,
            "queried_at": (data.get("queried_at") if isinstance(data, dict) else None) or utc_now(),
        },
    }


def count_hint(page: dict[str, Any]) -> str:
    count = len(page.get("items") or [])
    return f"{count}+" if page.get("truncated") else str(count)


def page_query_links(
    page: dict[str, Any],
    request,
    *,
    cursor_name: str = "cursor",
) -> dict[str, str | None]:
    params = dict(request.query_params)
    params.pop(cursor_name, None)
    next_cursor = page.get("next_cursor")
    if not next_cursor:
        return {
            "next": None,
            "first": str(request.url.replace_query_params(**params)),
        }
    next_params = {**params, cursor_name: str(next_cursor)}
    return {
        "next": str(request.url.replace_query_params(**next_params)),
        "first": str(request.url.replace_query_params(**params)),
    }


def status_tone(value: Any) -> str:
    status = str(value or "unknown").casefold()
    if status in {
        "active",
        "available",
        "ready",
        "complete",
        "succeeded",
        "frozen",
        "registered",
    }:
        return "ok"
    if status in {
        "running",
        "pending",
        "in_progress",
        "unverified",
        "unknown",
        "draft",
        "not_started",
    }:
        return "warn"
    if status in {
        "failed",
        "blocked",
        "unavailable",
        "mismatch",
        "invalid",
        "needs_repair",
        "pending_semantics",
    }:
        return "bad"
    if status in {"paused", "not_selected", "not_applicable", "retired"}:
        return "muted"
    return "neutral"


def truncate(value: Any, length: int = 96) -> str:
    text = "" if value is None else str(value)
    return text if len(text) <= length else text[: length - 1] + "…"


def scope_label(scope: Any) -> str:
    if not isinstance(scope, dict) or not scope:
        return "未提供"
    parts = []
    if scope.get("instruments"):
        parts.append(", ".join(map(str, scope["instruments"])))
    if scope.get("start") and scope.get("end"):
        parts.append(f"[{scope['start']}, {scope['end']})")
    if scope.get("session_filter"):
        parts.append("session " + ", ".join(map(str, scope["session_filter"])))
    if scope.get("trade_dates"):
        parts.append("dates " + ", ".join(map(str, scope["trade_dates"])))
    return " · ".join(parts) or "未提供"


def definition_summary(feature_set: dict[str, Any]) -> list[dict[str, Any]]:
    rows = []
    for item in feature_set.get("resolved_items") or []:
        for output in item.get("outputs") or []:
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


def capability_document(item: dict[str, Any]) -> dict[str, Any]:
    document = item.get("document")
    if isinstance(document, dict):
        resource = document.get("resource")
        if isinstance(resource, dict):
            return resource
    return {}


__all__ = [
    "ALLOWED_TIMEZONES",
    "api_envelope",
    "capability_document",
    "count_hint",
    "definition_summary",
    "format_datetime",
    "json_safe",
    "page_meta",
    "page_query_links",
    "scope_label",
    "status_tone",
    "timezone_choice",
    "truncate",
]
