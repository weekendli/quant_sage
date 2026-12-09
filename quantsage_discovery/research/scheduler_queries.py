"""Bounded, read-only Scheduler projections over the shared research ledger.

The Scheduler is an observation surface over the existing Run ledger and
dispatch queue.  It does not create a second task truth and it never opens a
DuckDB connection of its own.
"""

from __future__ import annotations

import base64
import binascii
import hashlib
import hmac
import json
import math
import os
import re
import secrets
import threading
import time
from collections.abc import Mapping, Sequence
from contextlib import suppress
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

import duckdb

from quantsage_discovery.core.registry import Registry, utc_now
from quantsage_discovery.core.utils import canonical_json

from .errors import QueryBudgetExceededError, ResearchError, ResearchValidationError

DEFAULT_PAGE_SIZE = 50
MAX_PAGE_SIZE = 100
MAX_ID_LENGTH = 128
MAX_ERROR_MESSAGE_BYTES = 4096
MAX_CONFIG_FIELD_BYTES = 4096
MAX_CHECKPOINT_BYTES = 256 * 1024
MAX_SECTION_RESPONSE_BYTES = 512 * 1024
SCHEDULER_QUERY_BUDGET_SECONDS = 2.0

_TASK_KINDS = ("feature", "event", "composite", "phenomenon")
_VIEWS = {"all", "running", "queued", "not_queued", "terminal"}
_DISPATCH_STATUSES = {"NOT_QUEUED", "QUEUED", "RUNNING", "DONE", "FAILED", "UNKNOWN"}
_RUN_STATUSES = {
    "REGISTERED",
    "RUNNING",
    "IN_PROGRESS",
    "PENDING",
    "COMPLETE",
    "PARTIAL",
    "FAILED",
    "BLOCKED",
    "SKIPPED",
    "SUCCEEDED",
    "NO_WORK",
}
_KNOWN_DISPATCH = ("QUEUED", "RUNNING", "DONE", "FAILED")
_CURSOR_VERSION = "scheduler_task_cursor_v1"
_CURSOR_KEY = secrets.token_bytes(32)
_RUN_ID = re.compile(r"^[A-Za-z0-9][A-Za-z0-9_.:@-]{0,127}$")
_ABSOLUTE_PATH = re.compile(r"(?<![A-Za-z0-9_.-])/(?:[^\s,;:'\"]+)")
_TRACEBACK = re.compile(r"Traceback \(most recent call last\):.*", re.DOTALL)

_TASK_CTE = """
WITH run_base AS (
    SELECT
        r.run_id AS run_id,
        1 AS has_run,
        r.status AS run_status,
        r.created_at AS created_at,
        r.research_study_id AS research_study_id,
        q.task_kind AS queue_kind,
        q.status AS raw_dispatch_status,
        q.requested_at AS dispatch_requested_at,
        q.updated_at AS dispatch_updated_at,
        q.attempt AS dispatch_attempt,
        q.error_json AS dispatch_error_json,
        CASE
            WHEN starts_with(r.run_id, 'run_event_') THEN 'event'
            WHEN starts_with(r.run_id, 'run_composite_') THEN 'composite'
            WHEN starts_with(r.run_id, 'run_phenomenon_') THEN 'phenomenon'
            WHEN starts_with(r.run_id, 'run_falsification_') THEN 'falsification'
            WHEN r.research_study_id IS NOT NULL
                 AND (
                   r.research_plan_json IS NOT NULL
                   OR regexp_matches(r.run_id, '^run_[0-9a-f]{32}$')
                 ) THEN 'feature'
        END AS cheap_run_kind,
        CASE
            WHEN cheap_run_kind IS NULL
                 OR contains(substring(r.graph_json, 1, 4096), '"task_kind"')
                 OR (
                   starts_with(r.run_id, 'run_event_')
                   OR starts_with(r.run_id, 'run_composite_')
                   OR starts_with(r.run_id, 'run_phenomenon_')
                   OR starts_with(r.run_id, 'run_falsification_')
                 )
                 OR q.task_kind IN (
                   'event', 'composite', 'phenomenon', 'falsification'
                 )
                THEN 1 ELSE 0 END AS probe_graph,
        length(r.graph_json) AS graph_bytes,
        r.graph_json AS graph_json
    FROM runs r
    LEFT JOIN research_dispatch_queue q ON q.run_id = r.run_id
),
orphan_base AS (
    SELECT
        q.run_id AS run_id,
        0 AS has_run,
        NULL AS run_status,
        NULL AS created_at,
        NULL AS research_study_id,
        q.task_kind AS queue_kind,
        q.status AS raw_dispatch_status,
        q.requested_at AS dispatch_requested_at,
        q.updated_at AS dispatch_updated_at,
        q.attempt AS dispatch_attempt,
        q.error_json AS dispatch_error_json,
        NULL AS cheap_run_kind,
        0 AS probe_graph,
        NULL AS graph_bytes,
        NULL AS graph_json
    FROM research_dispatch_queue q
    LEFT JOIN runs r ON r.run_id = q.run_id
    WHERE r.run_id IS NULL
),
base AS (
    SELECT * FROM run_base
    UNION ALL
    SELECT * FROM orphan_base
),
probed AS (
    SELECT
        *,
        CASE
            WHEN probe_graph = 1 AND graph_bytes <= 65536 THEN graph_json
        END AS graph_probe_json
    FROM base
),
graph_projection AS (
    SELECT
        *,
        CASE
            WHEN graph_probe_json IS NULL THEN NULL
            ELSE json_valid(graph_probe_json)
        END AS graph_valid,
        CASE WHEN graph_probe_json IS NOT NULL
                  AND json_valid(graph_probe_json)
             THEN json_extract_string(graph_probe_json, '$.task_kind') END AS graph_kind,
        CASE WHEN graph_probe_json IS NOT NULL
                  AND json_valid(graph_probe_json)
             THEN json_extract_string(graph_probe_json, '$.schema_version') END AS graph_schema
    FROM probed
),
decoded AS (
    SELECT
        *,
        CASE
            WHEN graph_kind IN (
                'feature', 'event', 'composite', 'phenomenon', 'falsification'
            )
                THEN graph_kind
            WHEN graph_schema = 'event_engine_graph_v1' THEN 'event'
            WHEN graph_schema = 'composite_engine_graph_v1' THEN 'composite'
            WHEN graph_schema = 'phenomenon_engine_graph_v1' THEN 'phenomenon'
            WHEN cheap_run_kind IS NOT NULL THEN cheap_run_kind
            WHEN research_study_id IS NOT NULL THEN 'feature'
            WHEN has_run = 1 AND starts_with(run_id, 'run_event_') THEN 'event'
            WHEN has_run = 1 AND starts_with(run_id, 'run_composite_') THEN 'composite'
            WHEN has_run = 1 AND starts_with(run_id, 'run_phenomenon_') THEN 'phenomenon'
            ELSE NULL
        END AS run_decoded_kind,
        COALESCE(
            graph_kind,
            CASE
                WHEN graph_schema = 'event_engine_graph_v1' THEN 'event'
                WHEN graph_schema = 'composite_engine_graph_v1' THEN 'composite'
                WHEN graph_schema = 'phenomenon_engine_graph_v1' THEN 'phenomenon'
                WHEN cheap_run_kind IS NOT NULL THEN cheap_run_kind
                WHEN research_study_id IS NOT NULL THEN 'feature'
                WHEN has_run = 1 AND starts_with(run_id, 'run_event_') THEN 'event'
                WHEN has_run = 1 AND starts_with(run_id, 'run_composite_') THEN 'composite'
                WHEN has_run = 1 AND starts_with(run_id, 'run_phenomenon_') THEN 'phenomenon'
            END
        ) AS run_raw_kind
    FROM graph_projection
),
unified AS (
    SELECT
        d.*,
        CASE
            WHEN d.has_run = 0 THEN
                CASE WHEN d.queue_kind IN ('feature', 'event', 'composite', 'phenomenon')
                     THEN d.queue_kind ELSE 'unknown' END
            WHEN d.run_decoded_kind IN ('feature', 'event', 'composite', 'phenomenon')
                THEN d.run_decoded_kind
            WHEN d.run_decoded_kind IS NOT NULL THEN 'unknown'
            WHEN d.queue_kind IN ('feature', 'event', 'composite', 'phenomenon')
                THEN d.queue_kind
            ELSE 'unknown'
        END AS task_kind,
        CASE
            WHEN d.raw_dispatch_status IS NULL THEN 'NOT_QUEUED'
            WHEN d.raw_dispatch_status IN ('QUEUED', 'RUNNING', 'DONE', 'FAILED')
                THEN d.raw_dispatch_status
            ELSE 'UNKNOWN'
        END AS dispatch_status,
        qp.queue_position AS queue_position
    FROM decoded d
    LEFT JOIN (
        SELECT
            run_id,
            row_number() OVER (ORDER BY requested_at, run_id) AS queue_position
        FROM research_dispatch_queue
        WHERE status = 'QUEUED'
    ) qp ON qp.run_id = d.run_id
    WHERE d.has_run = 0
       OR d.run_decoded_kind IN ('feature', 'event', 'composite', 'phenomenon')
       OR d.queue_kind IN ('feature', 'event', 'composite', 'phenomenon')
)
"""


class InvalidCursorError(ResearchValidationError):
    """A cursor is malformed or does not belong to this query."""

    code = "INVALID_CURSOR"


class SchedulerTaskNotFoundError(ResearchError):
    """No Run or orphan queue row exists for this task identity."""

    code = "SCHEDULER_TASK_NOT_FOUND"


def _optional_text(value: Any, field: str, *, maximum: int = MAX_ID_LENGTH) -> str | None:
    if value is None:
        return None
    if not isinstance(value, str) or not value or value != value.strip():
        raise ResearchValidationError(f"{field} must be a non-empty string without whitespace padding")
    if len(value) > maximum:
        raise ResearchValidationError(f"{field} must contain at most {maximum} characters")
    return value


def _timestamp(value: Any, field: str) -> str | None:
    text = _optional_text(value, field, maximum=128)
    if text is None:
        return None
    try:
        parsed = datetime.fromisoformat(text)
    except ValueError as exc:
        raise ResearchValidationError(
            f"{field} must be a timezone-aware ISO timestamp"
        ) from exc
    if parsed.tzinfo is None or parsed.utcoffset() is None:
        raise ResearchValidationError(f"{field} must include a timezone offset")
    return parsed.astimezone(UTC).isoformat(timespec="microseconds")


def _validate_limit(value: Any) -> int:
    if type(value) is not int or not 1 <= value <= MAX_PAGE_SIZE:
        raise ResearchValidationError(
            f"limit must be an integer from 1 through {MAX_PAGE_SIZE}"
        )
    return value


def _validate_choice(value: Any, field: str, allowed: set[str]) -> str | None:
    text = _optional_text(value, field, maximum=64)
    if text is not None and text not in allowed:
        raise ResearchValidationError(
            f"{field} must be one of: {', '.join(sorted(allowed))}"
        )
    return text


def _run_id(value: Any) -> str:
    text = _optional_text(value, "run_id")
    if _RUN_ID.fullmatch(text or "") is None:
        raise ResearchValidationError(
            "run_id must be 1-128 safe characters without path separators or control characters"
        )
    return str(text)


def _safe_json(value: Any) -> Any:
    if value is None:
        return None
    if not isinstance(value, str):
        return value
    try:
        return json.loads(value)
    except (TypeError, json.JSONDecodeError):
        return None


def _bounded_scalar(value: Any) -> Any:
    if value is None or isinstance(value, (bool, int)):
        return value
    if isinstance(value, float):
        return value if math.isfinite(value) else None
    if isinstance(value, str):
        return value if len(value) <= 256 else value[:255] + "…"
    return None


def _bounded_metrics(value: Any) -> dict[str, Any]:
    if not isinstance(value, Mapping):
        return {}
    result: dict[str, Any] = {}
    for key, item in sorted(value.items(), key=lambda pair: str(pair[0]))[:32]:
        text_key = str(key)[:128]
        scalar = _bounded_scalar(item)
        if scalar is not None:
            result[text_key] = scalar
    return result


def _sanitize_message(value: Any) -> tuple[str, bool]:
    text = "" if value is None else str(value)
    text = _TRACEBACK.sub("[traceback omitted]", text)
    text = _ABSOLUTE_PATH.sub("<path>", text)
    encoded = text.encode("utf-8")
    if len(encoded) <= MAX_ERROR_MESSAGE_BYTES:
        return text, False
    return encoded[:MAX_ERROR_MESSAGE_BYTES].decode("utf-8", errors="ignore"), True


def _error_view(value: Any, *, source: str) -> dict[str, Any] | None:
    if value is None or value == "" or value == {}:
        return None
    code = None
    message = None
    observed_at = None
    if isinstance(value, Mapping):
        raw_code = value.get("code") or value.get("error_code")
        code = None if raw_code is None else str(raw_code)[:128]
        raw_message = value.get("message") or value.get("detail") or value.get("reason")
        message = None if raw_message is None else str(raw_message)
        raw_time = value.get("observed_at") or value.get("updated_at")
        observed_at = raw_time if isinstance(raw_time, str) else None
    else:
        message = str(value)
    if message is None and code is None:
        return None
    safe_message, truncated = _sanitize_message(message)
    return {
        "code": code,
        "message": safe_message or None,
        "source": source,
        "observed_at": observed_at,
        "truncated": truncated,
    }


def _relative_time(value: Any) -> str | None:
    if not isinstance(value, str):
        return None
    try:
        parsed = datetime.fromisoformat(value)
    except ValueError:
        return None
    if parsed.tzinfo is None or parsed.utcoffset() is None:
        return None
    return parsed.astimezone(UTC).isoformat(timespec="microseconds")


def _optional_nonnegative_int(value: Any) -> int | None:
    if type(value) is bool or value is None:
        return None
    try:
        parsed = int(value)
    except (TypeError, ValueError):
        return None
    return parsed if parsed >= 0 else None


def _warning_message(code: str) -> str:
    messages = {
        "RUN_MISSING": "队列记录存在，但当前 Registry 中找不到对应 Run。",
        "GRAPH_JSON_INVALID": "Run 的执行图 JSON 无法解析；原始状态仍保留。",
        "KIND_MISMATCH": "Run 与队列记录的 task_kind 不一致；未自动覆盖任一方。",
        "KIND_UNSUPPORTED": "记录的类型不属于本 Scheduler 首版支持范围。",
        "KIND_UNRECOGNIZED": "无法可靠识别任务类型；已保留原始值和未知分组。",
        "UNKNOWN_DISPATCH_STATUS": "队列中存在非预期 dispatch 状态；按 UNKNOWN 展示。",
        "INPUT_REFS_INVALID": "部分 stage 输入引用 JSON 无法解析或不是对象。",
        "ARTIFACT_REFS_INVALID": "部分 stage 产物引用 JSON 无法解析或不是对象。",
        "PROGRESS_UNKNOWN": "没有可靠的进度证据。",
        "PROGRESS_TOTAL_UNKNOWN": "进度完成数可用，但没有可靠总量。",
        "PROGRESS_INCONSISTENT": "进度完成数与总量不一致，未计算百分比。",
        "PROGRESS_EVIDENCE_STALE": "最近进度证据已超过五分钟未更新。",
        "NO_WORK": "该任务当前没有工作项。",
        "CHECKPOINT_MISSING": "未找到派生 checkpoint；进度保持未知。",
        "CHECKPOINT_INVALID": "派生 checkpoint 损坏；仅供局部诊断。",
        "CHECKPOINT_TOO_LARGE": "派生 checkpoint 超过 256 KiB，未读取。",
        "CHECKPOINT_PATH_UNSAFE": "派生 checkpoint 路径越界或为符号链接，已拒绝读取。",
        "STAGE_METRICS_TRUNCATED": "阶段 metrics 超过显示上限，已截断。",
        "STAGE_FIELDS_TRUNCATED": "阶段页达到响应预算，部分指标或错误详情已缩减。",
    }
    return messages.get(code, code)


def _bound_stage_items(items: list[dict[str, Any]]) -> list[dict[str, Any]]:
    if len(canonical_json(items).encode("utf-8")) <= MAX_SECTION_RESPONSE_BYTES:
        return items
    for item in items:
        item["metrics"] = {}
        error = item.get("error")
        if isinstance(error, dict) and isinstance(error.get("message"), str):
            error["message"] = error["message"][:512]
            error["truncated"] = True
        item["warnings"] = sorted(
            {*item.get("warnings", []), "STAGE_FIELDS_TRUNCATED"}
        )
    return items


def _query_signature(filters: Mapping[str, Any], sort: Sequence[str]) -> str:
    payload = {
        "version": _CURSOR_VERSION,
        "filters": dict(filters),
        "sort": list(sort),
    }
    return hashlib.sha256(canonical_json(payload).encode("utf-8")).hexdigest()


def _b64encode(value: bytes) -> str:
    return base64.urlsafe_b64encode(value).decode("ascii").rstrip("=")


def _b64decode(value: Any) -> bytes:
    if not isinstance(value, str) or not value:
        raise ValueError("base64 value is missing")
    return base64.urlsafe_b64decode(value.encode("ascii") + b"=" * (-len(value) % 4))


def _encode_cursor(signature: str, after: Sequence[Any]) -> str:
    body = canonical_json({
        "version": _CURSOR_VERSION,
        "query": signature,
        "after": list(after),
    }).encode("utf-8")
    mac = hmac.new(_CURSOR_KEY, body, hashlib.sha256).digest()
    return _b64encode(canonical_json({
        "body": _b64encode(body),
        "mac": _b64encode(mac),
    }).encode("utf-8"))


def _decode_cursor(cursor: Any, signature: str) -> tuple[str, str] | None:
    if cursor is None:
        return None
    if not isinstance(cursor, str) or not cursor or len(cursor) > 4096:
        raise InvalidCursorError("cursor must be a bounded non-empty opaque string")
    try:
        token = json.loads(_b64decode(cursor))
        if not isinstance(token, dict) or set(token) != {"body", "mac"}:
            raise ValueError
        body = _b64decode(token["body"])
        supplied_mac = _b64decode(token["mac"])
        expected_mac = hmac.new(_CURSOR_KEY, body, hashlib.sha256).digest()
        if not hmac.compare_digest(supplied_mac, expected_mac):
            raise ValueError
        payload = json.loads(body)
    except (TypeError, ValueError, UnicodeDecodeError, json.JSONDecodeError) as exc:
        raise InvalidCursorError("cursor is malformed or its signature is invalid") from exc
    if not isinstance(payload, dict) or set(payload) != {"version", "query", "after"}:
        raise InvalidCursorError("cursor payload is invalid")
    if payload["version"] != _CURSOR_VERSION or payload["query"] != signature:
        raise InvalidCursorError("cursor does not match this query")
    after = payload["after"]
    if (
        not isinstance(after, list)
        or len(after) != 2
        or not isinstance(after[0], str)
        or not isinstance(after[1], str)
    ):
        raise InvalidCursorError("cursor key is invalid")
    return after[0], after[1]


def _decode_generic_cursor(
    cursor: Any,
    signature: str,
    *,
    after_types: tuple[type, ...],
) -> tuple[Any, ...] | None:
    """Decode one signed cursor payload and validate its typed final key."""
    if cursor is None:
        return None
    if not isinstance(cursor, str) or not cursor or len(cursor) > 4096:
        raise InvalidCursorError("cursor must be a bounded non-empty opaque string")
    try:
        token = json.loads(_b64decode(cursor))
        if not isinstance(token, dict) or set(token) != {"body", "mac"}:
            raise ValueError
        body = _b64decode(token["body"])
        supplied_mac = _b64decode(token["mac"])
        expected_mac = hmac.new(_CURSOR_KEY, body, hashlib.sha256).digest()
        if not hmac.compare_digest(supplied_mac, expected_mac):
            raise ValueError
        payload = json.loads(body)
    except (
        TypeError,
        ValueError,
        UnicodeDecodeError,
        json.JSONDecodeError,
        binascii.Error,
    ) as exc:
        raise InvalidCursorError("cursor is malformed or its signature is invalid") from exc
    if not isinstance(payload, dict) or set(payload) != {"version", "query", "after"}:
        raise InvalidCursorError("cursor payload is invalid")
    if payload["version"] != _CURSOR_VERSION or payload["query"] != signature:
        raise InvalidCursorError("cursor does not match this query")
    after = payload["after"]
    if (
        not isinstance(after, list)
        or len(after) != len(after_types)
        or any(type(item) is not expected for item, expected in zip(after, after_types, strict=True))
    ):
        raise InvalidCursorError("cursor key is invalid")
    return tuple(after)


def _read_checkpoint(registry: Registry, task_kind: str, run_id: str) -> dict[str, Any]:
    """Read one derived progress checkpoint within a strict size/root boundary."""
    if task_kind == "event":
        relative = Path(".checkpoints") / "event_engine" / f"{run_id}.json"
    elif task_kind == "composite":
        relative = Path(".checkpoints") / "composite_engine" / run_id / "checkpoint.json"
    else:
        return {"value": None, "warnings": []}

    root = (registry.path.parent / "artifacts").resolve()
    candidate = root / relative
    warnings: list[str] = []
    try:
        resolved = candidate.resolve(strict=False)
        if not resolved.is_relative_to(root):
            return {
                "value": None,
                "warnings": ["CHECKPOINT_PATH_UNSAFE"],
            }
        try:
            info = candidate.lstat()
        except FileNotFoundError:
            return {"value": None, "warnings": ["CHECKPOINT_MISSING"]}
        if not candidate.is_file() or candidate.is_symlink():
            return {"value": None, "warnings": ["CHECKPOINT_PATH_UNSAFE"]}
        if int(info.st_size) > MAX_CHECKPOINT_BYTES:
            return {"value": None, "warnings": ["CHECKPOINT_TOO_LARGE"]}
        descriptor = os.open(
            resolved,
            os.O_RDONLY | getattr(os, "O_NOFOLLOW", 0),
        )
        try:
            with os.fdopen(descriptor, "rb") as stream:
                descriptor = -1
                actual = os.fstat(stream.fileno())
                if int(actual.st_size) > MAX_CHECKPOINT_BYTES:
                    return {"value": None, "warnings": ["CHECKPOINT_TOO_LARGE"]}
                payload = stream.read(MAX_CHECKPOINT_BYTES + 1)
                if len(payload) > MAX_CHECKPOINT_BYTES:
                    return {"value": None, "warnings": ["CHECKPOINT_TOO_LARGE"]}
        finally:
            if descriptor >= 0:
                os.close(descriptor)
        value = json.loads(payload)
        if not isinstance(value, dict):
            raise TypeError("checkpoint is not an object")
        return {"value": value, "warnings": warnings}
    except (OSError, TypeError, ValueError, json.JSONDecodeError, UnicodeDecodeError):
        return {"value": None, "warnings": ["CHECKPOINT_INVALID"]}


def _warnings(row: Mapping[str, Any]) -> list[str]:
    warnings: list[str] = []
    if not int(row.get("has_run") or 0):
        warnings.append("RUN_MISSING")
    elif row.get("graph_valid") is False:
        warnings.append("GRAPH_JSON_INVALID")

    queue_kind = row.get("queue_kind")
    run_decoded_kind = row.get("run_decoded_kind")
    if queue_kind is not None and int(row.get("has_run") or 0):
        if run_decoded_kind is None or queue_kind != run_decoded_kind:
            warnings.append("KIND_MISMATCH")
        if queue_kind not in _TASK_KINDS:
            warnings.append("KIND_UNSUPPORTED")
    raw_kind = row.get("run_raw_kind")
    if raw_kind is not None and raw_kind not in _TASK_KINDS:
        if raw_kind in {"falsification"}:
            warnings.append("KIND_UNSUPPORTED")
        else:
            warnings.append("KIND_UNRECOGNIZED")
    if row.get("dispatch_status") == "UNKNOWN":
        warnings.append("UNKNOWN_DISPATCH_STATUS")
    return sorted(set(warnings))


def _stage_summary(row: Mapping[str, Any] | None) -> dict[str, Any] | None:
    if row is None:
        return None
    return {
        "stage_run_id": row.get("stage_run_id"),
        "name": row.get("stage_name"),
        "status": row.get("status"),
        "attempt": row.get("attempt"),
    }


class SchedulerQueries:
    """Owner-side Scheduler query implementation with explicit budgets."""

    def __init__(
        self,
        registry: Registry,
        *,
        budget_seconds: float = SCHEDULER_QUERY_BUDGET_SECONDS,
    ):
        if isinstance(budget_seconds, bool) or not isinstance(budget_seconds, (int, float)):
            raise TypeError("budget_seconds must be a positive number")
        if budget_seconds <= 0:
            raise ValueError("budget_seconds must be positive")
        self._registry = registry
        self._budget_seconds = float(budget_seconds)

    def _read(self, operation):
        deadline = time.monotonic() + self._budget_seconds
        self._check_deadline(deadline)
        expired = threading.Event()

        def guard(connection):
            def interrupt() -> None:
                expired.set()
                with suppress(Exception):
                    connection.interrupt()

            timer = threading.Timer(self._budget_seconds, interrupt)
            timer.daemon = True
            timer.start()
            try:
                result = operation(connection)
            except duckdb.InterruptException as exc:
                raise QueryBudgetExceededError(
                    "scheduler query exceeded its owner-side time budget",
                    details={"budget_seconds": self._budget_seconds},
                ) from exc
            finally:
                timer.cancel()
                timer.join()
            if expired.is_set():
                raise QueryBudgetExceededError(
                    "scheduler query exceeded its owner-side time budget",
                    details={"budget_seconds": self._budget_seconds},
                )
            return result

        result = self._registry.scheduler_read(guard)
        self._check_deadline(deadline)
        return result

    def _check_deadline(self, deadline: float) -> None:
        if time.monotonic() > deadline:
            raise QueryBudgetExceededError(
                "scheduler query exceeded its owner-side time budget",
                details={"budget_seconds": self._budget_seconds},
            )

    def summary(self, *, owner: Mapping[str, Any] | None = None) -> dict[str, Any]:
        queried_at = utc_now()

        def select(connection):
            rows = connection.execute(
                _TASK_CTE
                + """
                SELECT task_kind, dispatch_status, has_run, count(*) AS n
                FROM unified
                GROUP BY task_kind, dispatch_status, has_run
                """
            ).fetchall()
            columns = [item[0] for item in connection.description]
            return [dict(zip(columns, row, strict=True)) for row in rows]

        grouped = self._read(select)
        task_counts = {
            "total": 0,
            "not_queued": 0,
            "unknown": 0,
            "orphaned": 0,
        }
        dispatch_counts = {
            "not_queued": 0,
            "queued": 0,
            "running": 0,
            "done": 0,
            "failed": 0,
            "unknown": 0,
        }
        kind_counts: dict[str, dict[str, int]] = {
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
            for kind in (*_TASK_KINDS, "unknown")
        }
        for row in grouped:
            count = int(row["n"])
            kind = str(row["task_kind"])
            dispatch = str(row["dispatch_status"])
            key = kind if kind in kind_counts else "unknown"
            task_counts["total"] += count
            dispatch_counts[dispatch.lower()] = (
                dispatch_counts.get(dispatch.lower(), 0) + count
            )
            kind_counts[key]["total"] += count
            kind_counts[key][dispatch.lower()] = (
                kind_counts[key].get(dispatch.lower(), 0) + count
            )
            if not int(row["has_run"]):
                task_counts["orphaned"] += count
                kind_counts[key]["orphaned"] += count
        task_counts["not_queued"] = dispatch_counts["not_queued"]
        task_counts["unknown"] = dispatch_counts["unknown"]
        if task_counts["total"] != (
            task_counts["not_queued"]
            + dispatch_counts["queued"]
            + dispatch_counts["running"]
            + dispatch_counts["done"]
            + dispatch_counts["failed"]
            + dispatch_counts["unknown"]
        ):
            raise ResearchValidationError("scheduler task counts are not conserved")
        return {
            "schema_version": "scheduler_summary_v1",
            "queried_at": queried_at,
            "task_counts": task_counts,
            "dispatch_counts": dispatch_counts,
            "kind_counts": kind_counts,
            "owner": self._owner_view(owner, dispatch_counts),
        }

    @staticmethod
    def _owner_view(
        owner: Mapping[str, Any] | None,
        dispatch_counts: Mapping[str, int],
    ) -> dict[str, Any]:
        recovery_keys = (
            "phase",
            "socket_ready",
            "candidate_recovery_complete",
            "background_scan_complete",
            "candidate_runs",
            "runs_recovered",
            "historical_complete",
            "inventory_ready",
            "inventory_page",
            "inventory_files",
            "files_scanned",
            "files_quarantined",
            "orphan_scan_complete",
            "error",
            "updated_at",
        )
        if not isinstance(owner, Mapping):
            owner = {}
        active_tasks = owner.get("active_tasks")
        if not isinstance(active_tasks, Mapping):
            active_tasks = {}
        bounded_active = {
            str(run_id): str(kind)
            for run_id, kind in sorted(active_tasks.items(), key=lambda item: str(item[0]))[:32]
        }
        recovery = owner.get("recovery")
        if not isinstance(recovery, Mapping):
            recovery = {}
        return {
            "connected": bool(owner.get("connected", False)),
            "owner_sampled_at": owner.get("owner_sampled_at"),
            "execution_workers": owner.get("execution_workers"),
            "active_count": len(bounded_active),
            "active_tasks": bounded_active,
            "dispatch_capacity": owner.get("dispatch_capacity"),
            "capacity_used": dispatch_counts["queued"] + dispatch_counts["running"],
            "recovery": {
                key: recovery.get(key)
                for key in recovery_keys
                if key in recovery
            },
            "consistency_note": (
                "database dispatch counts and owner active_tasks are sampled independently; "
                "a transient difference is not rewritten"
            ),
        }

    def list_tasks(
        self,
        *,
        view: str | None = None,
        task_kind: str | None = None,
        dispatch_status: str | None = None,
        run_status: str | None = None,
        run_id: str | None = None,
        run_id_prefix: str | None = None,
        created_from: str | None = None,
        created_to: str | None = None,
        limit: int = DEFAULT_PAGE_SIZE,
        cursor: str | None = None,
    ) -> dict[str, Any]:
        view = _validate_choice(view, "view", _VIEWS) or "all"
        task_kind = _validate_choice(task_kind, "task_kind", set(_TASK_KINDS) | {"all"}) or "all"
        dispatch_status = _validate_choice(
            dispatch_status, "dispatch_status", _DISPATCH_STATUSES
        )
        run_status = _validate_choice(run_status, "run_status", _RUN_STATUSES)
        run_id = _optional_text(run_id, "run_id")
        run_id_prefix = _optional_text(run_id_prefix, "run_id_prefix")
        if run_id is not None and run_id_prefix is not None:
            raise ResearchValidationError("run_id and run_id_prefix are mutually exclusive")
        created_from = _timestamp(created_from, "created_from")
        created_to = _timestamp(created_to, "created_to")
        if (created_from is None) != (created_to is None):
            raise ResearchValidationError("created_from and created_to must be supplied together")
        if created_from is not None and created_from >= created_to:
            raise ResearchValidationError("created_from must be earlier than created_to")
        limit = _validate_limit(limit)

        filters = {
            "view": view,
            "task_kind": task_kind,
            "dispatch_status": dispatch_status,
            "run_status": run_status,
            "run_id": run_id,
            "run_id_prefix": run_id_prefix,
            "created_from": created_from,
            "created_to": created_to,
            "limit": limit,
        }
        sort = ["dispatch_requested_at", "run_id"] if view == "queued" else [
            "coalesce(created_at,dispatch_requested_at)",
            "run_id",
        ]
        signature = _query_signature(filters, sort)
        after = _decode_cursor(cursor, signature)

        where, params = self._where(filters, after)
        count_where, count_params = self._where(filters, None)
        order_expression = (
            "dispatch_requested_at" if view == "queued"
            else "COALESCE(created_at, dispatch_requested_at)"
        )
        order_direction = "ASC" if view == "queued" else "DESC"
        page_sql = (
            _TASK_CTE
            + f"""
            SELECT
                run_id, task_kind, run_raw_kind, run_status,
                dispatch_status, raw_dispatch_status, created_at,
                dispatch_requested_at, dispatch_updated_at, dispatch_attempt,
                queue_position, has_run, graph_valid, queue_kind, run_decoded_kind
            FROM unified
            {where}
            ORDER BY {order_expression} {order_direction}, run_id {order_direction}
            LIMIT ?
            """
        )
        count_sql = _TASK_CTE + " SELECT count(*) AS n FROM unified " + count_where

        def select(connection):
            count_row = connection.execute(count_sql, count_params).fetchone()
            matched_count = 0 if count_row is None else int(count_row[0])
            rows = connection.execute(page_sql, [*params, limit + 1]).fetchall()
            columns = [item[0] for item in connection.description]
            all_rows = [dict(zip(columns, row, strict=True)) for row in rows]
            selected = all_rows[:limit]
            stage_rows: dict[str, dict[str, Any]] = {}
            if selected:
                placeholders = ",".join("?" for _ in selected)
                stage_sql = f"""
                    SELECT run_id, stage_run_id, stage_name, status, attempt
                    FROM (
                        SELECT run_id, stage_run_id, stage_name, status, attempt,
                               row_number() OVER (
                                   PARTITION BY run_id ORDER BY registry_order DESC
                               ) AS stage_rank
                        FROM stage_runs
                        WHERE run_id IN ({placeholders})
                    ) ranked
                    WHERE stage_rank = 1
                """
                stage_result = connection.execute(
                    stage_sql, [row["run_id"] for row in selected]
                )
                stage_columns = [item[0] for item in stage_result.description]
                for stage_row in stage_result.fetchall():
                    item = dict(zip(stage_columns, stage_row, strict=True))
                    stage_rows[str(item["run_id"])] = item
            return matched_count, selected, stage_rows, len(all_rows) > limit

        matched_count, selected_rows, stage_rows, truncated = self._read(select)
        items = []
        last_after: list[str] | None = None
        for row in selected_rows:
            run_id_value = str(row["run_id"])
            sort_time = (
                row.get("dispatch_requested_at")
                if view == "queued"
                else row.get("created_at") or row.get("dispatch_requested_at")
            )
            if sort_time is not None:
                last_after = [str(sort_time), run_id_value]
            items.append({
                "run_id": run_id_value,
                "task_kind": str(row["task_kind"]),
                "raw_task_kind": row.get("run_raw_kind") or row.get("queue_kind"),
                "run_status": row.get("run_status"),
                "dispatch_status": str(row["dispatch_status"]),
                "raw_dispatch_status": row.get("raw_dispatch_status"),
                "created_at": row.get("created_at"),
                "dispatch_requested_at": row.get("dispatch_requested_at"),
                "dispatch_updated_at": row.get("dispatch_updated_at"),
                "dispatch_attempt": (
                    None if row.get("raw_dispatch_status") is None
                    else int(row.get("dispatch_attempt") or 0)
                ),
                "queue_position": (
                    int(row["queue_position"])
                    if view == "queued" and row.get("queue_position") is not None
                    else None
                ),
                "stage_summary": _stage_summary(stage_rows.get(run_id_value)),
                "integrity_warnings": _warnings(row),
            })
        return {
            "schema_version": "scheduler_task_page_v1",
            "items": items,
            "next_cursor": (
                _encode_cursor(signature, last_after)
                if truncated and last_after is not None else None
            ),
            "truncated": truncated,
            "queried_at": utc_now(),
            "matched_count": matched_count,
        }

    @staticmethod
    def _detail_base_sql() -> str:
        def string(column: str, path: str, alias: str) -> str:
            return (
                f"CASE WHEN json_valid({column}) "
                f"THEN json_extract_string({column}, '{path}') END AS {alias}"
            )

        def value(column: str, path: str, alias: str) -> str:
            return (
                f"CASE WHEN json_valid({column}) "
                f"THEN json_extract({column}, '{path}') END AS {alias}"
            )

        def array_length(column: str, path: str, alias: str) -> str:
            return (
                f"CASE WHEN json_valid({column}) "
                f"AND json_type({column}, '{path}')='ARRAY' "
                f"THEN json_array_length({column}, '{path}') END AS {alias}"
            )

        fields = [
            "u.run_id, u.has_run, u.run_status, u.created_at, u.research_study_id",
            "u.graph_valid, u.graph_kind, u.graph_schema, u.queue_kind",
            "u.run_decoded_kind, u.run_raw_kind",
            "u.raw_dispatch_status, u.dispatch_requested_at, u.dispatch_updated_at",
            "u.dispatch_attempt",
            "substring(u.dispatch_error_json,1,8193) AS dispatch_error_json",
            (
                "CASE WHEN json_valid(u.dispatch_error_json) "
                "THEN json_extract_string(u.dispatch_error_json, '$.code') END "
                "AS dispatch_error_code"
            ),
            (
                "CASE WHEN json_valid(u.dispatch_error_json) "
                "THEN substring(json_extract_string(u.dispatch_error_json, '$.message'),1,4097) "
                "END AS dispatch_error_message"
            ),
            "length(u.dispatch_error_json) AS dispatch_error_length",
            "u.task_kind, u.dispatch_status, u.queue_position",
            "r.config_hash, r.plan_hash, r.request_hash, r.code_revision",
            string("r.config_json", "$.schema_version", "config_schema"),
            string("r.config_json", "$.feature_set_ref", "config_feature_set_ref"),
            string("r.research_request_json", "$.schema_version", "request_schema"),
            string("r.research_request_json", "$.study_id", "feature_study_id"),
            string("r.research_request_json", "$.study_revision", "feature_study_revision"),
            string("r.research_plan_json", "$.feature_set_ref", "feature_set_ref"),
            string("r.research_plan_json", "$.feature_set_hash", "feature_set_hash"),
            value("r.research_plan_json", "$.source_refs", "feature_sources_json"),
            value("r.research_plan_json", "$.split_ref", "feature_split_json"),
            string("r.research_plan_json", "$.split_id", "feature_split_id"),
            value("r.research_plan_json", "$.scope", "feature_scope_json"),
            string(
                "r.research_request_json",
                "$.config_ref.content_hash",
                "config_ref_hash",
            ),
            string(
                "r.research_request_json",
                "$.config_ref.schema_version",
                "config_ref_schema",
            ),
            string("r.execution_json", "$.schema_version", "execution_schema"),
            string("r.execution_json", "$.request.schema_version", "execution_request_schema"),
            string("r.execution_json", "$.task_kind", "execution_task_kind"),
            string(
                "r.execution_json",
                "$.request.config_ref.content_hash",
                "execution_config_ref_hash",
            ),
            string(
                "r.execution_json",
                "$.request.config_ref.schema_version",
                "execution_config_ref_schema",
            ),
            string(
                "r.execution_json",
                "$.request.event_config.feature_set_ref",
                "event_feature_set_ref",
            ),
            string(
                "r.execution_json",
                "$.request.composite_config.composite_engine.feature_set_ref",
                "composite_feature_set_ref",
            ),
            string(
                "r.execution_json",
                "$.config.feature_set_ref",
                "execution_feature_set_ref",
            ),
            string(
                "r.execution_json",
                "$.request.execution_context.study_id",
                "context_study_id",
            ),
            string(
                "r.execution_json",
                "$.request.execution_context.study_revision",
                "context_study_revision",
            ),
            value(
                "r.execution_json",
                "$.request.execution_context.source_refs",
                "context_sources_json",
            ),
            value("r.execution_json", "$.source_refs", "execution_sources_json"),
            value(
                "r.execution_json",
                "$.request.event_config.split_ref",
                "event_split_json",
            ),
            value(
                "r.execution_json",
                "$.request.composite_config.composite_engine.split_ref",
                "composite_split_json",
            ),
            value(
                "r.execution_json",
                "$.request.phenomenon_config.phenomenon_discovery.split_ref",
                "phenomenon_split_json",
            ),
            value("r.execution_json", "$.config.split_ref", "execution_split_json"),
            value(
                "r.execution_json",
                "$.request.event_config.scope",
                "event_scope_json",
            ),
            value(
                "r.execution_json",
                "$.request.composite_config.composite_engine.scope",
                "composite_scope_json",
            ),
            value(
                "r.execution_json",
                "$.request.phenomenon_config.phenomenon_discovery.scope",
                "phenomenon_scope_json",
            ),
            value("r.execution_json", "$.config.scope", "execution_scope_json"),
            string("r.execution_json", "$.request_hash", "execution_request_hash"),
            string("r.execution_json", "$.identity_hash", "execution_identity_hash"),
            string(
                "r.execution_json",
                "$.execution_identity_hash",
                "execution_execution_identity_hash",
            ),
            string(
                "r.execution_json",
                "$.base_identity_hash",
                "execution_base_identity_hash",
            ),
            string(
                "r.execution_json",
                "$.artifact_identity_hash",
                "execution_artifact_identity_hash",
            ),
            string("r.execution_json", "$.config.profile", "execution_profile"),
            string(
                "r.execution_json",
                "$.request.event_config.profile",
                "event_profile",
            ),
            string(
                "r.execution_json",
                "$.request.composite_config.composite_engine.profile",
                "composite_profile",
            ),
            string(
                "r.execution_json",
                "$.runtime_options.score_batch_rows",
                "score_batch_rows",
            ),
            string("r.config_json", "$.availability_mode", "config_availability_mode"),
            string(
                "r.execution_json",
                "$.request.event_config.availability_mode",
                "event_availability_mode",
            ),
            string(
                "r.execution_json",
                "$.request.composite_config.composite_engine.availability_mode",
                "composite_availability_mode",
            ),
            string(
                "r.execution_json",
                "$.request.phenomenon_config.phenomenon_discovery.availability_mode",
                "phenomenon_availability_mode",
            ),
            string(
                "r.execution_json",
                "$.config.availability_mode",
                "execution_availability_mode",
            ),
            value("r.execution_json", "$.quality_flags", "execution_quality_flags_json"),
            value("r.research_plan_json", "$.quality_flags", "feature_quality_flags_json"),
            string("r.execution_json", "$.partition_count", "partition_count"),
            string("r.execution_json", "$.fact_count", "fact_count"),
            array_length(
                "r.research_plan_json",
                "$.selected_item_ids",
                "feature_selected_count",
            ),
            array_length(
                "r.execution_json",
                "$.selected_items",
                "execution_selected_count",
            ),
            array_length(
                "r.execution_json",
                "$.request.event_config.items",
                "event_selected_count",
            ),
            string("r.graph_json", "$.identity_hash", "graph_identity_hash"),
            string(
                "r.research_summary_json",
                "$.error.code",
                "run_error_code",
            ),
            string(
                "r.research_summary_json",
                "$.error.message",
                "run_error_message",
            ),
        ]
        return (
            """
            WITH selected AS (
              SELECT
                r.run_id AS run_id, 1 AS has_run, r.status AS run_status,
                r.created_at AS created_at, r.research_study_id AS research_study_id,
                json_valid(r.graph_json) AS graph_valid,
                CASE WHEN json_valid(r.graph_json)
                     THEN json_extract_string(r.graph_json, '$.task_kind') END AS graph_kind,
                CASE WHEN json_valid(r.graph_json)
                     THEN json_extract_string(r.graph_json, '$.schema_version') END AS graph_schema,
                q.task_kind AS queue_kind, q.status AS raw_dispatch_status,
                q.requested_at AS dispatch_requested_at,
                q.updated_at AS dispatch_updated_at,
                q.attempt AS dispatch_attempt, q.error_json AS dispatch_error_json
              FROM runs r
              LEFT JOIN research_dispatch_queue q ON q.run_id=r.run_id
              WHERE r.run_id=?
              UNION ALL
              SELECT
                q.run_id, 0, NULL, NULL, NULL, NULL, NULL, NULL,
                q.task_kind, q.status, q.requested_at, q.updated_at,
                q.attempt, q.error_json
              FROM research_dispatch_queue q
              WHERE q.run_id=? AND NOT EXISTS (
                SELECT 1 FROM runs r WHERE r.run_id=q.run_id
              )
            ),
            decoded AS (
              SELECT
                *,
                CASE
                  WHEN graph_kind IN (
                    'feature','event','composite','phenomenon','falsification'
                  ) THEN graph_kind
                  WHEN graph_schema='event_engine_graph_v1' THEN 'event'
                  WHEN graph_schema='composite_engine_graph_v1' THEN 'composite'
                  WHEN graph_schema='phenomenon_engine_graph_v1' THEN 'phenomenon'
                  WHEN research_study_id IS NOT NULL THEN 'feature'
                  WHEN has_run=1 AND starts_with(run_id,'run_event_') THEN 'event'
                  WHEN has_run=1 AND starts_with(run_id,'run_composite_') THEN 'composite'
                  WHEN has_run=1 AND starts_with(run_id,'run_phenomenon_') THEN 'phenomenon'
                END AS run_decoded_kind,
                COALESCE(
                  graph_kind,
                  CASE
                    WHEN graph_schema='event_engine_graph_v1' THEN 'event'
                    WHEN graph_schema='composite_engine_graph_v1' THEN 'composite'
                    WHEN graph_schema='phenomenon_engine_graph_v1' THEN 'phenomenon'
                    WHEN research_study_id IS NOT NULL THEN 'feature'
                    WHEN has_run=1 AND starts_with(run_id,'run_event_') THEN 'event'
                    WHEN has_run=1 AND starts_with(run_id,'run_composite_') THEN 'composite'
                    WHEN has_run=1 AND starts_with(run_id,'run_phenomenon_') THEN 'phenomenon'
                  END
                ) AS run_raw_kind
              FROM selected
            ),
            unified AS (
              SELECT
                d.*,
                CASE
                  WHEN d.has_run=0 THEN
                    CASE WHEN d.queue_kind IN (
                      'feature','event','composite','phenomenon'
                    ) THEN d.queue_kind ELSE 'unknown' END
                  WHEN d.run_decoded_kind IN (
                    'feature','event','composite','phenomenon'
                  ) THEN d.run_decoded_kind
                  WHEN d.run_decoded_kind IS NOT NULL THEN 'unknown'
                  WHEN d.queue_kind IN (
                    'feature','event','composite','phenomenon'
                  ) THEN d.queue_kind
                  ELSE 'unknown'
                END AS task_kind,
                CASE
                  WHEN d.raw_dispatch_status IS NULL THEN 'NOT_QUEUED'
                  WHEN d.raw_dispatch_status IN ('QUEUED','RUNNING','DONE','FAILED')
                    THEN d.raw_dispatch_status
                  ELSE 'UNKNOWN'
                END AS dispatch_status,
                CAST(NULL AS BIGINT) AS queue_position
              FROM decoded d
              WHERE d.has_run=0
                 OR d.run_decoded_kind IN (
                   'feature','event','composite','phenomenon'
                 )
                 OR d.queue_kind IN (
                   'feature','event','composite','phenomenon'
                 )
            )
            SELECT """
            + ", ".join(fields)
            + " FROM unified u LEFT JOIN runs r ON r.run_id=u.run_id"
        )

    def _task_row(self, connection, run_id: str) -> dict[str, Any]:
        result = connection.execute(self._detail_base_sql(), [run_id, run_id])
        row = result.fetchone()
        if row is None:
            raise SchedulerTaskNotFoundError(
                f"unknown scheduler task: {run_id}",
                details={"run_id": run_id},
            )
        return dict(zip([item[0] for item in result.description], row, strict=True))

    @staticmethod
    def _stage_queries(
        connection,
        run_id: str,
    ) -> tuple[dict[str, Any] | None, dict[str, Any] | None, dict[str, int]]:
        latest_result = connection.execute(
            """
            SELECT stage_run_id,stage_name,status,attempt,started_at,finished_at,
                   work_key,research_role,registry_order,
                   substring(metrics_json,1,16385) AS metrics_json,
                   substring(error_json,1,8193) AS error_json,
                   CASE WHEN json_valid(error_json)
                        THEN json_extract_string(error_json,'$.code') END AS error_code,
                   CASE WHEN json_valid(error_json)
                        THEN substring(json_extract_string(error_json,'$.message'),1,4097)
                        END AS error_message,
                   length(metrics_json) AS metrics_length,
                   length(error_json) AS error_length
            FROM stage_runs WHERE run_id=?
            ORDER BY registry_order DESC,stage_run_id DESC LIMIT 1
            """,
            [run_id],
        )
        latest_row = latest_result.fetchone()
        latest = (
            None
            if latest_row is None
            else dict(
                zip(
                    [item[0] for item in latest_result.description],
                    latest_row,
                    strict=True,
                )
            )
        )
        error_result = connection.execute(
            """
            SELECT stage_run_id,stage_name,attempt,
                   substring(error_json,1,8193) AS error_json,
                   CASE WHEN json_valid(error_json)
                        THEN json_extract_string(error_json,'$.code') END AS error_code,
                   CASE WHEN json_valid(error_json)
                        THEN substring(json_extract_string(error_json,'$.message'),1,4097)
                        END AS error_message,
                   length(error_json) AS error_length
            FROM stage_runs WHERE run_id=? AND error_json IS NOT NULL
            ORDER BY registry_order DESC,stage_run_id DESC LIMIT 1
            """,
            [run_id],
        )
        error_row = error_result.fetchone()
        stage_error = (
            None
            if error_row is None
            else dict(
                zip(
                    [item[0] for item in error_result.description],
                    error_row,
                    strict=True,
                )
            )
        )
        count_result = connection.execute(
            """
            SELECT count(*) AS total,
                   coalesce(sum(CASE WHEN status IN ('SUCCEEDED','CACHED') THEN 1 ELSE 0 END),0)
                       AS completed,
                   coalesce(sum(CASE WHEN status='SUCCEEDED' THEN 1 ELSE 0 END),0) AS succeeded,
                   coalesce(sum(CASE WHEN status='CACHED' THEN 1 ELSE 0 END),0) AS cached,
                   coalesce(sum(CASE WHEN status='RUNNING' THEN 1 ELSE 0 END),0) AS running,
                   coalesce(sum(CASE WHEN status='FAILED' THEN 1 ELSE 0 END),0) AS failed,
                   coalesce(sum(CASE WHEN status='BLOCKED' THEN 1 ELSE 0 END),0) AS blocked,
                   coalesce(sum(CASE WHEN status='PENDING' THEN 1 ELSE 0 END),0) AS pending,
                   coalesce(sum(CASE WHEN status='SKIPPED' THEN 1 ELSE 0 END),0) AS skipped
            FROM stage_runs WHERE run_id=?
            """,
            [run_id],
        )
        count_row = count_result.fetchone()
        counts = dict(
            zip(
                [item[0] for item in count_result.description],
                count_row or (0,) * len(count_result.description),
                strict=True,
            )
        )
        return latest, stage_error, {key: int(value) for key, value in counts.items()}

    @staticmethod
    def _reference_counts(
        connection,
        run_id: str,
    ) -> tuple[dict[str, int], list[str]]:
        row = connection.execute(
            """
            SELECT
              coalesce(sum(CASE WHEN json_valid(inputs_json)
                AND json_type(inputs_json)='OBJECT'
                THEN json_array_length(json_keys(inputs_json)) ELSE 0 END),0)
                AS inputs_count,
              coalesce(sum(CASE WHEN json_valid(artifacts_json)
                AND json_type(artifacts_json)='OBJECT'
                THEN json_array_length(json_keys(artifacts_json)) ELSE 0 END),0)
                AS artifacts_count,
              coalesce(sum(CASE WHEN NOT json_valid(inputs_json)
                OR json_type(inputs_json)<>'OBJECT' THEN 1 ELSE 0 END),0)
                AS inputs_invalid,
              coalesce(sum(CASE WHEN NOT json_valid(artifacts_json)
                OR json_type(artifacts_json)<>'OBJECT' THEN 1 ELSE 0 END),0)
                AS artifacts_invalid
            FROM stage_runs WHERE run_id=?
            """,
            [run_id],
        ).fetchone()
        counts = {
            "inputs_count": int(row[0]),
            "artifacts_count": int(row[1]),
        }
        warnings = []
        if int(row[2]):
            warnings.append("INPUT_REFS_INVALID")
        if int(row[3]):
            warnings.append("ARTIFACT_REFS_INVALID")
        return counts, warnings

    @staticmethod
    def _summary(row: Mapping[str, Any], stage: Mapping[str, Any] | None) -> dict[str, Any]:
        return {
            "run_id": str(row["run_id"]),
            "task_kind": str(row["task_kind"]),
            "raw_task_kind": row.get("run_raw_kind") or row.get("queue_kind"),
            "run_status": row.get("run_status"),
            "dispatch_status": str(row["dispatch_status"]),
            "raw_dispatch_status": row.get("raw_dispatch_status"),
            "created_at": row.get("created_at"),
            "dispatch_requested_at": row.get("dispatch_requested_at"),
            "dispatch_updated_at": row.get("dispatch_updated_at"),
            "dispatch_attempt": (
                None
                if row.get("raw_dispatch_status") is None
                else int(row.get("dispatch_attempt") or 0)
            ),
            "queue_position": None,
            "stage_summary": _stage_summary(stage),
            "integrity_warnings": _warnings(row),
        }

    @staticmethod
    def _time_field(value: Any, source: str) -> dict[str, Any]:
        return {"value": value, "source": source if value is not None else None}

    @staticmethod
    def _split_view(
        value: Any,
        fallback_split_id: Any = None,
    ) -> dict[str, Any] | None:
        parsed = _safe_json(value)
        if not isinstance(parsed, Mapping):
            return None
        result = {
            "split_id": parsed.get("split_id") or fallback_split_id,
            "content_hash": parsed.get("content_hash"),
        }
        return result if any(item is not None for item in result.values()) else None

    @classmethod
    def _context_view(cls, row: Mapping[str, Any]) -> dict[str, Any]:
        kind = str(row["task_kind"])
        if kind == "feature":
            study_id = row.get("feature_study_id")
            study_revision = row.get("feature_study_revision")
            feature_set_ref = row.get("feature_set_ref") or row.get("config_feature_set_ref")
            source_value = _safe_json(row.get("feature_sources_json"))
            split_value = row.get("feature_split_json")
            scope_value = row.get("feature_scope_json")
            source_origin = "research_plan"
        else:
            study_id = row.get("context_study_id")
            study_revision = row.get("context_study_revision")
            feature_set_ref = (
                row.get("execution_feature_set_ref")
                or row.get("event_feature_set_ref")
                or row.get("composite_feature_set_ref")
                or row.get("config_feature_set_ref")
            )
            source_value = _safe_json(
                row.get("context_sources_json")
                or row.get("execution_sources_json")
                or row.get("feature_sources_json")
            )
            split_value = (
                row.get("event_split_json")
                or row.get("composite_split_json")
                or row.get("phenomenon_split_json")
                or row.get("execution_split_json")
                or row.get("feature_split_json")
            )
            scope_value = (
                row.get("event_scope_json")
                or row.get("composite_scope_json")
                or row.get("phenomenon_scope_json")
                or row.get("execution_scope_json")
                or row.get("feature_scope_json")
            )
            source_origin = "execution.request"
        sources = source_value if isinstance(source_value, list) else []
        sources = [
            str(item)[:256]
            for item in sources
            if isinstance(item, (str, int))
        ]
        scope = _safe_json(scope_value)
        scope_truncated = False
        if isinstance(scope, Mapping):
            bounded_scope: dict[str, Any] = {}
            for key, limit in (
                ("instruments", 64),
                ("trade_dates", 64),
                ("session_filter", 32),
                ("session_ids", 32),
            ):
                values = scope.get(key)
                if isinstance(values, list):
                    bounded_scope[key] = values[:limit]
                    scope_truncated = scope_truncated or len(values) > limit
            for key in ("start", "end"):
                value = scope.get(key)
                if isinstance(value, str):
                    bounded_scope[key] = value[:128]
            scope = bounded_scope
        else:
            scope = None
        revision = None
        if study_revision is not None:
            with suppress(TypeError, ValueError):
                revision = int(study_revision)
        return {
            "study_id": (
                None
                if study_id is None
                else {"value": str(study_id)[:256], "source": source_origin}
            ),
            "study_revision": (
                None
                if revision is None
                else {"value": revision, "source": source_origin}
            ),
            "feature_set_ref": (
                None
                if feature_set_ref is None
                else {"value": str(feature_set_ref)[:256], "source": source_origin}
            ),
            "source_refs": {
                "items": sources[:32],
                "count": len(sources),
                "truncated": len(sources) > 32,
                "source": source_origin,
            },
            "split_ref": {
                "value": cls._split_view(
                    split_value,
                    fallback_split_id=row.get("feature_split_id"),
                ),
                "source": source_origin,
            },
            "scope": {
                "value": scope,
                "source": source_origin,
                "truncated": scope_truncated,
            },
        }

    @staticmethod
    def _configuration_view(row: Mapping[str, Any]) -> dict[str, Any]:
        hashes = {
            "config": row.get("config_hash"),
            "request": row.get("request_hash") or row.get("execution_request_hash"),
            "plan": row.get("plan_hash"),
            "feature_set": row.get("feature_set_hash"),
            "identity": row.get("execution_identity_hash") or row.get("graph_identity_hash"),
            "execution_identity": row.get("execution_execution_identity_hash"),
            "base_identity": row.get("execution_base_identity_hash"),
            "artifact_identity": row.get("execution_artifact_identity_hash"),
        }
        hashes = {
            key: str(value)[:256]
            for key, value in hashes.items()
            if value is not None
        }
        schemas = sorted(
            {
                str(value)[:128]
                for value in (
                    row.get("config_schema"),
                    row.get("request_schema"),
                    row.get("execution_schema"),
                    row.get("execution_request_schema"),
                )
                if value is not None
            }
        )
        summary: dict[str, Any] = {}
        profile = row.get("execution_profile") or row.get("event_profile") or row.get("composite_profile")
        if profile is not None:
            summary["profile"] = str(profile)[:128]
        for key, names in (
            (
                "selected_item_count",
                (
                    row.get("execution_selected_count"),
                    row.get("event_selected_count"),
                    row.get("feature_selected_count"),
                ),
            ),
            ("partition_count", (row.get("partition_count"),)),
            ("fact_count", (row.get("fact_count"),)),
            ("score_batch_rows", (row.get("score_batch_rows"),)),
        ):
            candidate = next((item for item in names if item is not None), None)
            if candidate is not None:
                with suppress(TypeError, ValueError):
                    summary[key] = int(candidate)
        refs = []
        config_ref_hash = row.get("config_ref_hash") or row.get("execution_config_ref_hash")
        if config_ref_hash:
            refs.append({
                "content_hash": str(config_ref_hash)[:256],
                "schema_version": (
                    None
                    if (
                        row.get("config_ref_schema") is None
                        and row.get("execution_config_ref_schema") is None
                    )
                    else str(
                        row.get("config_ref_schema")
                        or row.get("execution_config_ref_schema")
                    )[:128]
                ),
                "alias": "config_ref",
            })
        availability_mode = next(
            (
                row.get(key)
                for key in (
                    "execution_availability_mode",
                    "event_availability_mode",
                    "composite_availability_mode",
                    "phenomenon_availability_mode",
                    "config_availability_mode",
                )
                if row.get(key) is not None
            ),
            None,
        )
        quality_value = _safe_json(
            row.get("execution_quality_flags_json")
            or row.get("feature_quality_flags_json")
        )
        quality_flags = (
            sorted({
                str(item)[:128]
                for item in quality_value
                if isinstance(item, (str, int))
            })[:32]
            if isinstance(quality_value, list)
            else []
        )
        return {
            "schema_versions": schemas[:8],
            "hashes": hashes,
            "summary": summary,
            "refs": refs,
            "restrictions": {
                "availability_mode": (
                    None if availability_mode is None else str(availability_mode)[:128]
                ),
                "quality_flags": quality_flags,
                "research_only": (
                    True
                    if (
                        availability_mode == "research_only"
                        or "research_only" in quality_flags
                    )
                    else (
                        False
                        if availability_mode is not None
                        else None
                    )
                ),
                "availability_unverified": (
                    True if "availability_unverified" in quality_flags else None
                ),
            },
            "truncated": False,
        }

    @staticmethod
    def _stage_error_view(stage_error: Mapping[str, Any] | None) -> dict[str, Any] | None:
        if stage_error is None:
            return None
        if stage_error.get("error_code") is not None or stage_error.get("error_message") is not None:
            parsed = {
                "code": stage_error.get("error_code"),
                "message": stage_error.get("error_message"),
            }
        else:
            parsed = _safe_json(stage_error.get("error_json"))
            if parsed is None:
                parsed = {
                    "message": str(stage_error.get("error_json") or "")[:8192],
                }
        return _error_view(parsed, source="stage")

    @staticmethod
    def _progress_view(
        row: Mapping[str, Any],
        latest_stage: Mapping[str, Any] | None,
        counts: Mapping[str, int],
        checkpoint: Mapping[str, Any] | None,
        *,
        queried_at: str,
    ) -> dict[str, Any]:
        kind = str(row["task_kind"])
        stage_metrics = _bounded_metrics(_safe_json((latest_stage or {}).get("metrics_json")))
        warnings: list[str] = []
        if (
            latest_stage is not None
            and latest_stage.get("metrics_length") is not None
            and int(latest_stage["metrics_length"]) > 16384
        ):
            warnings.append("STAGE_METRICS_TRUNCATED")
        completed: int | None = None
        total: int | None = None
        unit: str | None = None
        source = None
        last_progress_at = None
        phase = (
            None
            if latest_stage is None
            else latest_stage.get("status")
        ) or row.get("dispatch_status")

        if kind == "feature":
            completed = int(counts.get("completed", 0))
            total = int(counts.get("total", 0))
            unit = "work_items"
            source = "stage_runs.aggregate"
            if total == 0:
                warnings.append("PROGRESS_UNKNOWN" if row.get("dispatch_status") != "DONE" else "NO_WORK")
        elif kind == "event":
            source = "stage_runs.metrics" if stage_metrics else None
            metric_total = _optional_nonnegative_int(stage_metrics.get("groups"))
            if checkpoint is not None:
                candidate = checkpoint.get("progress")
                if isinstance(candidate, Mapping):
                    metrics = {
                        "scores": candidate.get("scores"),
                        "triggers": candidate.get("triggers"),
                        "episodes": candidate.get("episodes"),
                        "completed_groups": candidate.get("completed_groups"),
                        "total_groups": candidate.get("total_groups"),
                    }
                    stage_metrics = _bounded_metrics(metrics)
                    completed = _optional_nonnegative_int(candidate.get("completed_groups"))
                    total = _optional_nonnegative_int(candidate.get("total_groups"))
                    unit = "groups"
                    source = "event_checkpoint"
                    last_progress_at = _relative_time(candidate.get("updated_at"))
                else:
                    warnings.append("CHECKPOINT_INVALID")
            elif (
                metric_total is not None
                and latest_stage is not None
                and latest_stage.get("status") in {"SUCCEEDED", "CACHED"}
            ):
                completed = metric_total
                total = metric_total
                unit = "groups"
                source = "stage_runs.metrics"
            elif metric_total is not None:
                total = metric_total
                unit = "groups"
        elif kind == "composite":
            source = "stage_runs.metrics" if stage_metrics else None
            execution_total = _optional_nonnegative_int(row.get("partition_count"))
            total = execution_total
            if checkpoint is not None:
                if not any(
                    key in checkpoint
                    for key in (
                        "grids_processed",
                        "groups_complete",
                        "fragment_count",
                        "last_progress_at",
                        "complete",
                    )
                ):
                    warnings.append("CHECKPOINT_INVALID")
                else:
                    completed = _optional_nonnegative_int(checkpoint.get("groups_complete"))
                    total = execution_total
                    metrics = {
                        "grids_processed": checkpoint.get("grids_processed"),
                        "groups_complete": checkpoint.get("groups_complete"),
                        "fragment_count": checkpoint.get("fragment_count"),
                        "partitions_total": execution_total,
                        "complete": checkpoint.get("complete"),
                    }
                    stage_metrics = _bounded_metrics(metrics)
                    unit = "partitions"
                    source = "composite_checkpoint"
                    last_progress_at = _relative_time(checkpoint.get("last_progress_at"))
            elif (
                execution_total is not None
                and latest_stage is not None
                and latest_stage.get("status") in {"SUCCEEDED", "CACHED"}
            ):
                completed = execution_total
                total = execution_total
                unit = "partitions"
                source = "stage_runs.status"
        elif kind == "phenomenon":
            source = "stage_runs.metrics" if stage_metrics else None

        if completed is None and total is None and kind != "feature":
            warnings.append("PROGRESS_UNKNOWN")
        elif total is None:
            warnings.append("PROGRESS_TOTAL_UNKNOWN")
        elif total == 0:
            warnings.append("NO_WORK" if completed == 0 else "PROGRESS_INCONSISTENT")
        elif completed is None:
            warnings.append("PROGRESS_UNKNOWN")

        percent = None
        if (
            completed is not None
            and total is not None
            and unit is not None
            and total > 0
            and completed >= 0
            and completed <= total
        ):
            percent = completed / total
        elif (
            completed is not None
            and total is not None
            and (completed < 0 or completed > total or total < 0)
        ):
            warnings.append("PROGRESS_INCONSISTENT")
            completed = None
            total = None

        if last_progress_at is not None:
            try:
                age = datetime.now(UTC) - datetime.fromisoformat(last_progress_at)
                if age.total_seconds() > 300:
                    warnings.append("PROGRESS_EVIDENCE_STALE")
            except ValueError:
                last_progress_at = None
        return {
            "completed": completed,
            "total": total,
            "unit": unit,
            "percent": percent,
            "phase": phase,
            "metrics": stage_metrics,
            "source": source,
            "sampled_at": queried_at,
            "last_progress_at": last_progress_at,
            "warnings": sorted(set(warnings)),
            "zero_work": (
                completed == 0
                and total == 0
                and kind in {"feature", "event", "composite"}
                and (
                    row.get("run_status") in {"COMPLETE", "NO_WORK"}
                    or row.get("dispatch_status") == "DONE"
                )
            ),
        }

    def detail(
        self,
        run_id: str,
        *,
        owner: Mapping[str, Any] | None = None,
    ) -> dict[str, Any]:
        run_id = _run_id(run_id)
        queried_at = utc_now()

        def select(connection):
            row = self._task_row(connection, run_id)
            latest_stage, stage_error, counts = self._stage_queries(connection, run_id)
            reference_counts, reference_warnings = self._reference_counts(connection, run_id)
            return row, latest_stage, stage_error, counts, reference_counts, reference_warnings

        (
            row,
            latest_stage,
            stage_error,
            counts,
            reference_counts,
            reference_warnings,
        ) = self._read(select)
        task_kind = str(row["task_kind"])
        checkpoint: dict[str, Any] | None = None
        checkpoint_warnings: list[str] = []
        if task_kind in {"event", "composite"}:
            metrics = _bounded_metrics(_safe_json((latest_stage or {}).get("metrics_json")))
            needs_checkpoint = (
                task_kind == "event"
                and (
                    metrics.get("groups") is None
                    and metrics.get("completed_groups") is None
                    and metrics.get("total_groups") is None
                )
            ) or (
                task_kind == "composite"
                and metrics.get("partitions") is None
            )
            if needs_checkpoint:
                checkpoint_result = _read_checkpoint(self._registry, task_kind, run_id)
                checkpoint = checkpoint_result["value"]
                checkpoint_warnings = list(checkpoint_result["warnings"])

        progress = self._progress_view(
            row,
            latest_stage,
            counts,
            checkpoint,
            queried_at=queried_at,
        )
        progress["warnings"] = sorted(set(progress["warnings"] + checkpoint_warnings))
        warning_items = [
            {"code": code, "message": _warning_message(code), "source": "scheduler"}
            for code in sorted(
                set(
                    _warnings(row)
                    + reference_warnings
                    + progress["warnings"]
                )
            )
        ]
        dispatch_error = _error_view(
            {
                "code": row.get("dispatch_error_code"),
                "message": row.get("dispatch_error_message"),
            }
            if (
                row.get("dispatch_error_code") is not None
                or row.get("dispatch_error_message") is not None
            )
            else _safe_json(row.get("dispatch_error_json")),
            source="dispatch",
        )
        run_error = None
        if row.get("run_error_code") or row.get("run_error_message"):
            run_error = _error_view(
                {
                    "code": row.get("run_error_code"),
                    "message": row.get("run_error_message"),
                },
                source="run",
            )
        owner_data = owner if isinstance(owner, Mapping) else {}
        active_tasks = owner_data.get("active_tasks")
        active_in_owner = (
            bool(active_tasks.get(run_id))
            if isinstance(active_tasks, Mapping)
            else None
        )
        references = {
            **reference_counts,
            "stages_count": int(counts.get("total", 0)),
            "artifacts_health": "unverified",
            "checked_at": None,
            "sections": {
                "stages": {"rpc": "scheduler.tasks.stages"},
                "inputs": {"rpc": "scheduler.tasks.refs", "section": "inputs"},
                "artifacts": {"rpc": "scheduler.tasks.refs", "section": "artifacts"},
            },
        }
        return {
            "schema_version": "scheduler_task_detail_v1",
            "run_id": run_id,
            "task_kind": task_kind,
            "queried_at": queried_at,
            "summary": self._summary(row, latest_stage),
            "context": self._context_view(row),
            "configuration": self._configuration_view(row),
            "execution": {
                "owner_sampled_at": owner_data.get("owner_sampled_at"),
                "active_in_owner": active_in_owner,
                "current_stage": _stage_summary(latest_stage),
                "stage_attempt": (
                    None
                    if latest_stage is None
                    else int(latest_stage.get("attempt") or 0)
                ),
            },
            "times": {
                "created_at": self._time_field(row.get("created_at"), "run.created_at"),
                "dispatch_requested_at": self._time_field(
                    row.get("dispatch_requested_at"),
                    "queue.requested_at",
                ),
                "dispatch_updated_at": self._time_field(
                    row.get("dispatch_updated_at"),
                    "queue.updated_at",
                ),
                "started_at": {
                    "value": None,
                    "source": (
                        None
                        if latest_stage is None
                        else "stage.started_at_not_linked_to_dispatch_attempt"
                    ),
                },
                "finished_at": {
                    "value": None,
                    "source": (
                        None
                        if latest_stage is None
                        else "stage.finished_at_not_linked_to_dispatch_attempt"
                    ),
                },
            },
            "progress": progress,
            "errors": {
                "dispatch": dispatch_error,
                "run": run_error,
                "stage": self._stage_error_view(stage_error),
            },
            "references": references,
            "warnings": warning_items,
        }

    def stages(
        self,
        run_id: str,
        *,
        limit: int = DEFAULT_PAGE_SIZE,
        cursor: str | None = None,
    ) -> dict[str, Any]:
        run_id = _run_id(run_id)
        limit = _validate_limit(limit)
        filters = {"run_id": run_id, "limit": limit}
        signature = _query_signature(filters, ["registry_order", "stage_run_id"])
        after = _decode_generic_cursor(cursor, signature, after_types=(int, str))

        def select(connection):
            task = self._task_row(connection, run_id)
            clauses = ["run_id=?"]
            params: list[Any] = [run_id]
            if after is not None:
                clauses.append(
                    "(registry_order>? OR (registry_order=? AND stage_run_id>?))"
                )
                params.extend([after[0], after[0], after[1]])
            count = int(
                connection.execute(
                    "SELECT count(*) FROM stage_runs WHERE run_id=?",
                    [run_id],
                ).fetchone()[0]
            )
            result = connection.execute(
                """
                SELECT stage_run_id,stage_name,status,attempt,started_at,finished_at,
                       work_key,research_role,registry_order,
                       substring(metrics_json,1,16385) AS metrics_json,
                       substring(error_json,1,8193) AS error_json,
                       CASE WHEN json_valid(error_json)
                            THEN json_extract_string(error_json,'$.code') END AS error_code,
                       CASE WHEN json_valid(error_json)
                            THEN substring(json_extract_string(error_json,'$.message'),1,4097)
                            END AS error_message,
                       length(metrics_json) AS metrics_length,
                       length(error_json) AS error_length
                FROM stage_runs WHERE """
                + " AND ".join(clauses)
                + " ORDER BY registry_order,stage_run_id LIMIT ?",
                [*params, limit + 1],
            )
            rows = [
                dict(zip([item[0] for item in result.description], row, strict=True))
                for row in result.fetchall()
            ]
            return count, rows, int(task.get("has_run") or 0) == 1

        matched_count, rows, has_run = self._read(select)
        truncated = len(rows) > limit
        rows = rows[:limit]
        items = []
        for row in rows:
            metrics_json = row.get("metrics_json")
            metrics = _bounded_metrics(_safe_json(metrics_json))
            metric_warnings = []
            if row.get("metrics_length") and int(row["metrics_length"]) > 16384:
                metric_warnings.append("STAGE_METRICS_TRUNCATED")
            if row.get("error_code") is not None or row.get("error_message") is not None:
                parsed_error = {
                    "code": row.get("error_code"),
                    "message": row.get("error_message"),
                }
            else:
                parsed_error = _safe_json(row.get("error_json"))
                if parsed_error is None and row.get("error_json"):
                    parsed_error = {
                        "message": str(row.get("error_json"))[:8192],
                    }
            items.append({
                "stage_run_id": row["stage_run_id"],
                "name": (
                    None
                    if row.get("stage_name") is None
                    else str(row.get("stage_name"))[:256]
                ),
                "status": row.get("status"),
                "attempt": int(row.get("attempt") or 0),
                "work_key": (
                    None
                    if row.get("work_key") is None
                    else str(row.get("work_key"))[:256]
                ),
                "role": (
                    None
                    if row.get("research_role") is None
                    else str(row.get("research_role"))[:128]
                ),
                "started_at": row.get("started_at"),
                "finished_at": row.get("finished_at"),
                "time_sources": {
                    "started_at": None if row.get("started_at") is None else "stage_runs.started_at",
                    "finished_at": None if row.get("finished_at") is None else "stage_runs.finished_at",
                },
                "metrics": metrics,
                "warnings": metric_warnings,
                "error": _error_view(parsed_error, source="stage"),
            })
        items = _bound_stage_items(items)
        last_after = (
            [int(rows[-1]["registry_order"]), str(rows[-1]["stage_run_id"])]
            if truncated and rows
            else None
        )
        return {
            "schema_version": "scheduler_stage_page_v1",
            "run_id": run_id,
            "items": items,
            "next_cursor": (
                None
                if last_after is None
                else _encode_cursor(signature, last_after)
            ),
            "truncated": truncated,
            "queried_at": utc_now(),
            "matched_count": matched_count,
            "warnings": [] if has_run else ["RUN_MISSING"],
        }

    def refs(
        self,
        run_id: str,
        *,
        section: str,
        limit: int = DEFAULT_PAGE_SIZE,
        cursor: str | None = None,
    ) -> dict[str, Any]:
        run_id = _run_id(run_id)
        section = _validate_choice(section, "section", {"inputs", "artifacts"})
        if section is None:
            raise ResearchValidationError("section must be inputs or artifacts")
        limit = _validate_limit(limit)
        filters = {"run_id": run_id, "section": section, "limit": limit}
        signature = _query_signature(filters, ["registry_order", "alias"])
        after = _decode_generic_cursor(cursor, signature, after_types=(int, str))
        column = "inputs_json" if section == "inputs" else "artifacts_json"
        role = "input" if section == "inputs" else "artifact"

        def select(connection):
            task = self._task_row(connection, run_id)
            count_row = connection.execute(
                f"""
                SELECT
                  coalesce(sum(CASE WHEN json_valid({column})
                    AND json_type({column})='OBJECT'
                    THEN json_array_length(json_keys({column})) ELSE 0 END),0)
                    AS ref_count,
                  coalesce(sum(CASE WHEN NOT json_valid({column})
                    OR json_type({column})<>'OBJECT' THEN 1 ELSE 0 END),0)
                    AS invalid_count
                FROM stage_runs WHERE run_id=?
                """,
                [run_id],
            ).fetchone()
            clauses = []
            params: list[Any] = [run_id]
            if after is not None:
                clauses.append(
                    "(s.registry_order>? OR (s.registry_order=? AND e.key>?))"
                )
                params.extend([after[0], after[0], after[1]])
            where = " AND " + " AND ".join(clauses) if clauses else ""
            result = connection.execute(
                f"""
                SELECT s.stage_run_id,s.stage_name,s.attempt,s.registry_order,
                       e.key AS alias,
                       coalesce(
                         json_extract_string(e.value, '$.artifact_id'),
                         json_extract_string(e.value, '$.id')
                       ) AS ref_id,
                       json_extract_string(e.value, '$.artifact_type') AS artifact_type,
                       json_extract_string(e.value, '$.schema_version') AS schema_version,
                       json_extract_string(e.value, '$.content_hash') AS content_hash
                FROM (
                  SELECT stage_run_id,stage_name,attempt,registry_order,{column}
                  FROM stage_runs
                  WHERE run_id=? AND json_valid({column})
                    AND json_type({column})='OBJECT'
                ) s, json_each(s.{column}) e
                WHERE 1=1{where}
                ORDER BY s.registry_order,e.key
                LIMIT ?
                """,
                [*params, limit + 1],
            )
            rows = [
                dict(zip([item[0] for item in result.description], row, strict=True))
                for row in result.fetchall()
            ]
            return (
                int(count_row[0]),
                int(count_row[1]),
                rows,
                int(task.get("has_run") or 0) == 1,
            )

        matched_count, invalid_count, rows, has_run = self._read(select)
        truncated = len(rows) > limit
        rows = rows[:limit]
        warnings = []
        if not has_run:
            warnings.append("RUN_MISSING")
        if invalid_count:
            warnings.append(
                "INPUT_REFS_INVALID" if section == "inputs" else "ARTIFACT_REFS_INVALID"
            )
        items = [
            {
                "role": role,
                "alias": str(row["alias"])[:128],
                "ref_id": (
                    None
                    if row.get("ref_id") is None
                    else str(row.get("ref_id"))[:256]
                ),
                "artifact_type": (
                    None
                    if row.get("artifact_type") is None
                    else str(row.get("artifact_type"))[:128]
                ),
                "schema_version": (
                    None
                    if row.get("schema_version") is None
                    else str(row.get("schema_version"))[:128]
                ),
                "content_hash": (
                    None
                    if row.get("content_hash") is None
                    else str(row.get("content_hash"))[:256]
                ),
                "stage_run_id": row.get("stage_run_id"),
                "stage_name": (
                    None
                    if row.get("stage_name") is None
                    else str(row.get("stage_name"))[:256]
                ),
                "stage_attempt": int(row.get("attempt") or 0),
                "source": f"stage_runs.{column}",
                "health": {"status": "unverified", "checked_at": None},
            }
            for row in rows
        ]
        last_after = (
            [int(rows[-1]["registry_order"]), str(rows[-1]["alias"])]
            if truncated and rows
            else None
        )
        return {
            "schema_version": "scheduler_ref_page_v1",
            "run_id": run_id,
            "section": section,
            "items": items,
            "next_cursor": (
                None
                if last_after is None
                else _encode_cursor(signature, last_after)
            ),
            "truncated": truncated,
            "queried_at": utc_now(),
            "matched_count": matched_count,
            "warnings": sorted(set(warnings)),
        }

    @staticmethod
    def _where(
        filters: Mapping[str, Any],
        after: tuple[str, str] | None,
    ) -> tuple[str, list[Any]]:
        clauses: list[str] = []
        params: list[Any] = []
        view = str(filters["view"])
        if view == "running":
            clauses.append("dispatch_status = 'RUNNING'")
        elif view == "queued":
            clauses.append("dispatch_status = 'QUEUED'")
        elif view == "not_queued":
            clauses.append("raw_dispatch_status IS NULL")
        elif view == "terminal":
            clauses.append("raw_dispatch_status IN ('DONE', 'FAILED')")
        if filters["task_kind"] != "all":
            clauses.append("task_kind = ?")
            params.append(filters["task_kind"])
        if filters["dispatch_status"] is not None:
            clauses.append("dispatch_status = ?")
            params.append(filters["dispatch_status"])
        if filters["run_status"] is not None:
            clauses.append("run_status = ?")
            params.append(filters["run_status"])
        if filters["run_id"] is not None:
            clauses.append("run_id = ?")
            params.append(filters["run_id"])
        if filters["run_id_prefix"] is not None:
            clauses.append("starts_with(run_id, ?)")
            params.append(filters["run_id_prefix"])
        if filters["created_from"] is not None:
            clauses.append(
                "created_at IS NOT NULL AND "
                "TRY_CAST(created_at AS TIMESTAMPTZ) >= TRY_CAST(? AS TIMESTAMPTZ)"
            )
            params.append(filters["created_from"])
            clauses.append(
                "TRY_CAST(created_at AS TIMESTAMPTZ) < TRY_CAST(? AS TIMESTAMPTZ)"
            )
            params.append(filters["created_to"])
        if after is not None:
            sort_expression = (
                "dispatch_requested_at" if view == "queued"
                else "COALESCE(created_at, dispatch_requested_at)"
            )
            direction = ">" if view == "queued" else "<"
            clauses.append(
                f"({sort_expression} {direction} ? OR "
                f"({sort_expression} = ? AND run_id {direction} ?))"
            )
            params.extend([after[0], after[0], after[1]])
        return ("WHERE " + " AND ".join(clauses)) if clauses else "", params


__all__ = [
    "DEFAULT_PAGE_SIZE",
    "MAX_PAGE_SIZE",
    "SCHEDULER_QUERY_BUDGET_SECONDS",
    "InvalidCursorError",
    "SchedulerQueries",
    "SchedulerTaskNotFoundError",
]
