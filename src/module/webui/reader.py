"""Narrow read-only interface between the Web UI and the research owner."""

from __future__ import annotations

import re
import time
from collections.abc import Iterator
from contextlib import contextmanager
from contextvars import ContextVar
from pathlib import Path
from typing import Any, Protocol

from quantsage_discovery.research.rpc import rpc_call

REQUEST_DEADLINE_SECONDS = 30.0
_ABSOLUTE_PATH = re.compile(r"(?<![A-Za-z0-9_.-])/(?:[^\s,;:'\"]+)")
_PRIVATE_DETAIL_KEYS = {
    "database",
    "database_path",
    "owner_database",
    "path",
    "requested_database",
    "socket",
    "socket_path",
}
_REQUEST_DEADLINE: ContextVar[float | None] = ContextVar(
    "quantsage_webui_request_deadline", default=None
)


def _sanitize_detail(value: Any, *, depth: int = 0) -> Any:
    """Keep stable diagnostics while removing host paths and unbounded data."""
    if depth > 3:
        return "<truncated>"
    if isinstance(value, str):
        return _ABSOLUTE_PATH.sub("<path>", value)[:2048]
    if value is None or isinstance(value, (bool, int, float)):
        return value
    if isinstance(value, dict):
        return {
            str(key): _sanitize_detail(item, depth=depth + 1)
            for key, item in list(value.items())[:32]
            if str(key).casefold() not in _PRIVATE_DETAIL_KEYS
            and not str(key).casefold().endswith("_path")
        }
    if isinstance(value, (list, tuple)):
        return [_sanitize_detail(item, depth=depth + 1) for item in value[:32]]
    return "<redacted>"


def _safe_rpc_message(code: str, message: Any) -> str:
    if code == "INTERNAL_ERROR":
        return "研究 owner 暂时不可用"
    if code == "OWNER_UNAVAILABLE":
        return "研究 owner 当前离线或本地 socket 不可达，请稍后重试"
    text = "" if message is None else str(message)
    prefix = f"{code}:"
    if text.startswith(prefix):
        text = text[len(prefix):].strip()
    return _ABSOLUTE_PATH.sub("<path>", text)[:4096] or "研究 owner 无法完成请求"


@contextmanager
def bounded_request_deadline(
    seconds: float = REQUEST_DEADLINE_SECONDS,
) -> Iterator[None]:
    """Apply one cumulative deadline to every owner call in the request."""
    token = _REQUEST_DEADLINE.set(time.monotonic() + seconds)
    try:
        yield
    finally:
        _REQUEST_DEADLINE.reset(token)


class ReadOnlyRpcError(RuntimeError):
    """Stable RPC failure surfaced by the Web UI without leaking tracebacks."""

    def __init__(
        self,
        code: str,
        message: str,
        *,
        retryable: bool = False,
        details: dict[str, Any] | None = None,
        owner_request_id: str | None = None,
    ):
        super().__init__(message)
        self.code = code
        self.retryable = retryable
        self.details = details or {}
        self.owner_request_id = owner_request_id


class ResearchReader(Protocol):
    """The only research capabilities exposed to HTTP and page code."""

    def capabilities(
        self,
        *,
        category: str | None = None,
        kind: str | None = None,
        q: str | None = None,
        status: str | None = None,
        origin: str | None = None,
        limit: int = 50,
        cursor: str | None = None,
    ) -> dict[str, Any]: ...

    def environment(self) -> dict[str, Any]: ...

    def probe_environment(self) -> dict[str, Any]: ...

    def sources(
        self,
        *,
        q: str | None = None,
        source_id: str | None = None,
        limit: int = 50,
        cursor: str | None = None,
    ) -> dict[str, Any]: ...

    def get_source(self, ref: str) -> dict[str, Any]: ...

    def studies(
        self,
        *,
        q: str | None = None,
        status: str | None = None,
        source_ref: str | None = None,
        limit: int = 50,
        cursor: str | None = None,
    ) -> dict[str, Any]: ...

    def get_study(self, study_id: str, revision: int | None = None) -> dict[str, Any]: ...

    def study_history(
        self, study_id: str, *, limit: int = 50, cursor: str | None = None
    ) -> dict[str, Any]: ...

    def feature_sets(
        self,
        *,
        q: str | None = None,
        study_id: str | None = None,
        feature_set_id: str | None = None,
        status: str | None = None,
        limit: int = 50,
        cursor: str | None = None,
    ) -> dict[str, Any]: ...

    def get_feature_set(self, ref: str) -> dict[str, Any]: ...

    def runs(
        self,
        *,
        study_id: str | None = None,
        feature_set_ref: str | None = None,
        status: str | None = None,
        source_ref: str | None = None,
        instrument_id: str | None = None,
        start: str | None = None,
        end: str | None = None,
        limit: int = 50,
        cursor: str | None = None,
    ) -> dict[str, Any]: ...

    def get_run(self, run_id: str) -> dict[str, Any]: ...

    def features(
        self,
        *,
        q: str | None = None,
        kind: str | None = None,
        step: int | None = None,
        status: str | None = None,
        limit: int = 50,
        cursor: str | None = None,
    ) -> dict[str, Any]: ...

    def get_feature(self, ref: str) -> dict[str, Any]: ...

    def reviews(
        self,
        study_id: str,
        *,
        run_id: str | None = None,
        result_ref: str | None = None,
        limit: int = 50,
        cursor: str | None = None,
    ) -> dict[str, Any]: ...

    def coverage(
        self,
        study_id: str,
        *,
        revision: int | None = None,
        source_refs: list[str] | None = None,
        scope: dict[str, Any] | None = None,
        feature_set_ref: str | None = None,
        item_ids: list[str] | None = None,
        verify: bool = False,
    ) -> dict[str, Any]: ...

    def results(
        self,
        *,
        filters: dict[str, Any] | None = None,
        limit: int = 50,
        cursor: str | None = None,
        verify: bool = False,
    ) -> dict[str, Any]: ...

    def preview_results(
        self,
        result_refs: list[str],
        *,
        columns: list[str] | None = None,
        scope: dict[str, Any] | None = None,
        limit: int = 100,
        cursor: str | None = None,
    ) -> dict[str, Any]: ...

    def result_lineage(
        self,
        result_id: str,
        study_id: str,
        *,
        limit: int = 50,
        cursor: str | None = None,
    ) -> dict[str, Any]: ...

    def scheduler_summary(self) -> dict[str, Any]: ...

    def scheduler_tasks(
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
        limit: int = 50,
        cursor: str | None = None,
    ) -> dict[str, Any]: ...

    def scheduler_task(self, run_id: str) -> dict[str, Any]: ...

    def scheduler_stages(
        self,
        run_id: str,
        *,
        limit: int = 50,
        cursor: str | None = None,
    ) -> dict[str, Any]: ...

    def scheduler_refs(
        self,
        run_id: str,
        *,
        section: str,
        limit: int = 50,
        cursor: str | None = None,
    ) -> dict[str, Any]: ...


class RpcResearchReader:
    """Adapter for the same-user Unix-socket owner; never opens DuckDB."""

    def __init__(
        self,
        database: str | Path,
        *,
        socket_path: str | Path | None = None,
        timeout: float = 30.0,
    ):
        self.database = Path(database)
        self.socket_path = None if socket_path is None else Path(socket_path)
        self.timeout = timeout

    def _call(self, method: str, params: dict[str, Any]) -> Any:
        deadline = _REQUEST_DEADLINE.get()
        timeout = self.timeout
        if deadline is not None:
            timeout = min(timeout, deadline - time.monotonic())
            if timeout <= 0:
                raise ReadOnlyRpcError(
                    "REQUEST_TIMEOUT",
                    "Web UI request exceeded its cumulative 30 second owner budget",
                    retryable=True,
                    details={"timeout_seconds": REQUEST_DEADLINE_SECONDS},
                )
        try:
            response = rpc_call(
                self.database,
                method,
                params,
                socket_path=self.socket_path,
                timeout=timeout,
            )
        except Exception as exc:
            code = str(getattr(exc, "code", "OWNER_UNAVAILABLE"))
            details = getattr(exc, "details", None)
            raise ReadOnlyRpcError(
                code,
                _safe_rpc_message(code, exc),
                retryable=bool(getattr(exc, "retryable", code == "OWNER_UNAVAILABLE")),
                details=(
                    _sanitize_detail(details)
                    if isinstance(details, dict)
                    else {}
                ),
            ) from exc
        if not isinstance(response, dict) or response.get("schema_version") != "research_rpc_v1":
            raise ReadOnlyRpcError("INVALID_RPC_RESPONSE", "owner 返回了无效的 RPC envelope")
        if not response.get("ok"):
            error = response.get("error")
            if not isinstance(error, dict):
                raise ReadOnlyRpcError(
                    "INVALID_RPC_RESPONSE",
                    "owner 返回了无效的错误 envelope",
                    owner_request_id=response.get("request_id"),
                )
            raise ReadOnlyRpcError(
                str(error.get("code") or "INTERNAL_ERROR"),
                _safe_rpc_message(
                    str(error.get("code") or "INTERNAL_ERROR"),
                    error.get("message"),
                ),
                retryable=bool(error.get("retryable")),
                details=(
                    _sanitize_detail(error.get("details"))
                    if isinstance(error.get("details"), dict)
                    else {}
                ),
                owner_request_id=response.get("request_id"),
            )
        if deadline is not None and time.monotonic() > deadline:
            raise ReadOnlyRpcError(
                "REQUEST_TIMEOUT",
                "Web UI request exceeded its cumulative 30 second owner budget",
                retryable=True,
                details={"timeout_seconds": REQUEST_DEADLINE_SECONDS},
            )
        return response.get("data")

    @staticmethod
    def _params(**values: Any) -> dict[str, Any]:
        return {key: value for key, value in values.items() if value is not None}

    def capabilities(self, **filters: Any) -> dict[str, Any]:
        return self._call("catalog.capabilities.list", self._params(**filters))

    def environment(self) -> dict[str, Any]:
        return self._call("catalog.environment.get", {"probe": False})

    def probe_environment(self) -> dict[str, Any]:
        return self._call("catalog.environment.get", {"probe": True})

    def sources(self, **filters: Any) -> dict[str, Any]:
        return self._call("sources.list", self._params(**filters))

    def get_source(self, ref: str) -> dict[str, Any]:
        return self._call("sources.get", {"ref": ref})

    def studies(self, **filters: Any) -> dict[str, Any]:
        return self._call("studies.list", self._params(**filters))

    def get_study(self, study_id: str, revision: int | None = None) -> dict[str, Any]:
        return self._call("studies.get", self._params(study_id=study_id, revision=revision))

    def study_history(
        self, study_id: str, *, limit: int = 50, cursor: str | None = None
    ) -> dict[str, Any]:
        return self._call(
            "studies.history",
            self._params(study_id=study_id, limit=limit, cursor=cursor),
        )

    def feature_sets(self, **filters: Any) -> dict[str, Any]:
        return self._call("feature_sets.list", self._params(**filters))

    def get_feature_set(self, ref: str) -> dict[str, Any]:
        return self._call("feature_sets.get", {"ref": ref})

    def runs(self, **filters: Any) -> dict[str, Any]:
        return self._call("runs.list", self._params(**filters))

    def get_run(self, run_id: str) -> dict[str, Any]:
        return self._call("runs.get", {"run_id": run_id})

    def features(self, **filters: Any) -> dict[str, Any]:
        params: dict[str, Any] = {
            "filters": {
                key: value
                for key, value in filters.items()
                if key in {"q", "kind", "step", "status"} and value is not None
            },
            "limit": filters.get("limit", 50),
        }
        if filters.get("cursor") is not None:
            params["cursor"] = filters["cursor"]
        return self._call("features.list", params)

    def get_feature(self, ref: str) -> dict[str, Any]:
        return self._call("features.get", {"ref": ref})

    def reviews(
        self,
        study_id: str,
        *,
        run_id: str | None = None,
        result_ref: str | None = None,
        limit: int = 50,
        cursor: str | None = None,
    ) -> dict[str, Any]:
        return self._call(
            "reviews.list",
            self._params(
                study_id=study_id,
                run_id=run_id,
                result_ref=result_ref,
                limit=limit,
                cursor=cursor,
            ),
        )

    def coverage(
        self,
        study_id: str,
        *,
        revision: int | None = None,
        source_refs: list[str] | None = None,
        scope: dict[str, Any] | None = None,
        feature_set_ref: str | None = None,
        item_ids: list[str] | None = None,
        verify: bool = False,
    ) -> dict[str, Any]:
        return self._call(
            "studies.coverage",
            self._params(
                study_id=study_id,
                revision=revision,
                source_refs=source_refs,
                scope=scope,
                feature_set_ref=feature_set_ref,
                item_ids=item_ids,
                verify=verify,
            ),
        )

    def results(
        self,
        *,
        filters: dict[str, Any] | None = None,
        limit: int = 50,
        cursor: str | None = None,
        verify: bool = False,
    ) -> dict[str, Any]:
        return self._call(
            "results.list",
            self._params(
                filters=filters or {},
                limit=limit,
                cursor=cursor,
                verify=verify,
            ),
        )

    def preview_results(
        self,
        result_refs: list[str],
        *,
        columns: list[str] | None = None,
        scope: dict[str, Any] | None = None,
        limit: int = 100,
        cursor: str | None = None,
    ) -> dict[str, Any]:
        return self._call(
            "results.read",
            self._params(
                result_refs=result_refs,
                columns=columns,
                scope=scope,
                limit=limit,
                cursor=cursor,
            ),
        )

    def result_lineage(
        self,
        result_id: str,
        study_id: str,
        *,
        limit: int = 50,
        cursor: str | None = None,
    ) -> dict[str, Any]:
        return self._call(
            "results.lineage",
            self._params(
                result_id=result_id,
                study_id=study_id,
                limit=limit,
                cursor=cursor,
            ),
        )

    def _scheduler_call(self, method: str, params: dict[str, Any]) -> dict[str, Any]:
        try:
            return self._call(method, params)
        except ReadOnlyRpcError as exc:
            if (
                exc.code == "INVALID_REQUEST"
                and "method is not in the RPC allowlist" in str(exc)
            ):
                raise ReadOnlyRpcError(
                    "SCHEDULER_UNSUPPORTED",
                    "当前 owner 尚未提供 Scheduler 查询",
                    retryable=False,
                    details={"method": method, "owner_code": exc.code},
                    owner_request_id=exc.owner_request_id,
                ) from exc
            raise

    def scheduler_summary(self) -> dict[str, Any]:
        return self._scheduler_call("scheduler.summary", {})

    def scheduler_tasks(self, **filters: Any) -> dict[str, Any]:
        return self._scheduler_call("scheduler.tasks.list", self._params(**filters))

    def scheduler_task(self, run_id: str) -> dict[str, Any]:
        return self._scheduler_call("scheduler.tasks.get", {"run_id": run_id})

    def scheduler_stages(
        self,
        run_id: str,
        *,
        limit: int = 50,
        cursor: str | None = None,
    ) -> dict[str, Any]:
        return self._scheduler_call(
            "scheduler.tasks.stages",
            self._params(run_id=run_id, limit=limit, cursor=cursor),
        )

    def scheduler_refs(
        self,
        run_id: str,
        *,
        section: str,
        limit: int = 50,
        cursor: str | None = None,
    ) -> dict[str, Any]:
        return self._scheduler_call(
            "scheduler.tasks.refs",
            self._params(
                run_id=run_id,
                section=section,
                limit=limit,
                cursor=cursor,
            ),
        )


__all__ = [
    "REQUEST_DEADLINE_SECONDS",
    "ReadOnlyRpcError",
    "ResearchReader",
    "RpcResearchReader",
    "bounded_request_deadline",
]
