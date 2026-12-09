"""Bounded, owner-side discovery projections for the Research Web UI.

This module deliberately exposes metadata and lineage only. It never opens a
DataSource, a result Parquet file, or a second Registry connection. Persistent
entity pages are filtered and keyset-paginated inside DuckDB; fixed built-in
catalogs are projected from the same constants used by validation and execution.
"""

from __future__ import annotations

import base64
import hashlib
import hmac
import json
import secrets
import subprocess
import sys
import threading
import time
from collections.abc import Mapping, Sequence
from datetime import UTC, datetime
from typing import Any

import duckdb

from quantsage_discovery.core.registry import Registry, utc_now
from quantsage_discovery.core.utils import canonical_json

from . import business_windows, l2_primitives, statistical_backends, statistical_windows
from .errors import ResearchValidationError, UnknownReferenceError
from .repository import ResearchRepository

DEFAULT_PAGE_SIZE = 50
MAX_PAGE_SIZE = 100
MAX_QUERY_TEXT = 128
ENVIRONMENT_PROBE_SECONDS = 5.0

_CURSOR_SIGNING_KEY = secrets.token_bytes(32)
_CAPABILITY_CATEGORIES = {"template", "metric", "provider", "horizon"}
_CAPABILITY_STATUSES = {
    "available", "ready", "pending_semantics", "unavailable", "unknown", "retired",
}
_STUDY_STATUSES = {"active", "paused", "closed"}
_FEATURE_SET_STATUSES = {"draft", "frozen"}


def _text(value: Any, field: str, *, maximum: int | None = None) -> str:
    if not isinstance(value, str) or not value or value != value.strip():
        raise ResearchValidationError(f"{field} must be a non-empty string without whitespace padding")
    if maximum is not None and len(value) > maximum:
        raise ResearchValidationError(f"{field} must contain at most {maximum} characters")
    return value


def _optional_text(value: Any, field: str, *, maximum: int | None = None) -> str | None:
    if value is None:
        return None
    return _text(value, field, maximum=maximum)


def _query_text(value: Any) -> str | None:
    text = _optional_text(value, "q", maximum=MAX_QUERY_TEXT)
    return text.casefold() if text is not None else None


def _limit(value: Any) -> int:
    if type(value) is not int or not 1 <= value <= MAX_PAGE_SIZE:
        raise ResearchValidationError(
            f"limit must be an integer from 1 through {MAX_PAGE_SIZE}"
        )
    return value


def _status(value: Any, allowed: set[str], field: str = "status") -> str | None:
    text = _optional_text(value, field, maximum=64)
    if text is not None and text not in allowed:
        raise ResearchValidationError(f"{field} must be one of: {', '.join(sorted(allowed))}")
    return text


def _aware_timestamp(value: Any, field: str) -> str:
    text = _text(value, field)
    try:
        parsed = datetime.fromisoformat(text)
    except ValueError as exc:
        raise ResearchValidationError(f"{field} must be a timezone-aware ISO timestamp") from exc
    if parsed.tzinfo is None or parsed.utcoffset() is None:
        raise ResearchValidationError(f"{field} must include a timezone offset")
    return parsed.astimezone(UTC).isoformat(timespec="microseconds")


def _hash(value: Any) -> str:
    return "sha256:" + hashlib.sha256(canonical_json(value).encode("utf-8")).hexdigest()


def _signature(entity: str, filters: Mapping[str, Any], sort: Sequence[str]) -> str:
    material = {
        "entity": entity,
        "filters": dict(filters),
        "sort": list(sort),
        "schema_version": "research_discovery_cursor_v1",
    }
    return hashlib.sha256(canonical_json(material).encode("utf-8")).hexdigest()


def _encode_cursor(signature: str, after: Sequence[Any]) -> str:
    body = canonical_json({"query": signature, "after": list(after)}).encode("utf-8")
    mac = hmac.new(_CURSOR_SIGNING_KEY, body, hashlib.sha256).digest()
    token = canonical_json({
        "body": base64.urlsafe_b64encode(body).decode("ascii").rstrip("="),
        "mac": base64.urlsafe_b64encode(mac).decode("ascii").rstrip("="),
    }).encode("utf-8")
    return base64.urlsafe_b64encode(token).decode("ascii").rstrip("=")


def _decode_cursor(cursor: str | None, signature: str) -> list[Any] | None:
    if cursor is None:
        return None
    if not isinstance(cursor, str) or not cursor or len(cursor) > 4096:
        raise ResearchValidationError("cursor must be a bounded non-empty opaque string")
    try:
        token = json.loads(base64.urlsafe_b64decode(
            cursor.encode("ascii") + b"=" * (-len(cursor) % 4)
        ))
        if not isinstance(token, dict) or set(token) != {"body", "mac"}:
            raise ValueError
        body = base64.urlsafe_b64decode(
            str(token["body"]).encode("ascii") + b"=" * (-len(str(token["body"])) % 4)
        )
        supplied_mac = base64.urlsafe_b64decode(
            str(token["mac"]).encode("ascii") + b"=" * (-len(str(token["mac"])) % 4)
        )
        expected_mac = hmac.new(_CURSOR_SIGNING_KEY, body, hashlib.sha256).digest()
        if not hmac.compare_digest(supplied_mac, expected_mac):
            raise ValueError
        payload = json.loads(body)
    except (ValueError, TypeError, UnicodeDecodeError, json.JSONDecodeError) as exc:
        raise ResearchValidationError("cursor is malformed or its signature is invalid") from exc
    if not isinstance(payload, dict) or set(payload) != {"query", "after"}:
        raise ResearchValidationError("cursor payload is invalid")
    if payload["query"] != signature:
        raise ResearchValidationError("cursor does not match this query")
    if not isinstance(payload["after"], list):
        raise ResearchValidationError("cursor key is invalid")
    return payload["after"]


def _page(schema_version: str, items: list[dict[str, Any]], *, truncated: bool,
          signature: str, after: Sequence[Any] | None) -> dict[str, Any]:
    return {
        "schema_version": schema_version,
        "items": items,
        "next_cursor": _encode_cursor(signature, after) if truncated and after else None,
        "truncated": truncated,
        "queried_at": utc_now(),
    }


def _fetchall(connection: duckdb.DuckDBPyConnection, sql: str,
              params: Sequence[Any] = ()) -> list[dict[str, Any]]:
    cursor = connection.execute(sql, params)
    columns = [item[0] for item in cursor.description]
    return [dict(zip(columns, row, strict=True)) for row in cursor.fetchall()]


def _fetchone(connection: duckdb.DuckDBPyConnection, sql: str,
              params: Sequence[Any] = ()) -> dict[str, Any] | None:
    rows = _fetchall(connection, sql, params)
    return rows[0] if rows else None


def _json_document(row: Mapping[str, Any]) -> dict[str, Any]:
    try:
        document = json.loads(row["document_json"])
    except (KeyError, TypeError, json.JSONDecodeError) as exc:
        raise ResearchValidationError("registered metadata is not valid JSON") from exc
    if not isinstance(document, dict):
        raise ResearchValidationError("registered metadata must be a JSON object")
    return document


class _EnvironmentState:
    """Process-local evidence from explicit, bounded backend probes."""

    def __init__(self) -> None:
        self._lock = threading.RLock()
        self._backends: dict[str, dict[str, Any]] = {
            "python_descriptive": self._unknown("python_descriptive", "python"),
            "python_catch22": self._unknown("python_catch22", "python"),
            "r_tsfeatures": self._unknown("r_tsfeatures", "r_subprocess"),
        }
        self.probe_generation = 0

    @staticmethod
    def _unknown(backend_id: str, kind: str) -> dict[str, Any]:
        return {
            "backend_id": backend_id,
            "kind": kind,
            "status": "unknown",
            "version": None,
            "checked_at": None,
            "reason": "environment_not_checked",
        }

    def snapshot(self, *, probe: bool) -> dict[str, Any]:
        if probe:
            self.probe()
        with self._lock:
            items = [dict(item) for item in self._backends.values()]
            checked = [item["checked_at"] for item in items if item["checked_at"]]
        return {
            "schema_version": "catalog_environment_v1",
            "items": items,
            "checked_at": max(checked) if checked else None,
            "probe": probe,
            "probe_timeout_seconds": ENVIRONMENT_PROBE_SECONDS,
            "queried_at": utc_now(),
        }

    def status(self, backend_id: str) -> dict[str, Any]:
        with self._lock:
            return dict(self._backends.get(
                backend_id, self._unknown(backend_id, "unknown")
            ))

    def probe(self) -> None:
        deadline = time.monotonic() + ENVIRONMENT_PROBE_SECONDS
        results = {
            "python_descriptive": {
                "backend_id": "python_descriptive",
                "kind": "python",
                "status": "available",
                "version": f"python-{sys.version_info.major}.{sys.version_info.minor}",
                "checked_at": utc_now(),
                "reason": None,
            },
            "python_catch22": self._probe_python_catch22(deadline),
            "r_tsfeatures": self._probe_r(deadline),
        }
        with self._lock:
            self._backends.update(results)
            self.probe_generation += 1

    @staticmethod
    def _remaining(deadline: float) -> float:
        remaining = deadline - time.monotonic()
        if remaining <= 0:
            return 0.0
        return remaining

    def _probe_python_catch22(self, deadline: float) -> dict[str, Any]:
        timeout = self._remaining(deadline)
        if timeout <= 0:
            return self._timeout("python_catch22", "python")
        try:
            completed = subprocess.run(
                [
                    sys.executable,
                    "-c",
                    (
                        "import importlib.metadata as m;"
                        "print(m.version('pycatch22'))"
                    ),
                ],
                text=True,
                capture_output=True,
                check=False,
                timeout=timeout,
            )
        except subprocess.TimeoutExpired:
            return self._timeout("python_catch22", "python")
        except OSError as exc:
            return self._unavailable(
                "python_catch22", "python", f"probe_start_failed: {type(exc).__name__}"
            )
        version = completed.stdout.strip()
        if completed.returncode != 0:
            return self._unavailable(
                "python_catch22", "python", "pycatch22 package is not importable"
            )
        if version != statistical_backends.CATCH22_VERSION:
            return self._unavailable(
                "python_catch22",
                "python",
                f"expected {statistical_backends.CATCH22_VERSION}, found {version or 'unknown'}",
            )
        return {
            "backend_id": "python_catch22",
            "kind": "python",
            "status": "available",
            "version": version,
            "checked_at": utc_now(),
            "reason": None,
        }

    def _probe_r(self, deadline: float) -> dict[str, Any]:
        timeout = self._remaining(deadline)
        if timeout <= 0:
            return self._timeout("r_tsfeatures", "r_subprocess")
        try:
            rscript = statistical_backends.rscript_path()
        except statistical_backends.BackendUnavailableError as exc:
            return self._unavailable("r_tsfeatures", "r_subprocess", str(exc))
        try:
            completed = subprocess.run(
                [
                    str(rscript),
                    "--vanilla",
                    "-e",
                    (
                        "cat(as.character(getRversion()));cat('\\n');"
                        "cat(as.character(packageVersion('tsfeatures')))"
                    ),
                ],
                text=True,
                capture_output=True,
                check=False,
                timeout=timeout,
            )
        except subprocess.TimeoutExpired:
            return self._timeout("r_tsfeatures", "r_subprocess")
        except OSError as exc:
            return self._unavailable(
                "r_tsfeatures", "r_subprocess", f"probe_start_failed: {type(exc).__name__}"
            )
        lines = [line.strip() for line in completed.stdout.splitlines() if line.strip()]
        if completed.returncode != 0 or len(lines) < 2:
            return self._unavailable(
                "r_tsfeatures", "r_subprocess", "pinned R/tsfeatures backend is not runnable"
            )
        r_version, package_version = lines[-2:]
        if (statistical_backends.R_VERSION not in r_version
                or package_version != statistical_backends.TSFEATURES_VERSION):
            return self._unavailable(
                "r_tsfeatures",
                "r_subprocess",
                (
                    f"expected R {statistical_backends.R_VERSION} / tsfeatures "
                    f"{statistical_backends.TSFEATURES_VERSION}; found {r_version} / "
                    f"{package_version}"
                ),
            )
        return {
            "backend_id": "r_tsfeatures",
            "kind": "r_subprocess",
            "status": "available",
            "version": (
                f"R {r_version}; tsfeatures {package_version}"
            ),
            "checked_at": utc_now(),
            "reason": None,
        }

    @staticmethod
    def _timeout(backend_id: str, kind: str) -> dict[str, Any]:
        return {
            "backend_id": backend_id,
            "kind": kind,
            "status": "unknown",
            "version": None,
            "checked_at": utc_now(),
            "reason": "PROBE_TIMEOUT",
        }

    @staticmethod
    def _unavailable(backend_id: str, kind: str, reason: str) -> dict[str, Any]:
        return {
            "backend_id": backend_id,
            "kind": kind,
            "status": "unavailable",
            "version": None,
            "checked_at": utc_now(),
            "reason": reason,
        }


class ResearchDiscovery:
    """Read-only projection layer used by the owner RPC surface."""

    def __init__(self, registry: Registry, repository: ResearchRepository):
        self._registry = registry
        self._repository = repository
        self._environment = _EnvironmentState()

    def _call(self, operation):
        return self._registry._call(operation)

    def capabilities(self, *, category: str | None = None, kind: str | None = None,
                     q: str | None = None, status: str | None = None,
                     origin: str | None = None, limit: int = DEFAULT_PAGE_SIZE,
                     cursor: str | None = None) -> dict[str, Any]:
        category = _optional_text(category, "category", maximum=32)
        if category is not None and category not in _CAPABILITY_CATEGORIES:
            raise ResearchValidationError(
                "category must be template, metric, provider, or horizon"
            )
        kind = _optional_text(kind, "kind", maximum=64)
        status = _status(status, _CAPABILITY_STATUSES)
        origin = _optional_text(origin, "origin", maximum=32)
        if origin is not None and origin not in {"builtin", "registered"}:
            raise ResearchValidationError("origin must be builtin or registered")
        q_value = _query_text(q)
        limit = _limit(limit)
        filters = {
            "category": category,
            "kind": kind,
            "q": q_value,
            "status": status,
            "origin": origin,
        }
        signature = _signature(
            "capability", filters, ("category", "id", "version"),
        )
        after = _decode_cursor(cursor, signature)
        if after is not None and (
            len(after) != 3 or any(not isinstance(item, str) for item in after)
        ):
            raise ResearchValidationError("cursor key is invalid")

        builtins = self._builtin_capabilities(category=category)
        self._annotate_registration(builtins)
        self._annotate_backend(builtins)
        builtins = [
            item for item in builtins
            if self._capability_matches(
                item, kind=kind, q=q_value, status=status, origin=origin,
                requested_origin="builtin",
            )
        ]
        builtins.sort(key=_capability_key)

        builtin_candidates = [
            item for item in builtins
            if after is None or _capability_key(item) > tuple(after)
        ][:limit + 1]

        registered_rows: list[dict[str, Any]] = []
        if origin != "builtin" and category != "horizon":
            registered_rows = self._registered_capability_rows(
                category=category, kind=kind, q=q_value, status=status,
                after=after, limit=limit + 1,
            )
        registered_items = [
            self._registered_capability_item(row) for row in registered_rows
        ]

        combined: dict[tuple[str, str, str], dict[str, Any]] = {
            _capability_identity(item): item for item in builtin_candidates
        }
        if origin is None:
            for item in registered_items:
                combined.setdefault(_capability_identity(item), item)
        else:
            for item in registered_items:
                combined[_capability_identity(item)] = item
        ordered = sorted(combined.values(), key=_capability_key)
        truncated = len(ordered) > limit
        selected = ordered[:limit]
        next_after = None
        if truncated and selected:
            cap = selected[-1]
            next_after = [cap["category"], cap["_id"], cap["_version"]]
        return _page(
            "capability_page_v1",
            [_public_capability(item) for item in selected],
            truncated=truncated,
            signature=signature,
            after=next_after,
        )

    def environment(self, *, probe: bool = False) -> dict[str, Any]:
        if type(probe) is not bool:
            raise ResearchValidationError("probe must be a boolean")
        return self._environment.snapshot(probe=probe)

    def list_sources(self, *, q: str | None = None, source_id: str | None = None,
                     limit: int = DEFAULT_PAGE_SIZE,
                     cursor: str | None = None) -> dict[str, Any]:
        q_value = _query_text(q)
        source_id = _optional_text(source_id, "source_id", maximum=128)
        limit = _limit(limit)
        filters = {"q": q_value, "source_id": source_id}
        signature = _signature("sources", filters, ("source_id", "version"))
        after = _decode_cursor(cursor, signature)
        if after is not None and (
            len(after) != 2 or not isinstance(after[0], str)
            or type(after[1]) is not int or after[1] < 1
        ):
            raise ResearchValidationError("cursor key is invalid")

        clauses: list[str] = []
        params: list[Any] = []
        if source_id is not None:
            clauses.append("source_id=?")
            params.append(source_id)
        if q_value is not None:
            clauses.append(
                "(position(lower(?) in lower(source_id))>0 OR "
                "position(lower(?) in lower(coalesce(json_extract_string(document_json, "
                "'$.name'), '')))>0)"
            )
            params.extend([q_value, q_value])
        if after is not None:
            clauses.append("(source_id>? OR (source_id=? AND version>?))")
            params.extend([after[0], after[0], after[1]])
        where = " WHERE " + " AND ".join(clauses) if clauses else ""

        def select(connection: duckdb.DuckDBPyConnection) -> list[dict[str, Any]]:
            return _fetchall(
                connection,
                "SELECT source_id,version,document_json FROM data_sources"
                + where + " ORDER BY source_id,version LIMIT ?",
                [*params, limit + 1],
            )

        rows = self._call(select)
        truncated = len(rows) > limit
        rows = rows[:limit]
        items = []
        for row in rows:
            document = _json_document(row)
            partitions = document.get("coverage", {}).get("partitions", [])
            days = sorted({
                item["trade_date"] for item in partitions
                if isinstance(item, dict) and isinstance(item.get("trade_date"), str)
            })
            ref = f"{row['source_id']}@{row['version']}"
            items.append({
                "source_ref": ref,
                "source_id": row["source_id"],
                "version": int(row["version"]),
                "name": document.get("name") or ref,
                "format": document.get("format"),
                "instruments": document.get("instruments", []),
                "coverage": {
                    "partitioning": document.get("coverage", {}).get("partitioning"),
                    "partition_count": len(partitions),
                    "trade_date_start": days[0] if days else None,
                    "trade_date_end": days[-1] if days else None,
                },
                "availability_mode": document.get("availability_mode"),
                "time_rules": document.get("time_rules"),
                "schema_ref": document.get("schema_ref"),
                "calendar_ref": document.get("calendar_ref"),
                "session_policy_ref": document.get("session_policy_ref"),
                "split_policy_ref": document.get("access_policy_ref"),
                "market_metadata_ref": document.get("market_metadata_ref"),
                "gap_manifest_ref": document.get("gap_manifest_ref"),
                "quality_ref": document.get("quality_ref"),
                "content_hash": document.get("content_hash"),
                "quality_limitations": {
                    "quality_summary_registered": "quality_ref" in document,
                    "gap_manifest_registered": "gap_manifest_ref" in document,
                    "availability_unknown": document.get("availability_mode") == "research_only",
                },
            })
        next_after = (
            [rows[-1]["source_id"], int(rows[-1]["version"])]
            if truncated and rows else None
        )
        return _page(
            "source_page_v1", items, truncated=truncated, signature=signature,
            after=next_after,
        )

    def list_studies(self, *, q: str | None = None, status: str | None = None,
                     source_ref: str | None = None, limit: int = DEFAULT_PAGE_SIZE,
                     cursor: str | None = None) -> dict[str, Any]:
        q_value = _query_text(q)
        status = _status(status, _STUDY_STATUSES)
        source_ref = _optional_text(source_ref, "source_ref", maximum=256)
        limit = _limit(limit)
        filters = {"q": q_value, "status": status, "source_ref": source_ref}
        signature = _signature("studies", filters, ("study_id", "revision"))
        after = _decode_cursor(cursor, signature)
        if after is not None and (
            len(after) != 1 or not isinstance(after[0], str)
        ):
            raise ResearchValidationError("cursor key is invalid")

        clauses: list[str] = []
        params: list[Any] = []
        if status is not None:
            clauses.append("s.status=?")
            params.append(status)
        if q_value is not None:
            clauses.append(
                "(position(lower(?) in lower(s.study_id))>0 OR "
                "position(lower(?) in lower(coalesce(json_extract_string(r.document_json, "
                "'$.name'), '')))>0)"
            )
            params.extend([q_value, q_value])
        if source_ref is not None:
            clauses.append(
                "json_contains(json_extract(r.document_json, '$.source_refs'), to_json(?))"
            )
            params.append(source_ref)
        if after is not None:
            clauses.append("s.study_id>?")
            params.append(after[0])
        where = " WHERE " + " AND ".join(clauses) if clauses else ""

        def select(connection: duckdb.DuckDBPyConnection) -> list[dict[str, Any]]:
            return _fetchall(
                connection,
                "SELECT s.study_id,s.current_revision,s.status,r.document_json,r.reason,"
                "r.created_at AS revision_created_at,s.updated_at "
                "FROM studies s JOIN study_revisions r ON r.study_id=s.study_id "
                "AND r.revision=s.current_revision" + where +
                " ORDER BY s.study_id LIMIT ?",
                [*params, limit + 1],
            )

        rows = self._call(select)
        truncated = len(rows) > limit
        rows = rows[:limit]
        items = []
        for row in rows:
            document = _json_document(row)
            items.append({
                "study_id": row["study_id"],
                "name": document.get("name"),
                "objective": document.get("objective"),
                "status": row["status"],
                "revision": int(row["current_revision"]),
                "source_refs": document.get("source_refs", []),
                "feature_set_refs": document.get("feature_set_refs", []),
                "default_feature_set_ref": document.get("default_feature_set_ref"),
                "created_at": document.get("created_at"),
                "updated_at": row.get("updated_at"),
                "revision_created_at": row.get("revision_created_at"),
                "tags": document.get("tags", []),
            })
        next_after = [rows[-1]["study_id"]] if truncated and rows else None
        return _page(
            "study_page_v1", items, truncated=truncated, signature=signature,
            after=next_after,
        )

    def study_history(self, *, study_id: str, limit: int = DEFAULT_PAGE_SIZE,
                      cursor: str | None = None) -> dict[str, Any]:
        study_id = _text(study_id, "study_id")
        limit = _limit(limit)
        if self._repository.get_study(study_id) is None:
            raise UnknownReferenceError(
                f"unknown Study: {study_id}", details={"study_id": study_id}
            )
        filters = {"study_id": study_id}
        signature = _signature("study_history", filters, ("revision",))
        after = _decode_cursor(cursor, signature)
        if after is not None and (
            len(after) != 1 or type(after[0]) is not int or after[0] < 1
        ):
            raise ResearchValidationError("cursor key is invalid")
        clauses = ["study_id=?"]
        params: list[Any] = [study_id]
        if after is not None:
            clauses.append("revision<?")
            params.append(after[0])

        def select(connection: duckdb.DuckDBPyConnection) -> list[dict[str, Any]]:
            return _fetchall(
                connection,
                "SELECT revision,document_json,actor_json,reason,created_at "
                "FROM study_revisions WHERE " + " AND ".join(clauses) +
                " ORDER BY revision DESC LIMIT ?",
                [*params, limit + 1],
            )

        rows = self._call(select)
        truncated = len(rows) > limit
        rows = rows[:limit]
        items = [{
            "revision": int(row["revision"]),
            "document": _json_document(row),
            "actor": json.loads(row["actor_json"]),
            "reason": row["reason"],
            "created_at": row["created_at"],
        } for row in rows]
        return _page(
            "study_history_page_v1", items, truncated=truncated, signature=signature,
            after=[int(rows[-1]["revision"])] if truncated and rows else None,
        )

    def list_feature_sets(self, *, q: str | None = None, study_id: str | None = None,
                          feature_set_id: str | None = None, status: str | None = None,
                          limit: int = DEFAULT_PAGE_SIZE,
                          cursor: str | None = None) -> dict[str, Any]:
        q_value = _query_text(q)
        study_id = _optional_text(study_id, "study_id", maximum=128)
        feature_set_id = _optional_text(feature_set_id, "feature_set_id", maximum=128)
        status = _status(status, _FEATURE_SET_STATUSES)
        limit = _limit(limit)
        if study_id is not None and self._repository.get_study(study_id) is None:
            raise UnknownReferenceError(
                f"unknown Study: {study_id}", details={"study_id": study_id}
            )
        filters = {
            "q": q_value,
            "study_id": study_id,
            "feature_set_id": feature_set_id,
            "status": status,
        }
        signature = _signature(
            "feature_sets", filters, ("feature_set_id", "version")
        )
        after = _decode_cursor(cursor, signature)
        if after is not None and (
            len(after) != 2 or not isinstance(after[0], str)
            or type(after[1]) is not int or after[1] < 1
        ):
            raise ResearchValidationError("cursor key is invalid")

        clauses: list[str] = []
        params: list[Any] = []
        if feature_set_id is not None:
            clauses.append("f.set_id=?")
            params.append(feature_set_id)
        if status is not None:
            clauses.append("f.state=?")
            params.append(status)
        if q_value is not None:
            clauses.append(
                "(position(lower(?) in lower(f.set_id))>0 OR "
                "position(lower(?) in lower(coalesce(json_extract_string(f.document_json, "
                "'$.name'), '')))>0)"
            )
            params.extend([q_value, q_value])
        if study_id is not None:
            clauses.append(
                "EXISTS (SELECT 1 FROM studies s JOIN study_revisions sr "
                "ON sr.study_id=s.study_id AND sr.revision=s.current_revision "
                "WHERE s.study_id=? AND json_contains(json_extract(sr.document_json, "
                "'$.feature_set_refs'), to_json(f.set_id || '@' || CAST(f.version AS VARCHAR))))"
            )
            params.append(study_id)
        if after is not None:
            clauses.append("(f.set_id>? OR (f.set_id=? AND f.version>?))")
            params.extend([after[0], after[0], after[1]])
        where = " WHERE " + " AND ".join(clauses) if clauses else ""

        def select(connection: duckdb.DuckDBPyConnection) -> list[dict[str, Any]]:
            return _fetchall(
                connection,
                "SELECT f.set_id,f.version,f.state,f.draft_revision,f.config_hash,"
                "f.document_json,f.created_at,f.updated_at FROM feature_sets f" + where +
                " ORDER BY f.set_id,f.version LIMIT ?",
                [*params, limit + 1],
            )

        rows = self._call(select)
        truncated = len(rows) > limit
        rows = rows[:limit]
        items = []
        for row in rows:
            document = _json_document(row)
            resolved = document.get("resolved_items")
            if row["state"] != "frozen" or not isinstance(resolved, list):
                resolved_output_count = None
            else:
                resolved_output_count = sum(
                    len(item.get("outputs", []))
                    for item in resolved if isinstance(item, dict)
                )
            items.append({
                "feature_set_ref": f"{row['set_id']}@{row['version']}",
                "feature_set_id": row["set_id"],
                "version": int(row["version"]),
                "name": document.get("name"),
                "status": row["state"],
                "parent_ref": document.get("parent_ref"),
                "draft_revision": int(row["draft_revision"]),
                "item_count": len(document.get("items", [])),
                "resolved_output_count": resolved_output_count,
                "config_hash": row["config_hash"],
                "created_at": row["created_at"],
                "updated_at": row["updated_at"],
            })
        next_after = (
            [rows[-1]["set_id"], int(rows[-1]["version"])]
            if truncated and rows else None
        )
        return _page(
            "feature_set_page_v1", items, truncated=truncated, signature=signature,
            after=next_after,
        )

    def list_runs(self, *, study_id: str | None = None,
                  feature_set_ref: str | None = None, status: str | None = None,
                  source_ref: str | None = None, instrument_id: str | None = None,
                  start: str | None = None, end: str | None = None,
                  limit: int = DEFAULT_PAGE_SIZE,
                  cursor: str | None = None) -> dict[str, Any]:
        study_id = _optional_text(study_id, "study_id", maximum=128)
        feature_set_ref = _optional_text(feature_set_ref, "feature_set_ref", maximum=256)
        status = _optional_text(status, "status", maximum=64)
        source_ref = _optional_text(source_ref, "source_ref", maximum=256)
        instrument_id = _optional_text(instrument_id, "instrument_id", maximum=128)
        start = None if start is None else _aware_timestamp(start, "start")
        end = None if end is None else _aware_timestamp(end, "end")
        if (start is None) != (end is None):
            raise ResearchValidationError("start and end must be supplied together")
        if start is not None and start >= end:
            raise ResearchValidationError("start must be earlier than end")
        limit = _limit(limit)
        filters = {
            "study_id": study_id,
            "feature_set_ref": feature_set_ref,
            "status": status,
            "source_ref": source_ref,
            "instrument_id": instrument_id,
            "start": start,
            "end": end,
        }
        signature = _signature("runs", filters, ("run_id",))
        after = _decode_cursor(cursor, signature)
        if after is not None and (
            len(after) != 1 or not isinstance(after[0], str)
        ):
            raise ResearchValidationError("cursor key is invalid")

        clauses = ["research_study_id IS NOT NULL"]
        params: list[Any] = []
        if study_id is not None:
            clauses.append("research_study_id=?")
            params.append(study_id)
        if status is not None:
            clauses.append("status=?")
            params.append(status)
        if feature_set_ref is not None:
            clauses.append(
                "json_extract_string(research_plan_json, '$.feature_set_ref')=?"
            )
            params.append(feature_set_ref)
        if source_ref is not None:
            clauses.append(
                "json_contains(json_extract(research_plan_json, '$.source_refs'), to_json(?))"
            )
            params.append(source_ref)
        if instrument_id is not None:
            clauses.append(
                "json_contains(json_extract(research_plan_json, '$.scope.instruments'), "
                "to_json(?))"
            )
            params.append(instrument_id)
        if start is not None:
            clauses.append(
                "json_extract_string(research_plan_json, '$.scope.end')>? AND "
                "json_extract_string(research_plan_json, '$.scope.start')<?"
            )
            params.extend([start, end])
        if after is not None:
            clauses.append("run_id>?")
            params.append(after[0])

        def select(connection: duckdb.DuckDBPyConnection) -> list[dict[str, Any]]:
            return _fetchall(
                connection,
                "SELECT run_id,research_study_id,status,plan_hash,config_hash,"
                "created_at,updated_at,research_request_json,research_plan_json "
                "FROM runs WHERE " + " AND ".join(clauses) +
                " ORDER BY run_id LIMIT ?",
                [*params, limit + 1],
            )

        rows = self._call(select)
        truncated = len(rows) > limit
        rows = rows[:limit]
        items = []
        for row in rows:
            plan = _loads_object(row.get("research_plan_json"), "research plan")
            request = _loads_object(row.get("research_request_json"), "research request")
            items.append({
                "run_id": row["run_id"],
                "study_id": row["research_study_id"],
                "study_revision": request.get("study_revision"),
                "feature_set_ref": plan.get("feature_set_ref"),
                "status": row["status"],
                "source_refs": plan.get("source_refs", []),
                "scope": plan.get("scope"),
                "split_ref": _split_view(plan),
                "selected_item_ids": plan.get("selected_item_ids", []),
                "plan_hash": row.get("plan_hash"),
                "config_hash": row.get("config_hash"),
                "created_at": row["created_at"],
                "updated_at": row["updated_at"],
            })
        return _page(
            "run_page_v1", items, truncated=truncated, signature=signature,
            after=[rows[-1]["run_id"]] if truncated and rows else None,
        )

    def result_lineage(self, *, result_id: str, study_id: str,
                       limit: int = DEFAULT_PAGE_SIZE,
                       cursor: str | None = None) -> dict[str, Any]:
        result_id = _text(result_id, "result_id")
        study_id = _text(study_id, "study_id")
        limit = _limit(limit)
        if self._repository.get_study(study_id) is None:
            raise UnknownReferenceError(
                f"unknown Study: {study_id}", details={"study_id": study_id}
            )
        filters = {"result_id": result_id, "study_id": study_id}
        signature = _signature("result_lineage", filters, ("link_id",))
        after = _decode_cursor(cursor, signature)
        if after is not None and (
            len(after) != 1 or type(after[0]) is not int or after[0] < 1
        ):
            raise ResearchValidationError("cursor key is invalid")

        def select_result(connection: duckdb.DuckDBPyConnection) -> dict[str, Any] | None:
            return _fetchone(
                connection,
                "SELECT result_json FROM feature_results WHERE result_id=?",
                (result_id,),
            )

        stored = self._call(select_result)
        if stored is None:
            raise UnknownReferenceError(
                f"unknown FeatureResult: {result_id}", details={"result_id": result_id}
            )
        result = _loads_object(stored["result_json"], "FeatureResult")
        producer_run_id = result.get("producer_run_id")
        if not isinstance(producer_run_id, str) or not producer_run_id:
            raise ResearchValidationError("FeatureResult has no valid producer Run")

        def select_producer(connection: duckdb.DuckDBPyConnection) -> dict[str, Any] | None:
            return _fetchone(
                connection,
                "SELECT r.run_id,r.research_study_id,r.status,r.created_at,"
                "r.research_request_json,r.research_plan_json "
                "FROM runs r WHERE r.run_id=?",
                (producer_run_id,),
            )

        producer_row = self._call(select_producer)
        if producer_row is None:
            raise ResearchValidationError(
                "FeatureResult producer Run is not registered",
                details={"result_id": result_id, "producer_run_id": producer_run_id},
            )
        producer_request = _loads_object(
            producer_row.get("research_request_json"), "producer research request"
        )
        producer_plan = _loads_object(
            producer_row.get("research_plan_json"), "producer research plan"
        )
        producer_study = self._repository.get_study(
            producer_row["research_study_id"],
            producer_request.get("study_revision"),
        ) or {}
        producer = {
            "run_id": producer_run_id,
            "study_id": producer_row.get("research_study_id"),
            "study_revision": producer_request.get("study_revision"),
            "study_name": producer_study.get("name"),
            "feature_set_ref": producer_plan.get("feature_set_ref"),
            "work_key": result.get("producer_work_key"),
            "status": producer_row.get("status"),
            "created_at": producer_row.get("created_at"),
            "source_refs": result.get("source_refs", []),
            "split_ref": result.get("split_ref"),
            "scope": result.get("scope"),
        }

        clauses = ["l.result_id=?", "r.research_study_id=?", "l.relation<>'PRODUCED'"]
        params: list[Any] = [result_id, study_id]
        if after is not None:
            clauses.append("l.link_id>?")
            params.append(after[0])

        def select_consumers(connection: duckdb.DuckDBPyConnection) -> list[dict[str, Any]]:
            return _fetchall(
                connection,
                "SELECT l.link_id,l.run_id,l.work_key,l.relation,l.created_at,"
                "r.status,r.research_request_json,r.research_plan_json "
                "FROM run_result_links l JOIN runs r ON r.run_id=l.run_id "
                "WHERE " + " AND ".join(clauses) +
                " ORDER BY l.link_id LIMIT ?",
                [*params, limit + 1],
            )

        consumer_rows = self._call(select_consumers)
        truncated = len(consumer_rows) > limit
        consumer_rows = consumer_rows[:limit]
        consumers = []
        for row in consumer_rows:
            request = _loads_object(row.get("research_request_json"), "consumer request")
            plan = _loads_object(row.get("research_plan_json"), "consumer plan")
            consumers.append({
                "link_id": int(row["link_id"]),
                "consumer_run_id": row["run_id"],
                "consumer_study_id": study_id,
                "study_revision": request.get("study_revision"),
                "feature_set_ref": plan.get("feature_set_ref"),
                "work_key": row["work_key"],
                "relation": row["relation"],
                "run_status": row["status"],
                "source_refs": plan.get("source_refs", []),
                "split_ref": _split_view(plan),
                "scope": plan.get("scope"),
                "created_at": row["created_at"],
            })
        page = _page(
            "result_lineage_page_v1", consumers, truncated=truncated,
            signature=signature,
            after=[int(consumer_rows[-1]["link_id"])] if truncated and consumer_rows else None,
        )
        page.update({
            "result_id": result_id,
            "result": result,
            "producer": producer,
            "consumer_study_id": study_id,
        })
        return page

    def _builtin_capabilities(self, *, category: str | None) -> list[dict[str, Any]]:
        items: list[dict[str, Any]] = []

        def add_resource(resource_category: str, document: Mapping[str, Any],
                         *, kind: str, origin_ref: str,
                         entry: Mapping[str, Any] | None = None,
                         stable_id: str | None = None) -> None:
            document = dict(document)
            version = str(document.get("version"))
            identity = stable_id or str(
                document.get("template_id") or document.get("metric_id")
                or document.get("provider_id") or document.get("metric_set_id")
            )
            implementation_status = str(document.get("status") or "available")
            payload = {
                "entry": dict(entry) if entry is not None else None,
                "resource": document,
            }
            items.append({
                "category": resource_category,
                "id": identity,
                "version": version,
                "ref": f"{identity}@{version}",
                "name": entry.get("factor_name") if entry is not None else document.get("name"),
                "kind": kind,
                "status": implementation_status,
                "implementation_status": implementation_status,
                "registration_status": "not_applicable" if entry is not None else "unregistered",
                "origin": "builtin",
                "origin_ref": origin_ref,
                "definition_hash": _hash(payload),
                "document": payload,
                "backend_status": _unknown_backend(),
                "_id": identity,
                "_version": version,
            })

        if category in {None, "provider"}:
            for module in (l2_primitives, business_windows, statistical_windows):
                add_resource(
                    "provider", module.provider_document(), kind="provider",
                    origin_ref=f"{module.__name__}.provider_document",
                )

        if category in {None, "template"}:
            for document in l2_primitives.primitive_template_documents():
                add_resource(
                    "template", document, kind="primitive",
                    origin_ref="quantsage_discovery.research.l2_primitives."
                               "primitive_template_documents",
                )
            for document in business_windows.business_template_documents():
                add_resource(
                    "template", document, kind="business",
                    origin_ref="quantsage_discovery.research.business_windows."
                               "business_template_documents",
                )
            add_resource(
                "template", statistical_windows.statistical_template_document(),
                kind="statistical",
                origin_ref="quantsage_discovery.research.statistical_windows."
                           "statistical_template_document",
            )
            primitive_templates = {
                document["template_id"]: document
                for document in l2_primitives.primitive_template_documents()
            }
            for entry in l2_primitives.snapshot_catalog_entries():
                template_id = entry["template_ref"].split("@", 1)[0]
                template = primitive_templates.get(template_id)
                if template is None:
                    continue
                add_resource(
                    "template", template, kind="primitive",
                    origin_ref="quantsage_discovery.research.l2_primitives."
                               "snapshot_catalog_entries",
                    entry=entry, stable_id=f"catalog_entry:{entry['factor_name']}",
                )
            for entry in business_windows.business_catalog_entries():
                name = entry["template_ref"].split("@", 1)[0].removeprefix("business_")
                template = next(
                    (item for item in business_windows.business_template_documents()
                     if item["template_id"] == f"business_{name}"), None,
                )
                if template is None:
                    continue
                add_resource(
                    "template", template, kind="business",
                    origin_ref="quantsage_discovery.research.business_windows."
                               "business_catalog_entries",
                    entry=entry, stable_id=f"catalog_entry:{entry['factor_name']}",
                )

        if category in {None, "metric"}:
            for document in statistical_windows.metric_documents():
                kind = _metric_kind(document["metric_id"])
                add_resource(
                    "metric", document, kind=kind,
                    origin_ref="quantsage_discovery.research.statistical_windows."
                               "metric_documents",
                )

        if category in {None, "horizon"}:
            items.extend(self._horizon_capabilities())
        return items

    def _horizon_capabilities(self) -> list[dict[str, Any]]:
        items = []
        lookbacks = list(business_windows.LOOKBACKS)
        for value in lookbacks:
            document = {
                "role": "business_lookback",
                "value": value,
                "domain": {"kind": "enum", "values": lookbacks},
                "origin_ref": "quantsage_discovery.research.business_windows.LOOKBACKS",
                "constraint": "Trailing business-window lookback L; not a future response horizon.",
            }
            digest = _hash(document)[7:19]
            ident = f"horizon:business_lookback:{value}"
            items.append(self._horizon_item(
                ident, business_windows.CATALOG_VERSION, "business_lookback",
                "available", document, digest,
            ))
        for role, constraint in (
            (
                "statistical_window",
                (
                    "Complete trailing statistical window W; positive integer nanoseconds "
                    "accepted by normalize_duration."
                ),
            ),
            (
                "sampling_interval",
                (
                    "Sampling grid interval accepted by normalize_duration and anchored to "
                    "the frozen session start."
                ),
            ),
            (
                "evaluation_stride",
                "Output evaluation stride; positive duration validated independently from W.",
            ),
        ):
            document = {
                "role": role,
                "value": None,
                "domain": {
                    "kind": "positive_duration",
                    "canonical_unit": "nanoseconds",
                    "formats": ["ns", "us", "ms", "s", "m", "h", "d", "ISO-8601"],
                },
                "origin_ref": "quantsage_discovery.research.feature_schemas.normalize_duration",
                "constraint": constraint,
            }
            digest = _hash(document)[7:19]
            ident = f"horizon:{role}"
            items.append(self._horizon_item(
                ident, "1", role, "available", document, digest,
            ))
        response = {
            "role": "future_response_horizon",
            "value": None,
            "domain": {"kind": "unsupported"},
            "origin_ref": "docs/steps/05_statistical_features/SPEC.md",
            "constraint": (
                "Future impact horizon H is separate from L/W/stride. Step 03–05 do "
                "not provide future-response calculation."
            ),
        }
        digest = _hash(response)[7:19]
        items.append(self._horizon_item(
            "horizon:future_response", "1", "future_response_horizon",
            "unavailable", response, digest,
        ))
        return items

    @staticmethod
    def _horizon_item(identity: str, version: str, kind: str, status: str,
                      document: Mapping[str, Any], digest: str) -> dict[str, Any]:
        return {
            "category": "horizon",
            "id": identity,
            "version": str(version),
            "ref": f"{identity}@{version}:{digest}",
            "name": document["role"],
            "kind": kind,
            "status": status,
            "implementation_status": status,
            "registration_status": "not_applicable",
            "origin": "builtin",
            "origin_ref": document["origin_ref"],
            "definition_hash": _hash(document),
            "document": dict(document),
            "backend_status": _unknown_backend(),
            "_id": identity,
            "_version": str(version),
        }

    def _annotate_registration(self, items: list[dict[str, Any]]) -> None:
        expected: dict[str, dict[tuple[str, str], str]] = {}
        for item in items:
            if item["registration_status"] == "not_applicable":
                continue
            if item["category"] not in {"provider", "template", "metric"}:
                continue
            expected.setdefault(item["category"], {})[
                (item["_id"], item["_version"])
            ] = item["definition_hash"]
        if not expected:
            return

        registered = self._registered_resources_by_identity(expected)
        for item in items:
            if item["registration_status"] == "not_applicable":
                continue
            match = registered.get((item["category"], item["_id"], item["_version"]))
            if match is None:
                item["registration_status"] = "unregistered"
                continue
            item["registration_status"] = (
                "registered" if match["definition_hash"] == item["definition_hash"]
                else "mismatch"
            )
            item["registered_definition_hash"] = match["definition_hash"]

    def _registered_resources_by_identity(
        self, expected: Mapping[str, Mapping[tuple[str, str], str]]
    ) -> dict[tuple[str, str, str], dict[str, Any]]:
        queries = []
        params: list[Any] = []
        for category, table, id_column in (
            ("provider", "providers", "provider_id"),
            ("template", "feature_templates", "template_id"),
            ("metric", "metrics", "metric_id"),
        ):
            identities = expected.get(category, {})
            ids = sorted({identity for identity, _version in identities})
            if not ids:
                continue
            placeholders = ",".join("?" for _ in ids)
            queries.append(
                f"SELECT '{category}' AS category,{id_column} AS id,"
                f"CAST(version AS VARCHAR) AS version,document_json "
                f"FROM {table} WHERE {id_column} IN ({placeholders})"
            )
            params.extend(ids)

        def select(connection: duckdb.DuckDBPyConnection) -> list[dict[str, Any]]:
            return _fetchall(connection, " UNION ALL ".join(queries), params)

        rows = self._call(select) if queries else []
        result: dict[tuple[str, str, str], dict[str, Any]] = {}
        for row in rows:
            identity = (row["category"], row["id"], row["version"])
            if identity[1:] not in expected.get(row["category"], {}):
                continue
            document = _json_document(row)
            result[identity] = {
                "definition_hash": _hash(document),
                "document": document,
            }
        return result

    def _registered_capability_rows(self, *, category: str | None, kind: str | None,
                                    q: str | None, status: str | None,
                                    after: Sequence[Any] | None,
                                    limit: int) -> list[dict[str, Any]]:
        selects = []
        params: list[Any] = []
        categories = [category] if category is not None else ["provider", "template", "metric"]
        for item_category in categories:
            if item_category == "provider":
                selects.append(
                    "SELECT 'provider' AS category,provider_id AS id,"
                    "CAST(version AS VARCHAR) AS version,document_json,"
                    "'unknown' AS implementation_status,'provider' AS kind,"
                    "'registry.providers' AS origin_ref FROM providers"
                )
            elif item_category == "template":
                selects.append(
                    "SELECT 'template' AS category,template_id AS id,"
                    "CAST(version AS VARCHAR) AS version,document_json,"
                    "coalesce(json_extract_string(document_json, '$.status'),'unknown') "
                    "AS implementation_status,"
                    "coalesce(json_extract_string(document_json, '$.kind'),'unknown') AS kind,"
                    "'registry.feature_templates' AS origin_ref FROM feature_templates"
                )
            elif item_category == "metric":
                selects.append(
                    "SELECT 'metric' AS category,metric_id AS id,"
                    "CAST(version AS VARCHAR) AS version,document_json,"
                    "coalesce(json_extract_string(document_json, '$.status'),'unknown') "
                    "AS implementation_status,"
                    "CASE WHEN starts_with(metric_id, 'c22.') THEN 'catch22' "
                    "WHEN starts_with(metric_id, 'tsf.') THEN 'tsfeatures' "
                    "WHEN starts_with(metric_id, 'stat.') THEN 'descriptive' "
                    "ELSE 'other' END AS kind,"
                    "'registry.metrics' AS origin_ref FROM metrics"
                )
        clauses: list[str] = []
        if kind is not None:
            clauses.append("kind=?")
            params.append(kind)
        if status is not None:
            clauses.append("implementation_status=?")
            params.append(status)
        if q is not None:
            clauses.append(
                "(position(lower(?) in lower(id))>0 OR "
                "position(lower(?) in lower(coalesce(json_extract_string(document_json, "
                "'$.name'), '')))>0)"
            )
            params.extend([q, q])
        if after is not None:
            clauses.append(
                "(category>? OR (category=? AND "
                "(id>? OR (id=? AND version>?))))"
            )
            params.extend([after[0], after[0], after[1], after[1], after[2]])
        where = " WHERE " + " AND ".join(clauses) if clauses else ""
        sql = (
            "WITH registered AS (" + " UNION ALL ".join(selects) + ") "
            "SELECT category,id,version,document_json,implementation_status,kind,origin_ref "
            "FROM registered" + where +
            " ORDER BY category,id,version LIMIT ?"
        )
        return self._call(lambda connection: _fetchall(
            connection, sql, [*params, limit]
        ))

    def _registered_capability_item(self, row: Mapping[str, Any]) -> dict[str, Any]:
        document = _json_document(row)
        identity = str(row["id"])
        version = str(row["version"])
        resource = {
            "resource": document,
            "entry": None,
        }
        backend = (
            self._backend_for_metric(identity)
            if row["category"] == "metric" else _unknown_backend()
        )
        return {
            "category": row["category"],
            "id": identity,
            "version": version,
            "ref": f"{identity}@{version}",
            "name": document.get("name") or identity,
            "kind": row["kind"],
            "status": row["implementation_status"],
            "implementation_status": row["implementation_status"],
            "registration_status": "registered",
            "origin": "registered",
            "origin_ref": row["origin_ref"],
            "definition_hash": _hash(document),
            "document": resource,
            "backend_status": backend,
            "_id": identity,
            "_version": version,
        }

    def _capability_matches(self, item: Mapping[str, Any], *, kind: str | None,
                            q: str | None, status: str | None, origin: str | None,
                            requested_origin: str) -> bool:
        if origin is not None and origin != requested_origin:
            return False
        if kind is not None and item["kind"] != kind:
            return False
        if status is not None and item["implementation_status"] != status:
            return False
        if q is not None:
            haystack = " ".join(str(part or "") for part in (
                item["_id"], item.get("name"), item.get("ref"),
            )).casefold()
            if q not in haystack:
                return False
        return True

    def _annotate_backend(self, items: list[dict[str, Any]]) -> None:
        for item in items:
            if item["category"] == "metric":
                item["backend_status"] = self._backend_for_metric(item["_id"])

    def _backend_for_metric(self, metric_id: str) -> dict[str, Any]:
        if metric_id.startswith("c22."):
            return self._environment.status("python_catch22")
        if metric_id.startswith("tsf."):
            return self._environment.status("r_tsfeatures")
        if metric_id.startswith("stat."):
            return self._environment.status("python_descriptive")
        return {
            "backend_id": None,
            "kind": "unknown",
            "status": "unknown",
            "version": None,
            "checked_at": None,
            "reason": "backend_not_declared",
        }


def _loads_object(value: Any, field: str) -> dict[str, Any]:
    if value is None:
        return {}
    try:
        document = json.loads(value) if isinstance(value, str) else value
    except (TypeError, json.JSONDecodeError) as exc:
        raise ResearchValidationError(f"{field} is not valid JSON") from exc
    if not isinstance(document, dict):
        raise ResearchValidationError(f"{field} must be a JSON object")
    return document


def _split_view(plan: Mapping[str, Any]) -> dict[str, Any] | None:
    split_ref = plan.get("split_ref")
    if not isinstance(split_ref, Mapping):
        return None
    result = dict(split_ref)
    split_id = plan.get("split_id")
    if isinstance(split_id, str) and split_id:
        result["split_id"] = split_id
    return result


def _unknown_backend() -> dict[str, Any]:
    return {
        "backend_id": None,
        "kind": "unknown",
        "status": "unknown",
        "version": None,
        "checked_at": None,
        "reason": "backend_not_checked",
    }


def _metric_kind(metric_id: str) -> str:
    if metric_id.startswith("c22."):
        return "catch22"
    if metric_id.startswith("tsf."):
        return "tsfeatures"
    if metric_id.startswith("stat."):
        return "descriptive"
    return "other"


def _capability_key(item: Mapping[str, Any]) -> tuple[str, str, str]:
    return item["category"], item["_id"], item["_version"]


def _capability_identity(item: Mapping[str, Any]) -> tuple[str, str, str]:
    return item["category"], item["_id"], item["_version"]


def _public_capability(item: Mapping[str, Any]) -> dict[str, Any]:
    return {key: value for key, value in item.items() if not key.startswith("_")}


__all__ = [
    "DEFAULT_PAGE_SIZE",
    "ENVIRONMENT_PROBE_SECONDS",
    "MAX_PAGE_SIZE",
    "ResearchDiscovery",
]
