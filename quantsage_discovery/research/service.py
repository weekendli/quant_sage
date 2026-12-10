"""Application service for immutable DataSources and revisioned Studies."""

from __future__ import annotations

from collections.abc import Mapping, Sequence
from typing import Any

from quantsage_discovery.core.artifacts import ArtifactStore
from quantsage_discovery.core.registry import Registry

from .catalog import FeatureCatalog
from .errors import ResearchValidationError, StudyNotActiveError, UnknownReferenceError
from .repository import ResearchRepository
from .schemas import (
    parse_versioned_ref,
    scope_is_within,
    source_access_policy,
    study_scope_is_covered,
    validate_source_document,
    validate_study_document,
)

_STUDY_MUTABLE_FIELDS = {
    "name", "objective", "status", "source_refs", "feature_set_refs", "backlog", "limits",
    "default_feature_set_ref", "default_scope", "evaluation_guide", "notes", "tags",
}
_STUDY_DOCUMENT_FIELDS = _STUDY_MUTABLE_FIELDS | {
    "schema_version", "study_id", "created_by", "change_reason",
}


class ResearchService:
    """Validated management use cases backed by the Registry's single owner."""

    def __init__(self, registry: Registry):
        self._registry = registry
        self._repository = ResearchRepository(registry)
        self._catalog = FeatureCatalog(registry)
        self._discovery_instance = None
        self._scheduler_queries_instance = None
        self._recovery_executor_instance = None
        self._recovery_executor_fault_hook = None

    def register_provider(self, document: Mapping[str, Any]) -> dict[str, Any]:
        return self._catalog.register_provider(document)

    def register_template(self, document: Mapping[str, Any]) -> dict[str, Any]:
        return self._catalog.register_template(document)

    def register_metric(self, document: Mapping[str, Any]) -> dict[str, Any]:
        return self._catalog.register_metric(document)

    def register_metric_set(self, document: Mapping[str, Any]) -> dict[str, Any]:
        return self._catalog.register_metric_set(document)

    def get_provider(self, ref: str) -> dict[str, Any]:
        return self._catalog.get_provider(ref)

    def get_template(self, ref: str) -> dict[str, Any]:
        return self._catalog.get_template(ref)

    def get_metric(self, ref: str) -> dict[str, Any]:
        return self._catalog.get_metric(ref)

    def get_metric_set(self, ref: str) -> dict[str, Any]:
        return self._catalog.get_metric_set(ref)

    def save_feature_set(self, document: Mapping[str, Any], *,
                         expected_revision: int | None = None) -> dict[str, Any]:
        return self._catalog.save_feature_set(document, expected_revision=expected_revision)

    def freeze_feature_set(self, ref: str, *, expected_revision: int) -> dict[str, Any]:
        return self._catalog.freeze_feature_set(ref, expected_revision=expected_revision)

    def get_feature_set(self, ref: str) -> dict[str, Any]:
        return self._catalog.get_feature_set(ref)

    def get_feature(self, ref: str) -> dict[str, Any]:
        return self._catalog.get_feature(ref)

    def list_features(self, filters: Mapping[str, Any] | None = None) -> list[dict[str, Any]]:
        return self._catalog.list_features(filters)

    def list_feature_page(self, filters: Mapping[str, Any] | None = None, *, limit: int = 100,
                          cursor: str | None = None) -> dict[str, Any]:
        """Return a bounded, stable page of registered Feature definitions."""
        return self._catalog.list_feature_page(filters, limit=limit, cursor=cursor)

    def list_capabilities(self, *, category: str | None = None, kind: str | None = None,
                          q: str | None = None, status: str | None = None,
                          origin: str | None = None, limit: int = 50,
                          cursor: str | None = None) -> dict[str, Any]:
        return self._discovery().capabilities(
            category=category, kind=kind, q=q, status=status, origin=origin,
            limit=limit, cursor=cursor,
        )

    def get_environment(self, *, probe: bool = False) -> dict[str, Any]:
        return self._discovery().environment(probe=probe)

    def list_sources(self, *, q: str | None = None, source_id: str | None = None,
                     limit: int = 50, cursor: str | None = None) -> dict[str, Any]:
        return self._discovery().list_sources(
            q=q, source_id=source_id, limit=limit, cursor=cursor,
        )

    def list_studies(self, *, q: str | None = None, status: str | None = None,
                     source_ref: str | None = None, limit: int = 50,
                     cursor: str | None = None) -> dict[str, Any]:
        return self._discovery().list_studies(
            q=q, status=status, source_ref=source_ref, limit=limit, cursor=cursor,
        )

    def list_study_history(self, *, study_id: str, limit: int = 50,
                           cursor: str | None = None) -> dict[str, Any]:
        return self._discovery().study_history(
            study_id=study_id, limit=limit, cursor=cursor,
        )

    def list_feature_sets(self, *, q: str | None = None, study_id: str | None = None,
                          feature_set_id: str | None = None, status: str | None = None,
                          limit: int = 50, cursor: str | None = None) -> dict[str, Any]:
        return self._discovery().list_feature_sets(
            q=q, study_id=study_id, feature_set_id=feature_set_id, status=status,
            limit=limit, cursor=cursor,
        )

    def list_research_runs(self, *, study_id: str | None = None,
                           feature_set_ref: str | None = None, status: str | None = None,
                           source_ref: str | None = None, instrument_id: str | None = None,
                           start: str | None = None, end: str | None = None,
                           limit: int = 50,
                           cursor: str | None = None) -> dict[str, Any]:
        return self._discovery().list_runs(
            study_id=study_id, feature_set_ref=feature_set_ref, status=status,
            source_ref=source_ref, instrument_id=instrument_id, start=start, end=end,
            limit=limit, cursor=cursor,
        )

    def result_lineage(self, *, result_id: str, study_id: str, limit: int = 50,
                       cursor: str | None = None) -> dict[str, Any]:
        return self._discovery().result_lineage(
            result_id=result_id, study_id=study_id, limit=limit, cursor=cursor,
        )

    def scheduler_summary(self, *, owner: Mapping[str, Any] | None = None) -> dict[str, Any]:
        """Return global task/queue counts plus a bounded owner evidence sample."""
        return self._scheduler_queries().summary(owner=owner)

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
    ) -> dict[str, Any]:
        """Return a bounded, keyset-paginated page of unified Scheduler tasks."""
        return self._scheduler_queries().list_tasks(
            view=view,
            task_kind=task_kind,
            dispatch_status=dispatch_status,
            run_status=run_status,
            run_id=run_id,
            run_id_prefix=run_id_prefix,
            created_from=created_from,
            created_to=created_to,
            limit=limit,
            cursor=cursor,
        )

    def scheduler_task(
        self,
        run_id: str,
        *,
        owner: Mapping[str, Any] | None = None,
    ) -> dict[str, Any]:
        """Return one bounded Scheduler detail without a heavy Run reconstruction."""
        return self._scheduler_queries().detail(run_id, owner=owner)

    def scheduler_task_stages(
        self,
        run_id: str,
        *,
        limit: int = 50,
        cursor: str | None = None,
    ) -> dict[str, Any]:
        """Return one bounded stage page for a Scheduler task."""
        return self._scheduler_queries().stages(
            run_id,
            limit=limit,
            cursor=cursor,
        )

    def scheduler_task_refs(
        self,
        run_id: str,
        *,
        section: str,
        limit: int = 50,
        cursor: str | None = None,
    ) -> dict[str, Any]:
        """Return one bounded input or artifact reference page."""
        return self._scheduler_queries().refs(
            run_id,
            section=section,
            limit=limit,
            cursor=cursor,
        )

    def plan_run(self, request: Mapping[str, Any]) -> dict[str, Any]:
        return self._run_planner().plan_run(request)

    def submit_run(self, request: Mapping[str, Any], *, request_key: str,
                   expected_plan_hash: str | None = None) -> dict[str, Any]:
        return self._run_planner().submit_run(
            request, request_key=request_key, expected_plan_hash=expected_plan_hash,
        )

    def get_run(self, run_id: str) -> dict[str, Any]:
        task_kind = self._registry.get_run_task_kind(run_id)
        if task_kind == "event":
            from .event_scheduling import get_event_run

            return get_event_run(self._registry, run_id)
        if task_kind == "composite":
            from .composite_scheduling import get_composite_run

            return get_composite_run(self._registry, run_id)
        if task_kind == "phenomenon":
            from .phenomenon_scheduling import get_phenomenon_run

            return get_phenomenon_run(self._registry, run_id)
        if task_kind == "falsification":
            from .falsification_scheduling import get_falsification_run

            return get_falsification_run(self._registry, run_id)
        return self._run_planner().get_run(run_id)

    def execute_run(self, run_id: str, *, fault_hook=None) -> dict[str, Any]:
        task_kind = self._registry.get_run_task_kind(run_id)
        if task_kind == "event":
            from .event_scheduling import execute_event_run

            return execute_event_run(
                self._registry, run_id, fault_hook=fault_hook,
            )
        if task_kind == "composite":
            from .composite_scheduling import execute_composite_run

            return execute_composite_run(
                self._registry, run_id, fault_hook=fault_hook,
            )
        if task_kind == "phenomenon":
            from .phenomenon_scheduling import execute_phenomenon_run

            return execute_phenomenon_run(
                self._registry, run_id, fault_hook=fault_hook,
            )
        if task_kind == "falsification":
            from .falsification_scheduling import execute_falsification_run

            return execute_falsification_run(
                self._registry, run_id, fault_hook=fault_hook,
            )
        return self._run_executor(fault_hook=fault_hook).execute_run(run_id)

    def resume_run(self, run_id: str, *, fault_hook=None) -> dict[str, Any]:
        task_kind = self._registry.get_run_task_kind(run_id)
        if task_kind == "event":
            from .event_scheduling import execute_event_run

            return execute_event_run(
                self._registry, run_id, fault_hook=fault_hook,
            )
        if task_kind == "composite":
            from .composite_scheduling import execute_composite_run

            return execute_composite_run(
                self._registry, run_id, fault_hook=fault_hook,
            )
        if task_kind == "phenomenon":
            from .phenomenon_scheduling import execute_phenomenon_run

            return execute_phenomenon_run(
                self._registry, run_id, fault_hook=fault_hook,
            )
        if task_kind == "falsification":
            from .falsification_scheduling import execute_falsification_run

            return execute_falsification_run(
                self._registry, run_id, fault_hook=fault_hook,
            )
        return self._run_executor(fault_hook=fault_hook).resume_run(run_id)

    def recover_runs(self, run_id: str | None = None) -> dict[str, Any]:
        if run_id is not None and self._registry.get_run_task_kind(run_id) != "feature":
            return self.get_run(run_id)
        return self._run_executor().recover(run_id)

    def recover_startup_candidates(self) -> dict[str, Any]:
        return self._recovery_executor(None).recover_startup_candidates()

    def recover_historical_run_page(
        self,
        *,
        max_runs: int = 1,
        fault_hook=None,
    ) -> dict[str, Any]:
        return self._recovery_executor(fault_hook).recover_historical_run_page(
            max_runs=max_runs,
        )

    def scan_orphan_receipts(
        self,
        *,
        known_run_ids: set[str] | None = None,
        max_files: int = 4096,
        fault_hook=None,
    ) -> dict[str, Any]:
        return self._recovery_executor(fault_hook).scan_orphan_receipts(
            known_run_ids=known_run_ids,
            max_files=max_files,
        )

    def list_task_runs(
        self,
        *,
        task_kind: str,
        offset: int = 0,
        limit: int = 50,
    ) -> dict[str, Any]:
        """Bounded typed Run listing over the shared Registry truth."""
        if task_kind == "event":
            from .event_scheduling import list_event_runs

            return list_event_runs(self._registry, offset=offset, limit=limit)
        if task_kind == "composite":
            from .composite_scheduling import list_composite_runs

            return list_composite_runs(
                self._registry, offset=offset, limit=limit,
            )
        if task_kind == "phenomenon":
            from .phenomenon_scheduling import list_phenomenon_runs

            return list_phenomenon_runs(
                self._registry, offset=offset, limit=limit,
            )
        if task_kind == "falsification":
            from .falsification_scheduling import list_falsification_runs

            return list_falsification_runs(
                self._registry, offset=offset, limit=limit,
            )
        if task_kind != "all":
            raise ResearchValidationError(
                "task_kind must be feature, event, composite, phenomenon, "
                "falsification, or all"
            )
        run_ids, truncated = self._registry.list_task_runs(
            task_kind="all", offset=offset, limit=limit,
        )
        items = []
        for run_id in run_ids:
            kind = self._registry.get_run_task_kind(run_id)
            if kind == "event":
                from .event_scheduling import get_event_run

                items.append(get_event_run(
                    self._registry, run_id, verify_artifacts=False,
                ))
            elif kind == "composite":
                from .composite_scheduling import get_composite_run

                items.append(get_composite_run(
                    self._registry, run_id, verify_artifacts=False,
                ))
            elif kind == "phenomenon":
                from .phenomenon_scheduling import get_phenomenon_run

                items.append(get_phenomenon_run(
                    self._registry, run_id, verify_artifacts=False,
                ))
            elif kind == "falsification":
                from .falsification_scheduling import get_falsification_run

                items.append(get_falsification_run(
                    self._registry, run_id, verify_artifacts=False,
                ))
            else:
                items.append(self.get_run(run_id))
        return {
            "schema_version": "task_run_list_v1",
            "items": items,
            "offset": offset,
            "next_offset": offset + len(items) if truncated else None,
            "truncated": truncated,
        }

    def list_results(self, filters: Mapping[str, Any] | None = None, *, limit: int = 100,
                     cursor: str | None = None, verify: bool = True) -> dict[str, Any]:
        return self._queries().list_results(filters, limit=limit, cursor=cursor, verify=verify)

    def read_results(self, result_refs: Sequence[str], *, columns: Sequence[str] | None = None,
                     scope: Mapping[str, Any] | None = None, limit: int = 1000,
                     cursor: str | None = None) -> dict[str, Any]:
        return self._queries().read_results(
            result_refs, columns=columns, scope=scope, limit=limit, cursor=cursor,
        )

    def study_coverage(self, study_id: str, *, revision: int | None = None,
                       source_refs: Sequence[str] | None = None,
                       scope: Mapping[str, Any] | None = None,
                       feature_set_ref: str | None = None,
                       item_ids: Sequence[str] | None = None,
                       verify: bool = True) -> dict[str, Any]:
        return self._queries().study_coverage(
            study_id, revision=revision, source_refs=source_refs, scope=scope,
            feature_set_ref=feature_set_ref, item_ids=item_ids, verify=verify,
        )

    def add_review(self, document: Mapping[str, Any]) -> dict[str, Any]:
        return self._queries().add_review(document)

    def list_reviews(self, study_id: str, *, run_id: str | None = None,
                     result_ref: str | None = None, limit: int = 100,
                     cursor: str | None = None) -> dict[str, Any]:
        return self._queries().list_reviews(
            study_id, run_id=run_id, result_ref=result_ref, limit=limit, cursor=cursor,
        )

    def compare_runs(self, left_run_id: str, right_run_id: str, *,
                     scope: Mapping[str, Any] | None = None,
                     verify: bool = True) -> dict[str, Any]:
        return self._queries().compare_runs(
            left_run_id, right_run_id, scope=scope, verify=verify,
        )

    def _queries(self):
        from .queries import ResearchQueries

        return ResearchQueries(
            self._registry, self._repository, self._catalog,
            ArtifactStore(self._registry.path.parent / "artifacts"),
        )

    def _discovery(self):
        if self._discovery_instance is None:
            from .discovery import ResearchDiscovery

            self._discovery_instance = ResearchDiscovery(
                self._registry, self._repository,
            )
        return self._discovery_instance

    def _scheduler_queries(self):
        if self._scheduler_queries_instance is None:
            from .scheduler_queries import SchedulerQueries

            self._scheduler_queries_instance = SchedulerQueries(self._registry)
        return self._scheduler_queries_instance

    def _run_executor(self, *, fault_hook=None):
        from .execution import ResearchExecutor

        return ResearchExecutor(
            self._registry, ArtifactStore(self._registry.path.parent / "artifacts"),
            self._catalog, fault_hook=fault_hook,
        )

    def _recovery_executor(self, fault_hook):
        if (
            self._recovery_executor_instance is None
            or self._recovery_executor_fault_hook is not fault_hook
        ):
            self._recovery_executor_instance = self._run_executor(
                fault_hook=fault_hook,
            )
            self._recovery_executor_fault_hook = fault_hook
        return self._recovery_executor_instance

    def _run_planner(self):
        from .planner import RunPlanner

        return RunPlanner(self._registry, self._repository, self._catalog)

    def register_source(self, document: Mapping[str, Any]) -> dict[str, Any]:
        """Validate and publish one immutable DataSource version."""
        source = validate_source_document(dict(document))
        return self._repository.register_source(source)

    def get_source(self, ref: str) -> dict[str, Any]:
        source_id, version = parse_versioned_ref(ref, "source_ref")
        source = self._repository.get_source(source_id, version)
        if source is None:
            raise UnknownReferenceError(f"unknown DataSource ref: {ref}", details={"ref": ref})
        return source

    def create_study(self, document: Mapping[str, Any]) -> dict[str, Any]:
        study = validate_study_document(dict(document))
        self._validate_study_bindings(study)
        return self._repository.create_study(study)

    def update_study(self, study_id: str, changes: Mapping[str, Any], *,
                     expected_revision: int, actor: Mapping[str, str], reason: str) -> dict[str, Any]:
        if type(expected_revision) is not int or expected_revision < 1:
            raise ResearchValidationError("expected_revision must be an integer >= 1")
        if not isinstance(changes, Mapping) or not changes:
            raise ResearchValidationError("changes must be a non-empty object")
        unknown = set(changes) - _STUDY_MUTABLE_FIELDS
        if unknown:
            raise ResearchValidationError(
                f"unknown or immutable Study fields: {', '.join(sorted(unknown))}",
                details={"fields": sorted(unknown)},
            )
        current = self._repository.get_study(study_id)
        if current is None:
            raise UnknownReferenceError(f"unknown Study: {study_id}", details={"study_id": study_id})
        merged = {field: current[field] for field in _STUDY_DOCUMENT_FIELDS if field in current}
        merged.update(dict(changes))
        merged["change_reason"] = reason
        validated = validate_study_document(merged)
        validated["created_by"] = current["created_by"]
        validated_actor = _validated_actor(actor)
        self._validate_study_bindings(validated)
        return self._repository.update_study(
            study_id, validated, expected_revision=expected_revision,
            actor=validated_actor, reason=_required_reason(reason),
        )

    def get_study(self, study_id: str, revision: int | None = None) -> dict[str, Any]:
        if revision is not None and (type(revision) is not int or revision < 1):
            raise ResearchValidationError("revision must be an integer >= 1")
        study = self._repository.get_study(study_id, revision)
        if study is None:
            details = {"study_id": study_id}
            if revision is not None:
                details["revision"] = revision
            raise UnknownReferenceError(f"unknown Study revision: {study_id}@{revision or 'current'}",
                                        details=details)
        return study

    def study_history(self, study_id: str) -> list[dict[str, Any]]:
        if self._repository.get_study(study_id) is None:
            raise UnknownReferenceError(f"unknown Study: {study_id}", details={"study_id": study_id})
        return self._repository.study_history(study_id)

    def ensure_active_for_execution(self, study_id: str) -> dict[str, Any]:
        """Guard used by later plan/submit calls; paused and closed Studies stay queryable."""
        study = self.get_study(study_id)
        if study["status"] != "active":
            raise StudyNotActiveError(
                f"Study {study_id} is {study['status']} and cannot accept new execution",
                details={"study_id": study_id, "status": study["status"],
                         "revision": study["revision"]},
            )
        return study

    def _validate_study_bindings(self, study: dict[str, Any]) -> None:
        frozen_sets = {}
        for ref in study["feature_set_refs"]:
            feature_set = self.get_feature_set(ref)
            if feature_set["status"] != "frozen":
                raise ResearchValidationError(f"Study FeatureSet must be frozen: {ref}")
            frozen_sets[ref] = {item["item_id"] for item in feature_set["resolved_items"]}
        for item in study["backlog"]:
            if item["item_id"] not in frozen_sets[item["feature_set_ref"]]:
                raise UnknownReferenceError(
                    f"unknown frozen FeatureSet item: {item['feature_set_ref']}/{item['item_id']}"
                )
        sources = []
        for ref in study["source_refs"]:
            source_id, version = parse_versioned_ref(ref, "study.source_refs[]")
            source = self._repository.get_source(source_id, version)
            if source is None:
                raise UnknownReferenceError(f"unknown DataSource ref: {ref}", details={"ref": ref})
            if "research" not in source_access_policy(source)["allowed_uses"]:
                raise ResearchValidationError(
                    f"DataSource {ref} access policy does not permit research"
                )
            sources.append(source)

        for index, allowed in enumerate(study["limits"]["allowed_scope"]):
            if not study_scope_is_covered(allowed, sources):
                raise ResearchValidationError(
                    f"study.limits.allowed_scope[{index}] is not covered by its DataSource refs",
                    details={"scope_index": index},
                )
        if "default_scope" in study:
            default_scope = study["default_scope"]
            if not any(scope_is_within(default_scope, allowed)
                       for allowed in study["limits"]["allowed_scope"]):
                raise ResearchValidationError(
                    "study.default_scope exceeds every declared allowed_scope"
                )
            if not study_scope_is_covered(default_scope, sources):
                raise ResearchValidationError("study.default_scope is not covered by its DataSource refs")


def _validated_actor(actor: Mapping[str, str]) -> dict[str, str]:
    if not isinstance(actor, Mapping) or set(actor) != {"kind", "id"}:
        raise ResearchValidationError("actor must contain exactly kind and id")
    kind = actor["kind"]
    actor_id = actor["id"]
    if kind not in {"human", "agent"} or not isinstance(actor_id, str) or not actor_id.strip():
        raise ResearchValidationError("actor.kind must be human/agent and actor.id non-empty")
    return {"kind": kind, "id": actor_id}


def _required_reason(reason: str) -> str:
    if not isinstance(reason, str) or not reason.strip():
        raise ResearchValidationError("reason must be a non-empty string")
    return reason
