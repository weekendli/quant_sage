"""Errors raised by the research management API."""

from __future__ import annotations

from typing import Any

from quantsage_discovery.core.errors import WorkflowError


class ResearchError(WorkflowError):
    """Base error with a stable machine-readable code."""

    code = "RESEARCH_ERROR"
    retryable = False

    def __init__(self, message: str, *, details: dict[str, Any] | None = None):
        super().__init__(message)
        self.details = details or {}


class ResearchValidationError(ResearchError):
    code = "INVALID_CONFIG"


class RevisionConflictError(ResearchError):
    code = "REVISION_CONFLICT"


class UnknownReferenceError(ResearchError):
    code = "UNKNOWN_REF"


class ImmutableVersionError(ResearchError):
    code = "IDENTITY_CONFLICT"


class StudyNotActiveError(ResearchError):
    code = "STUDY_NOT_ACTIVE"


class PlanChangedError(ResearchError):
    code = "PLAN_CHANGED"


class BudgetExceededError(ResearchError):
    code = "BUDGET_EXCEEDED"


class IdempotencyConflictError(ResearchError):
    code = "IDEMPOTENCY_CONFLICT"


class SourceScopeMissingError(ResearchValidationError):
    code = "SOURCE_SCOPE_MISSING"


class DependencyNotReadyError(ResearchValidationError):
    code = "DEPENDENCY_NOT_READY"


class CoverageInsufficientError(DependencyNotReadyError):
    code = "COVERAGE_INSUFFICIENT"


class QueryScopeTooLargeError(ResearchValidationError):
    code = "QUERY_SCOPE_TOO_LARGE"


class QueryBudgetExceededError(ResearchValidationError):
    code = "QUERY_BUDGET_EXCEEDED"


class ArtifactInvalidError(ResearchError):
    code = "ARTIFACT_INVALID"
