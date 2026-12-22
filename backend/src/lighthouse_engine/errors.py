"""Structured application error model for Lighthouse Engine."""

from __future__ import annotations

from collections.abc import Mapping
from enum import StrEnum
from typing import Any

ScalarContextValue = str | int | bool


class ErrorCode(StrEnum):
    """Stable machine-readable error codes for expected and internal failures."""

    INVALID_INPUT = "INVALID_INPUT"
    INVALID_CONFIGURATION = "INVALID_CONFIGURATION"
    INVALID_IDENTIFIER = "INVALID_IDENTIFIER"
    UNSAFE_PATH = "UNSAFE_PATH"
    RESOURCE_NOT_FOUND = "RESOURCE_NOT_FOUND"
    STATE_CONFLICT = "STATE_CONFLICT"
    DATA_INTEGRITY = "DATA_INTEGRITY"
    UNSUPPORTED_OPERATION = "UNSUPPORTED_OPERATION"
    SERVICE_UNAVAILABLE = "SERVICE_UNAVAILABLE"
    INTERNAL_ERROR = "INTERNAL_ERROR"

    # Part 2.1 secure ingestion & mutation boundaries
    UNAUTHORIZED_MUTATION = "UNAUTHORIZED_MUTATION"
    INVALID_FILENAME = "INVALID_FILENAME"
    EMPTY_UPLOAD = "EMPTY_UPLOAD"
    PAYLOAD_TOO_LARGE = "PAYLOAD_TOO_LARGE"
    UNSUPPORTED_FORMAT = "UNSUPPORTED_FORMAT"
    UNSAFE_ARCHIVE = "UNSAFE_ARCHIVE"
    REQUEST_TIMEOUT = "REQUEST_TIMEOUT"
    INSUFFICIENT_STORAGE = "INSUFFICIENT_STORAGE"
    INGESTION_BUSY = "INGESTION_BUSY"
    IDEMPOTENCY_CONFLICT = "IDEMPOTENCY_CONFLICT"
    STORAGE_WRITE_FAILED = "STORAGE_WRITE_FAILED"

    # Part 2.2 connectors & isolated materialization
    CONNECTOR_VALIDATION_FAILED = "CONNECTOR_VALIDATION_FAILED"
    CONNECTOR_SELECTION_REQUIRED = "CONNECTOR_SELECTION_REQUIRED"
    CONNECTOR_BUSY = "CONNECTOR_BUSY"
    WORKER_TIMEOUT = "WORKER_TIMEOUT"
    WORKER_FAILED = "WORKER_FAILED"

    # Part 2.3.2 bounded canonical data previews
    PREVIEW_BUSY = "PREVIEW_BUSY"

    # Part 2.4.1 non-destructive dataset deletion planning & authorization
    DELETION_BUSY = "DELETION_BUSY"
    DELETION_BLOCKED = "DELETION_BLOCKED"
    STALE_DELETION_PLAN = "STALE_DELETION_PLAN"
    INVALID_DELETION_AUTHORIZATION = "INVALID_DELETION_AUTHORIZATION"

    # Part 2.4.2 crash-safe dataset deletion execution & journal recovery
    DELETION_RECOVERY_BLOCKED = "DELETION_RECOVERY_BLOCKED"
    DELETION_IN_PROGRESS = "DELETION_IN_PROGRESS"
    DELETION_AUTHORIZATION_CONSUMED = "DELETION_AUTHORIZATION_CONSUMED"

    # Part 3.1.1 structural profiling
    PROFILING_RESOURCE_LIMIT_EXCEEDED = "PROFILING_RESOURCE_LIMIT_EXCEEDED"
    PROFILING_BUSY = "PROFILING_BUSY"
    PROFILING_TIMEOUT = "PROFILING_TIMEOUT"
    PROFILING_CANCELLED = "PROFILING_CANCELLED"
    PROFILING_WORKER_FAILED = "PROFILING_WORKER_FAILED"
    PROFILING_INVALID_RESULT = "PROFILING_INVALID_RESULT"
    PROFILE_INTEGRITY_FAILED = "PROFILE_INTEGRITY_FAILED"

    # Part 3.2.3 production quality assessment
    QUALITY_ASSESSMENT_RESOURCE_LIMIT_EXCEEDED = "QUALITY_ASSESSMENT_RESOURCE_LIMIT_EXCEEDED"
    QUALITY_ASSESSMENT_BUSY = "QUALITY_ASSESSMENT_BUSY"
    QUALITY_ASSESSMENT_CANCELLED = "QUALITY_ASSESSMENT_CANCELLED"
    QUALITY_ASSESSMENT_INTEGRITY_FAILED = "QUALITY_ASSESSMENT_INTEGRITY_FAILED"

    # Part 3.3.4 production safe transformations
    TRANSFORMATION_BUSY = "TRANSFORMATION_BUSY"
    TRANSFORMATION_CANCELLED = "TRANSFORMATION_CANCELLED"
    INVALID_TRANSFORMATION_AUTHORIZATION = "INVALID_TRANSFORMATION_AUTHORIZATION"
    TRANSFORMATION_AUTHORIZATION_CONSUMED = "TRANSFORMATION_AUTHORIZATION_CONSUMED"
    STALE_TRANSFORMATION_PLAN = "STALE_TRANSFORMATION_PLAN"
    TRANSFORMATION_INTEGRITY_FAILED = "TRANSFORMATION_INTEGRITY_FAILED"

    # Part 4.2 pipeline execution engine
    PIPELINE_BUSY = "PIPELINE_BUSY"
    PIPELINE_CANCELLED = "PIPELINE_CANCELLED"
    PIPELINE_INTEGRITY_FAILED = "PIPELINE_INTEGRITY_FAILED"
    PIPELINE_QUALITY_CONTRACT_FAILED = "PIPELINE_QUALITY_CONTRACT_FAILED"

    # Part 4.3 pipeline approval & authorization
    INVALID_PIPELINE_AUTHORIZATION = "INVALID_PIPELINE_AUTHORIZATION"
    PIPELINE_AUTHORIZATION_CONSUMED = "PIPELINE_AUTHORIZATION_CONSUMED"
    PIPELINE_VERSION_NOT_APPROVED = "PIPELINE_VERSION_NOT_APPROVED"


class LighthouseError(Exception):
    """Base application error separating public safe payloads from internal detail."""

    default_code: ErrorCode = ErrorCode.INTERNAL_ERROR

    def __init__(
        self,
        public_message: str,
        *,
        code: ErrorCode | None = None,
        context: Mapping[str, ScalarContextValue] | None = None,
        internal_detail: str | None = None,
    ) -> None:
        if not public_message or not public_message.strip():
            raise ValueError("public_message must be non-empty")
        self.code = code or self.default_code
        self.public_message = public_message
        self.context: dict[str, ScalarContextValue] = _sanitize_context(context)
        self.internal_detail = internal_detail
        super().__init__(public_message)

    def to_public_dict(self) -> dict[str, Any]:
        """Return safe user-facing error payload without internal details or tracebacks."""
        return {
            "error_code": str(self.code),
            "message": self.public_message,
            "context": dict(self.context),
        }


def _sanitize_context(
    context: Mapping[str, ScalarContextValue] | None,
) -> dict[str, ScalarContextValue]:
    if not context:
        return {}
    cleaned: dict[str, ScalarContextValue] = {}
    for key, val in context.items():
        if isinstance(val, (str, int, bool)):
            cleaned[str(key)] = val
    return cleaned


class InvalidInputError(LighthouseError):
    """Raised when caller-supplied input violates domain or API expectations."""

    default_code = ErrorCode.INVALID_INPUT


class InvalidConfigurationError(LighthouseError):
    """Raised when application or workspace configuration is invalid."""

    default_code = ErrorCode.INVALID_CONFIGURATION


class InvalidIdentifierError(LighthouseError):
    """Raised when an opaque identifier is empty or malformed."""

    default_code = ErrorCode.INVALID_IDENTIFIER


class UnsafePathError(LighthouseError):
    """Raised when a path fails relative or workspace-containment validation."""

    default_code = ErrorCode.UNSAFE_PATH


class ResourceNotFoundError(LighthouseError):
    """Raised when a requested dataset, snapshot, pipeline, or execution does not exist."""

    default_code = ErrorCode.RESOURCE_NOT_FOUND


class StateConflictError(LighthouseError):
    """Raised when an operation conflicts with current lifecycle or approval state."""

    default_code = ErrorCode.STATE_CONFLICT


class DataIntegrityError(LighthouseError):
    """Raised when checksum, schema, or structural invariants fail."""

    default_code = ErrorCode.DATA_INTEGRITY


class UnsupportedOperationError(LighthouseError):
    """Raised when an operation is explicitly unsupported by policy or platform."""

    default_code = ErrorCode.UNSUPPORTED_OPERATION


class ServiceUnavailableError(LighthouseError):
    """Raised when local persistence or workspace initialization is unavailable."""

    default_code = ErrorCode.SERVICE_UNAVAILABLE


class UnauthorizedMutationError(LighthouseError):
    """Raised when mutation token, custom header, or trusted-origin validation fails."""

    default_code = ErrorCode.UNAUTHORIZED_MUTATION


class InvalidFilenameError(LighthouseError):
    """Raised when untrusted source filename metadata is unsafe or malformed."""

    default_code = ErrorCode.INVALID_FILENAME


class EmptyUploadError(LighthouseError):
    """Raised when an uploaded source payload is empty."""

    default_code = ErrorCode.EMPTY_UPLOAD


class PayloadTooLargeError(LighthouseError):
    """Raised when declared or streamed upload bytes exceed configured limits."""

    default_code = ErrorCode.PAYLOAD_TOO_LARGE


class UnsupportedFormatError(LighthouseError):
    """Raised when media type, content encoding, or source format is unsupported."""

    default_code = ErrorCode.UNSUPPORTED_FORMAT


class UnsafeArchiveError(LighthouseError):
    """Raised when CSV/XLSX envelope or ZIP archive safety bounds are violated."""

    default_code = ErrorCode.UNSAFE_ARCHIVE


class RequestTimeoutError(LighthouseError):
    """Raised when upload streaming or idle chunk reading exceeds configured timeout."""

    default_code = ErrorCode.REQUEST_TIMEOUT


class InsufficientStorageError(LighthouseError):
    """Raised when free disk headroom is insufficient or ENOSPC occurs."""

    default_code = ErrorCode.INSUFFICIENT_STORAGE


class IngestionBusyError(LighthouseError):
    """Raised when another active ingestion holds the workspace lock."""

    default_code = ErrorCode.INGESTION_BUSY


class IdempotencyConflictError(LighthouseError):
    """Raised when an idempotency key is reused with mismatched or in-flight payload."""

    default_code = ErrorCode.IDEMPOTENCY_CONFLICT


class StorageWriteFailedError(LighthouseError):
    """Raised when workspace staging or snapshot finalization fails I/O checks."""

    default_code = ErrorCode.STORAGE_WRITE_FAILED


class ConnectorValidationError(LighthouseError):
    """Raised when source table structure, format semantics, or limits fail connector checks."""

    default_code = ErrorCode.CONNECTOR_VALIDATION_FAILED


class ConnectorSelectionRequiredError(LighthouseError):
    """Raised when an explicit worksheet or delimiter selection is required before parsing."""

    default_code = ErrorCode.CONNECTOR_SELECTION_REQUIRED


class ConnectorBusyError(LighthouseError):
    """Raised when another active workspace operation prevents starting materialization."""

    default_code = ErrorCode.CONNECTOR_BUSY


class WorkerTimeoutError(LighthouseError):
    """Raised when the isolated parser subprocess exceeds its wall-clock deadline."""

    default_code = ErrorCode.WORKER_TIMEOUT


class WorkerFailedError(LighthouseError):
    """Raised when the isolated parser subprocess exits abnormally or returns invalid output."""

    default_code = ErrorCode.WORKER_FAILED


class PreviewBusyError(LighthouseError):
    """Raised when another active preview or workspace operation prevents starting preview."""

    default_code = ErrorCode.PREVIEW_BUSY


class ProfilingBusyError(LighthouseError):
    """Raised when another active workspace operation prevents profiling."""

    default_code = ErrorCode.PROFILING_BUSY


class ProfilingTimeoutError(LighthouseError):
    """Raised when supervised profiling exceeds its documented worker deadline."""

    default_code = ErrorCode.PROFILING_TIMEOUT


class ProfilingCancelledError(LighthouseError):
    """Raised when an established profiling cancellation prevents publication."""

    default_code = ErrorCode.PROFILING_CANCELLED


class ProfilingWorkerFailedError(LighthouseError):
    """Raised when the profiling subprocess fails or cannot establish a valid exit."""

    default_code = ErrorCode.PROFILING_WORKER_FAILED


class ProfilingInvalidResultError(LighthouseError):
    """Raised when an isolated worker result is malformed or contradictory."""

    default_code = ErrorCode.PROFILING_INVALID_RESULT


class ProfileIntegrityFailedError(LighthouseError):
    """Raised when persisted aggregate profile integrity cannot be established."""

    default_code = ErrorCode.PROFILE_INTEGRITY_FAILED


class DeletionBusyError(LighthouseError):
    """Raised when another active workspace operation blocks deletion planning."""

    default_code = ErrorCode.DELETION_BUSY


class DeletionBlockedError(LighthouseError):
    """Raised when deletion planning identifies safety, ownership, or limit blockers."""

    default_code = ErrorCode.DELETION_BLOCKED


class StaleDeletionPlanError(LighthouseError):
    """Raised when dataset state changed since the presented deletion plan fingerprint."""

    default_code = ErrorCode.STALE_DELETION_PLAN


class InvalidDeletionAuthorizationError(LighthouseError):
    """Raised when a deletion confirmation token or request authorization fails checks."""

    default_code = ErrorCode.INVALID_DELETION_AUTHORIZATION


class DeletionRecoveryBlockedError(LighthouseError):
    """Raised when an unresolved deletion recovery operation blocks conflicting mutations."""

    default_code = ErrorCode.DELETION_RECOVERY_BLOCKED


class DeletionInProgressError(LighthouseError):
    """Raised when an active deletion operation renders the dataset temporarily unavailable."""

    default_code = ErrorCode.DELETION_IN_PROGRESS


class DeletionAuthorizationConsumedError(LighthouseError):
    """Raised when a single-use deletion confirmation nonce has already been consumed."""

    default_code = ErrorCode.DELETION_AUTHORIZATION_CONSUMED


class ProfilingResourceLimitError(LighthouseError):
    """Raised before partial structural profiling can return misleading full coverage."""

    default_code = ErrorCode.PROFILING_RESOURCE_LIMIT_EXCEEDED


class QualityAssessmentResourceLimitError(LighthouseError):
    """Raised when quality assessment inputs, result bytes, or response envelopes exceed bounds."""

    default_code = ErrorCode.QUALITY_ASSESSMENT_RESOURCE_LIMIT_EXCEEDED


class QualityAssessmentBusyError(LighthouseError):
    """Raised when another active workspace operation blocks quality assessment creation."""

    default_code = ErrorCode.QUALITY_ASSESSMENT_BUSY


class QualityAssessmentCancelledError(LighthouseError):
    """Raised when an in-flight quality assessment request is cancelled before commit."""

    default_code = ErrorCode.QUALITY_ASSESSMENT_CANCELLED


class QualityAssessmentIntegrityFailedError(LighthouseError):
    """Raised when persisted quality assessment records fail integrity or contract checks."""

    default_code = ErrorCode.QUALITY_ASSESSMENT_INTEGRITY_FAILED


class TransformationBusyError(LighthouseError):
    """Raised when another active workspace operation blocks transformation execution."""

    default_code = ErrorCode.TRANSFORMATION_BUSY


class TransformationCancelledError(LighthouseError):
    """Raised when a running transformation worker is cancelled before commit."""

    default_code = ErrorCode.TRANSFORMATION_CANCELLED


class InvalidTransformationAuthorizationError(LighthouseError):
    """Raised when a transformation confirmation token or explicit confirmation is invalid."""

    default_code = ErrorCode.INVALID_TRANSFORMATION_AUTHORIZATION


class TransformationAuthorizationConsumedError(LighthouseError):
    """Raised when a single-use transformation authorization nonce was already consumed."""

    default_code = ErrorCode.TRANSFORMATION_AUTHORIZATION_CONSUMED


class StaleTransformationPlanError(LighthouseError):
    """Raised when dataset/input/schema state changed after transformation authorization."""

    default_code = ErrorCode.STALE_TRANSFORMATION_PLAN


class TransformationIntegrityFailedError(LighthouseError):
    """Raised when persisted transformation metadata, output Parquet, or lineage fails checks."""

    default_code = ErrorCode.TRANSFORMATION_INTEGRITY_FAILED


class PipelineBusyError(LighthouseError):
    """Raised when another active workspace operation blocks pipeline execution."""

    default_code = ErrorCode.PIPELINE_BUSY


class PipelineCancelledError(LighthouseError):
    """Raised when a running pipeline execution is cancelled before completion."""

    default_code = ErrorCode.PIPELINE_CANCELLED


class PipelineIntegrityFailedError(LighthouseError):
    """Raised when pipeline outputs, schemas, or step provenance fail integrity checks."""

    default_code = ErrorCode.PIPELINE_INTEGRITY_FAILED


class PipelineQualityContractFailedError(LighthouseError):
    """Raised when Critical or Standard contract violations make output unpublishable."""

    default_code = ErrorCode.PIPELINE_QUALITY_CONTRACT_FAILED


class InvalidPipelineAuthorizationError(LighthouseError):
    """Raised when a pipeline authorization token, signature, or confirmation is invalid."""

    default_code = ErrorCode.INVALID_PIPELINE_AUTHORIZATION


class PipelineAuthorizationConsumedError(LighthouseError):
    """Raised when a single-use pipeline authorization nonce was already consumed."""

    default_code = ErrorCode.PIPELINE_AUTHORIZATION_CONSUMED


class PipelineVersionNotApprovedError(LighthouseError):
    """Raised when execution or authorization targets an unapproved/rejected/retired version."""

    default_code = ErrorCode.PIPELINE_VERSION_NOT_APPROVED
