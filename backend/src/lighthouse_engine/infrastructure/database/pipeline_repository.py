"""SQLite repository for immutable pipeline versioning, approvals, and auth consumption."""

from __future__ import annotations

import datetime as dt
import json
from collections.abc import Callable, Sequence
from dataclasses import dataclass
from typing import Any

from sqlalchemy import and_, func, or_, select, update
from sqlalchemy.exc import IntegrityError, SQLAlchemyError
from sqlalchemy.orm import Session

from lighthouse_engine.domain.deletion import DeletionOperationStatus
from lighthouse_engine.domain.identifiers import (
    ArtifactId,
    DatasetId,
    ExecutionId,
    MaterializationId,
    PipelineId,
    PipelineVersionId,
    SnapshotId,
)
from lighthouse_engine.domain.models import SHA256_HEX_RE, ensure_utc_datetime
from lighthouse_engine.domain.pipelines import (
    PIPELINE_DEFINITION_SCHEMA_VERSION,
    PipelineDefinition,
    PipelineDefinitionState,
    PipelineVersionApprovalStatus,
    PipelineVersionDefinition,
    require_valid_pipeline_approval_transition,
)
from lighthouse_engine.errors import (
    DataIntegrityError,
    DeletionInProgressError,
    DeletionRecoveryBlockedError,
    InvalidInputError,
    PipelineAuthorizationConsumedError,
    PipelineIntegrityFailedError,
    PipelineVersionNotApprovedError,
    ResourceNotFoundError,
    ServiceUnavailableError,
    StateConflictError,
)
from lighthouse_engine.infrastructure.database.engine import DbSessionFactory, session_scope
from lighthouse_engine.infrastructure.database.models import (
    ArtifactORM,
    ConnectorMaterializationORM,
    DatasetORM,
    DeletionOperationORM,
    PipelineApprovalDecisionORM,
    PipelineAuthorizationConsumptionORM,
    PipelineExecutionEvidenceORM,
    PipelineORM,
    PipelineRecoveryApprovalORM,
    PipelineVersionORM,
    SourceSnapshotORM,
)
from lighthouse_engine.infrastructure.database.repositories import (
    create_artifact,
    touch_dataset_updated_at,
)
from lighthouse_engine.infrastructure.storage.artifacts import (
    ArtifactCategory,
    build_owned_artifact_relative_path,
)


@dataclass(frozen=True, slots=True)
class PipelineRecord:
    """Persisted dataset-agnostic pipeline metadata."""

    id: PipelineId
    name: str
    description: str
    schema_version: str
    created_at_utc: dt.datetime
    updated_at_utc: dt.datetime


@dataclass(frozen=True, slots=True)
class PipelineVersionRecord:
    """Persisted immutable pipeline version record with governance status."""

    id: PipelineVersionId
    pipeline_id: PipelineId
    version_number: int
    schema_version: str
    approval_status: PipelineVersionApprovalStatus
    step_count: int
    expected_input_schema_fingerprint: str
    expected_input_schema_json: str
    predicted_output_schema_fingerprint: str
    predicted_output_schema_json: str
    steps_json: str
    definition_fingerprint: str
    canonical_version_json: str
    notes: str
    approval_decision_id: str | None
    approved_at_utc: dt.datetime | None
    rejected_at_utc: dt.datetime | None
    retired_at_utc: dt.datetime | None
    created_at_utc: dt.datetime


@dataclass(frozen=True, slots=True)
class PipelineApprovalDecisionRecord:
    """Persisted immutable approval/rejection/retirement audit event."""

    id: str
    pipeline_id: PipelineId
    version_id: PipelineVersionId
    version_number: int
    definition_fingerprint: str
    previous_status: PipelineVersionApprovalStatus
    new_status: PipelineVersionApprovalStatus
    explicit_confirmation: bool
    reason_code: str
    decision_note: str
    decided_by: str
    decided_at_utc: dt.datetime


@dataclass(frozen=True, slots=True)
class IncompletePipelineExecutionRecord:
    """Consumed authorization whose worker lifecycle has no persisted terminal outcome."""

    auth_nonce_sha256: str
    execution_id: ExecutionId | None
    dataset_id: DatasetId
    execution_status: str
    worker_pid: int | None
    execution_recovery_code: str | None


@dataclass(frozen=True, slots=True)
class PipelineAuthorizationExecutionRecord:
    """Persisted identity binding for one pipeline execution, including terminal outcomes."""

    auth_nonce_sha256: str
    execution_id: ExecutionId
    dataset_id: DatasetId
    execution_status: str
    worker_pid: int | None


@dataclass(frozen=True, slots=True)
class PipelineOutputArtifactInput:
    """Verified output or lineage artifact to register for one pipeline execution."""

    artifact_id: ArtifactId
    relative_path: str
    sha256_hex: str
    byte_size: int


@dataclass(frozen=True, slots=True)
class PipelineArtifactCommitAssessment:
    """Fresh database assessment after an uncertain pipeline-artifact commit."""

    outcome: str


@dataclass(frozen=True, slots=True)
class PipelineExecutionEvidenceInput:
    """Verified execution-owned artifact bound to authorization, execution, and dataset."""

    evidence_id: str
    artifact_id: ArtifactId
    evidence_role: str
    artifact_category: ArtifactCategory
    relative_path: str
    sha256_hex: str
    byte_size: int
    evidence_status: str = "registered"


@dataclass(frozen=True, slots=True)
class PipelineExecutionEvidenceRecord:
    """Persisted immutable execution-evidence binding."""

    id: str
    auth_nonce_sha256: str
    execution_id: ExecutionId
    dataset_id: DatasetId
    artifact_id: ArtifactId
    evidence_role: str
    evidence_status: str
    artifact_category: ArtifactCategory
    relative_path: str
    sha256_hex: str
    byte_size: int
    created_at_utc: dt.datetime


_VALID_EVIDENCE_ROLES = frozenset(
    {"processed_output", "quarantine", "disposition_lineage", "duplicate_lineage"}
)
_VALID_EVIDENCE_STATUSES = frozenset({"registered", "ambiguous"})


def _validate_pipeline_execution_evidence(
    *,
    auth_nonce_sha256: str,
    dataset_id: DatasetId,
    execution_id: ExecutionId,
    evidence: Sequence[PipelineExecutionEvidenceInput],
) -> tuple[PipelineExecutionEvidenceInput, ...]:
    if not SHA256_HEX_RE.fullmatch(auth_nonce_sha256):
        raise InvalidInputError("auth_nonce_sha256 must be a 64-character lowercase SHA-256 hex.")
    if not isinstance(dataset_id, DatasetId) or not isinstance(execution_id, ExecutionId):
        raise InvalidInputError("Execution-evidence dataset and execution IDs are required.")
    if not evidence:
        raise InvalidInputError("At least one execution-evidence item is required.")
    normalized = tuple(evidence)
    seen_ev_ids: set[str] = set()
    seen_art_ids: set[str] = set()
    seen_paths: set[str] = set()
    for item in normalized:
        if not isinstance(item, PipelineExecutionEvidenceInput):
            raise InvalidInputError("Execution-evidence entry has invalid type.")
        if (
            not item.evidence_id
            or len(item.evidence_id) > 64
            or item.evidence_role not in _VALID_EVIDENCE_ROLES
            or item.evidence_status not in _VALID_EVIDENCE_STATUSES
        ):
            raise InvalidInputError("Execution-evidence metadata fields are invalid.")
        expected_category = (
            ArtifactCategory.PROCESSED_OUTPUT
            if item.evidence_role == "processed_output"
            else ArtifactCategory.QUARANTINE
        )
        if item.artifact_category != expected_category:
            raise DataIntegrityError(
                "Execution-evidence artifact category disagrees with evidence_role."
            )
        expected_path = build_owned_artifact_relative_path(
            item.artifact_category,
            dataset_id=dataset_id,
            artifact_id=item.artifact_id,
            extension="parquet",
            execution_id=execution_id,
        ).as_posix()
        if (
            item.relative_path != expected_path
            or not SHA256_HEX_RE.fullmatch(item.sha256_hex)
            or isinstance(item.byte_size, bool)
            or not isinstance(item.byte_size, int)
            or item.byte_size < 0
        ):
            raise DataIntegrityError(
                "Execution-evidence path, checksum, or byte size disagrees with owned binding."
            )
        art_id = str(item.artifact_id)
        if item.evidence_id in seen_ev_ids or art_id in seen_art_ids:
            raise DataIntegrityError("Execution-evidence contains duplicate identifiers.")
        if item.relative_path in seen_paths:
            raise DataIntegrityError("Execution-evidence contains duplicate relative paths.")
        seen_ev_ids.add(item.evidence_id)
        seen_art_ids.add(art_id)
        seen_paths.add(item.relative_path)
    return normalized


def _evidence_rows_match(
    art_rows: Sequence[ArtifactORM],
    ev_rows: Sequence[PipelineExecutionEvidenceORM],
    *,
    auth_nonce_sha256: str,
    dataset_id: DatasetId,
    execution_id: ExecutionId,
    evidence: Sequence[PipelineExecutionEvidenceInput],
) -> bool:
    expected = {str(item.artifact_id): item for item in evidence}
    if len(art_rows) != len(expected) or len(ev_rows) != len(expected):
        return False
    art_ok = all(
        row.id in expected
        and row.dataset_id == dataset_id.value
        and row.category == expected[row.id].artifact_category.value
        and row.relative_path == expected[row.id].relative_path
        and row.sha256_hex == expected[row.id].sha256_hex
        and row.byte_size == expected[row.id].byte_size
        for row in art_rows
    )
    ev_ok = all(
        row.artifact_id in expected
        and row.id == expected[row.artifact_id].evidence_id
        and row.auth_nonce_sha256 == auth_nonce_sha256
        and row.execution_id == execution_id.value
        and row.dataset_id == dataset_id.value
        and row.evidence_role == expected[row.artifact_id].evidence_role
        and row.evidence_status == expected[row.artifact_id].evidence_status
        and row.artifact_category == expected[row.artifact_id].artifact_category.value
        and row.relative_path == expected[row.artifact_id].relative_path
        and row.sha256_hex == expected[row.artifact_id].sha256_hex
        and row.byte_size == expected[row.artifact_id].byte_size
        for row in ev_rows
    )
    return art_ok and ev_ok


def commit_pipeline_execution_evidence_tx(
    session_factory: DbSessionFactory,
    *,
    auth_nonce_sha256: str,
    dataset_id: DatasetId,
    execution_id: ExecutionId,
    evidence: Sequence[PipelineExecutionEvidenceInput],
    committed_at_utc: dt.datetime,
    before_commit_hook: Callable[[str], None] | None = None,
) -> None:
    """Atomically register ArtifactORM + PipelineExecutionEvidenceORM bindings."""
    normalized = _validate_pipeline_execution_evidence(
        auth_nonce_sha256=auth_nonce_sha256,
        dataset_id=dataset_id,
        execution_id=execution_id,
        evidence=evidence,
    )
    committed_at = ensure_utc_datetime(committed_at_utc)
    expected_ids = [str(item.artifact_id) for item in normalized]
    expected_paths = [item.relative_path for item in normalized]
    with session_scope(session_factory) as session:
        existing_arts = list(
            session.scalars(
                select(ArtifactORM).where(
                    or_(
                        ArtifactORM.id.in_(expected_ids),
                        ArtifactORM.relative_path.in_(expected_paths),
                    )
                )
            ).all()
        )
        existing_evs = list(
            session.scalars(
                select(PipelineExecutionEvidenceORM).where(
                    or_(
                        PipelineExecutionEvidenceORM.execution_id == execution_id.value,
                        PipelineExecutionEvidenceORM.artifact_id.in_(expected_ids),
                        PipelineExecutionEvidenceORM.relative_path.in_(expected_paths),
                    )
                )
            ).all()
        )
        if existing_arts or existing_evs:
            if _evidence_rows_match(
                existing_arts,
                existing_evs,
                auth_nonce_sha256=auth_nonce_sha256,
                dataset_id=dataset_id,
                execution_id=execution_id,
                evidence=normalized,
            ):
                return
            raise DataIntegrityError(
                "Pipeline execution already has conflicting evidence ownership metadata."
            )

        touch_dataset_updated_at(session, dataset_id=dataset_id, now_utc=committed_at)
        for item in normalized:
            create_artifact(
                session,
                artifact_id=item.artifact_id,
                dataset_id=dataset_id,
                category=item.artifact_category.value,
                relative_path=item.relative_path,
                sha256_hex=item.sha256_hex,
                byte_size=item.byte_size,
                now_utc=committed_at,
            )
        session.flush()
        for item in normalized:
            session.add(
                PipelineExecutionEvidenceORM(
                    id=item.evidence_id,
                    auth_nonce_sha256=auth_nonce_sha256,
                    execution_id=execution_id.value,
                    dataset_id=dataset_id.value,
                    artifact_id=str(item.artifact_id),
                    evidence_role=item.evidence_role,
                    evidence_status=item.evidence_status,
                    artifact_category=item.artifact_category.value,
                    relative_path=item.relative_path,
                    sha256_hex=item.sha256_hex,
                    byte_size=item.byte_size,
                    created_at_utc=committed_at,
                )
            )
        session.flush()
        if callable(before_commit_hook):
            before_commit_hook("during_pipeline_evidence_registration_before_commit")


def assess_pipeline_execution_evidence_tx(
    session_factory: DbSessionFactory,
    *,
    auth_nonce_sha256: str,
    dataset_id: DatasetId,
    execution_id: ExecutionId,
    evidence: Sequence[PipelineExecutionEvidenceInput],
) -> PipelineArtifactCommitAssessment:
    """Classify execution-evidence DB state as committed, uncommitted, or ambiguous."""
    normalized = _validate_pipeline_execution_evidence(
        auth_nonce_sha256=auth_nonce_sha256,
        dataset_id=dataset_id,
        execution_id=execution_id,
        evidence=evidence,
    )
    expected_ids = [str(item.artifact_id) for item in normalized]
    expected_paths = [item.relative_path for item in normalized]
    try:
        with session_factory() as session:
            existing_arts = list(
                session.scalars(
                    select(ArtifactORM).where(
                        or_(
                            ArtifactORM.id.in_(expected_ids),
                            ArtifactORM.relative_path.in_(expected_paths),
                        )
                    )
                ).all()
            )
            existing_evs = list(
                session.scalars(
                    select(PipelineExecutionEvidenceORM).where(
                        or_(
                            PipelineExecutionEvidenceORM.execution_id == execution_id.value,
                            PipelineExecutionEvidenceORM.artifact_id.in_(expected_ids),
                            PipelineExecutionEvidenceORM.relative_path.in_(expected_paths),
                        )
                    )
                ).all()
            )
    except SQLAlchemyError:
        return PipelineArtifactCommitAssessment(outcome="ambiguous")
    if not existing_arts and not existing_evs:
        return PipelineArtifactCommitAssessment(outcome="uncommitted")
    if _evidence_rows_match(
        existing_arts,
        existing_evs,
        auth_nonce_sha256=auth_nonce_sha256,
        dataset_id=dataset_id,
        execution_id=execution_id,
        evidence=normalized,
    ):
        return PipelineArtifactCommitAssessment(outcome="committed")
    return PipelineArtifactCommitAssessment(outcome="ambiguous")


def list_pipeline_execution_evidence_tx(
    session_factory: DbSessionFactory,
    *,
    execution_id: ExecutionId,
) -> tuple[PipelineExecutionEvidenceRecord, ...]:
    """List persisted immutable evidence bindings for one execution ID."""
    try:
        with session_scope(session_factory) as session:
            rows = session.scalars(
                select(PipelineExecutionEvidenceORM)
                .where(PipelineExecutionEvidenceORM.execution_id == execution_id.value)
                .order_by(
                    PipelineExecutionEvidenceORM.created_at_utc, PipelineExecutionEvidenceORM.id
                )
            ).all()
            return tuple(
                PipelineExecutionEvidenceRecord(
                    id=row.id,
                    auth_nonce_sha256=row.auth_nonce_sha256,
                    execution_id=ExecutionId(row.execution_id),
                    dataset_id=DatasetId(row.dataset_id),
                    artifact_id=ArtifactId(row.artifact_id),
                    evidence_role=row.evidence_role,
                    evidence_status=row.evidence_status,
                    artifact_category=ArtifactCategory(row.artifact_category),
                    relative_path=row.relative_path,
                    sha256_hex=row.sha256_hex,
                    byte_size=int(row.byte_size),
                    created_at_utc=ensure_utc_datetime(row.created_at_utc),
                )
                for row in rows
            )
    except SQLAlchemyError as exc:
        raise ServiceUnavailableError(
            "Failed to read pipeline execution evidence bindings.",
            internal_detail=type(exc).__name__,
        ) from exc


def _validate_pipeline_output_artifacts(
    *,
    dataset_id: DatasetId,
    execution_id: ExecutionId,
    artifacts: Sequence[PipelineOutputArtifactInput],
) -> tuple[PipelineOutputArtifactInput, ...]:
    if not isinstance(dataset_id, DatasetId) or not isinstance(execution_id, ExecutionId):
        raise InvalidInputError("Pipeline output dataset and execution identities are required.")
    if not artifacts:
        raise InvalidInputError("A pipeline execution must register its output artifact.")
    normalized = tuple(artifacts)
    seen_ids: set[str] = set()
    seen_paths: set[str] = set()
    for artifact in normalized:
        if (
            not isinstance(artifact, PipelineOutputArtifactInput)
            or not isinstance(artifact.artifact_id, ArtifactId)
            or not isinstance(artifact.relative_path, str)
            or not isinstance(artifact.sha256_hex, str)
        ):
            raise InvalidInputError("Pipeline output artifact metadata is invalid.")
        expected_path = build_owned_artifact_relative_path(
            ArtifactCategory.PROCESSED_OUTPUT,
            dataset_id=dataset_id,
            artifact_id=artifact.artifact_id,
            extension="parquet",
            execution_id=execution_id,
        ).as_posix()
        if (
            artifact.relative_path != expected_path
            or not SHA256_HEX_RE.fullmatch(artifact.sha256_hex)
            or isinstance(artifact.byte_size, bool)
            or not isinstance(artifact.byte_size, int)
            or artifact.byte_size < 0
        ):
            raise DataIntegrityError(
                "Pipeline output artifact metadata does not match its dataset-owned location."
            )
        artifact_id = str(artifact.artifact_id)
        if artifact_id in seen_ids or artifact.relative_path in seen_paths:
            raise DataIntegrityError("Pipeline output artifact metadata contains duplicates.")
        seen_ids.add(artifact_id)
        seen_paths.add(artifact.relative_path)
    return normalized


def _pipeline_artifact_rows(
    session: Session,
    *,
    dataset_id: DatasetId,
    execution_id: ExecutionId,
    artifacts: Sequence[PipelineOutputArtifactInput],
) -> list[ArtifactORM]:
    expected_ids = [str(artifact.artifact_id) for artifact in artifacts]
    expected_paths = [artifact.relative_path for artifact in artifacts]
    prefix = f"outputs/{dataset_id.value}/{execution_id.value}/"
    return list(
        session.scalars(
            select(ArtifactORM).where(
                or_(
                    ArtifactORM.id.in_(expected_ids),
                    ArtifactORM.relative_path.in_(expected_paths),
                    and_(
                        ArtifactORM.dataset_id == dataset_id.value,
                        func.substr(ArtifactORM.relative_path, 1, len(prefix)) == prefix,
                    ),
                )
            )
        ).all()
    )


def _pipeline_artifact_rows_match(
    rows: Sequence[ArtifactORM],
    *,
    dataset_id: DatasetId,
    artifacts: Sequence[PipelineOutputArtifactInput],
) -> bool:
    expected = {str(artifact.artifact_id): artifact for artifact in artifacts}
    return len(rows) == len(expected) and all(
        row.id in expected
        and row.dataset_id == dataset_id.value
        and row.category == ArtifactCategory.PROCESSED_OUTPUT.value
        and row.relative_path == expected[row.id].relative_path
        and row.sha256_hex == expected[row.id].sha256_hex
        and row.byte_size == expected[row.id].byte_size
        for row in rows
    )


def commit_pipeline_output_artifacts_tx(
    session_factory: DbSessionFactory,
    *,
    dataset_id: DatasetId,
    execution_id: ExecutionId,
    artifacts: Sequence[PipelineOutputArtifactInput],
    committed_at_utc: dt.datetime,
    before_commit_hook: Callable[[str], None] | None = None,
) -> None:
    """Atomically register all verified pipeline outputs as dataset-owned artifacts."""
    normalized = _validate_pipeline_output_artifacts(
        dataset_id=dataset_id,
        execution_id=execution_id,
        artifacts=artifacts,
    )
    committed_at = ensure_utc_datetime(committed_at_utc)
    with session_scope(session_factory) as session:
        existing = _pipeline_artifact_rows(
            session,
            dataset_id=dataset_id,
            execution_id=execution_id,
            artifacts=normalized,
        )
        if existing:
            if _pipeline_artifact_rows_match(
                existing,
                dataset_id=dataset_id,
                artifacts=normalized,
            ):
                return
            raise DataIntegrityError(
                "Pipeline execution already has conflicting artifact ownership metadata."
            )

        touch_dataset_updated_at(session, dataset_id=dataset_id, now_utc=committed_at)
        for artifact in normalized:
            create_artifact(
                session,
                artifact_id=artifact.artifact_id,
                dataset_id=dataset_id,
                category=ArtifactCategory.PROCESSED_OUTPUT.value,
                relative_path=artifact.relative_path,
                sha256_hex=artifact.sha256_hex,
                byte_size=artifact.byte_size,
                now_utc=committed_at,
            )
        session.flush()
        if callable(before_commit_hook):
            before_commit_hook("during_pipeline_artifact_registration_before_commit")


def inspect_ambiguous_pipeline_artifact_commit_tx(
    session_factory: DbSessionFactory,
    *,
    dataset_id: DatasetId,
    execution_id: ExecutionId,
    artifacts: Sequence[PipelineOutputArtifactInput],
) -> PipelineArtifactCommitAssessment:
    """Resolve a failed commit only when durable artifact state is exact and complete."""
    return assess_pipeline_output_artifacts_tx(
        session_factory,
        dataset_id=dataset_id,
        execution_id=execution_id,
        artifacts=artifacts,
    )


def assess_pipeline_output_artifacts_tx(
    session_factory: DbSessionFactory,
    *,
    dataset_id: DatasetId,
    execution_id: ExecutionId,
    artifacts: Sequence[PipelineOutputArtifactInput],
) -> PipelineArtifactCommitAssessment:
    """Assess whether all, none, or conflicting pipeline artifact rows are persisted."""
    normalized = _validate_pipeline_output_artifacts(
        dataset_id=dataset_id,
        execution_id=execution_id,
        artifacts=artifacts,
    )
    try:
        with session_factory() as session:
            rows = _pipeline_artifact_rows(
                session,
                dataset_id=dataset_id,
                execution_id=execution_id,
                artifacts=normalized,
            )
    except SQLAlchemyError:
        return PipelineArtifactCommitAssessment(outcome="ambiguous")
    if not rows:
        return PipelineArtifactCommitAssessment(outcome="uncommitted")
    if _pipeline_artifact_rows_match(rows, dataset_id=dataset_id, artifacts=normalized):
        return PipelineArtifactCommitAssessment(outcome="committed")
    return PipelineArtifactCommitAssessment(outcome="ambiguous")


def get_pipeline_authorization_execution_tx(
    session_factory: DbSessionFactory,
    *,
    execution_id: ExecutionId,
) -> PipelineAuthorizationExecutionRecord | None:
    """Fetch the persisted authorization identity associated with one execution ID."""
    try:
        with session_scope(session_factory) as session:
            rows = session.scalars(
                select(PipelineAuthorizationConsumptionORM).where(
                    PipelineAuthorizationConsumptionORM.execution_id == execution_id.value
                )
            ).all()
            if not rows:
                return None
            if len(rows) != 1:
                raise DataIntegrityError(
                    "Pipeline execution identity is not uniquely bound to its authorization."
                )
            row = rows[0]
            if row.execution_id is None:
                raise DataIntegrityError(
                    "Pipeline authorization is missing its persisted execution identity."
                )
            return PipelineAuthorizationExecutionRecord(
                auth_nonce_sha256=row.auth_nonce_sha256,
                execution_id=ExecutionId(row.execution_id),
                dataset_id=DatasetId(row.dataset_id),
                execution_status=row.execution_status,
                worker_pid=row.worker_pid,
            )
    except SQLAlchemyError as exc:
        raise ServiceUnavailableError(
            "Failed to read pipeline execution authorization identity.",
            internal_detail=type(exc).__name__,
        ) from exc


def _to_pipeline_record(row: PipelineORM) -> PipelineRecord:
    return PipelineRecord(
        id=PipelineId(row.id),
        name=row.name,
        description=row.description,
        schema_version=row.schema_version,
        created_at_utc=ensure_utc_datetime(row.created_at_utc),
        updated_at_utc=ensure_utc_datetime(row.updated_at_utc),
    )


def _to_version_record(row: PipelineVersionORM) -> PipelineVersionRecord:
    return PipelineVersionRecord(
        id=PipelineVersionId(row.id),
        pipeline_id=PipelineId(row.pipeline_id),
        version_number=int(row.version_number),
        schema_version=row.schema_version,
        approval_status=PipelineVersionApprovalStatus(row.approval_status),
        step_count=int(row.step_count),
        expected_input_schema_fingerprint=row.expected_input_schema_fingerprint,
        expected_input_schema_json=row.expected_input_schema_json,
        predicted_output_schema_fingerprint=row.predicted_output_schema_fingerprint,
        predicted_output_schema_json=row.predicted_output_schema_json,
        steps_json=row.steps_json,
        definition_fingerprint=row.definition_fingerprint,
        canonical_version_json=row.canonical_version_json,
        notes=row.notes,
        approval_decision_id=row.approval_decision_id,
        approved_at_utc=(
            ensure_utc_datetime(row.approved_at_utc) if row.approved_at_utc is not None else None
        ),
        rejected_at_utc=(
            ensure_utc_datetime(row.rejected_at_utc) if row.rejected_at_utc is not None else None
        ),
        retired_at_utc=(
            ensure_utc_datetime(row.retired_at_utc) if row.retired_at_utc is not None else None
        ),
        created_at_utc=ensure_utc_datetime(row.created_at_utc),
    )


def _to_decision_record(row: PipelineApprovalDecisionORM) -> PipelineApprovalDecisionRecord:
    return PipelineApprovalDecisionRecord(
        id=row.id,
        pipeline_id=PipelineId(row.pipeline_id),
        version_id=PipelineVersionId(row.version_id),
        version_number=int(row.version_number),
        definition_fingerprint=row.definition_fingerprint,
        previous_status=PipelineVersionApprovalStatus(row.previous_status),
        new_status=PipelineVersionApprovalStatus(row.new_status),
        explicit_confirmation=bool(row.explicit_confirmation),
        reason_code=row.reason_code,
        decision_note=row.decision_note,
        decided_by=row.decided_by,
        decided_at_utc=ensure_utc_datetime(row.decided_at_utc),
    )


def validate_persisted_pipeline_version_integrity(
    rec: PipelineVersionRecord,
) -> PipelineVersionDefinition:
    """Re-parse immutable version payload and verify stored SHA-256 & column parity."""
    try:
        raw_obj: Any = json.loads(rec.canonical_version_json)
    except (ValueError, TypeError) as exc:
        raise PipelineIntegrityFailedError(
            "Persisted pipeline version definition JSON is unreadable."
        ) from exc

    try:
        parsed = PipelineVersionDefinition.from_mapping(raw_obj)
    except InvalidInputError as exc:
        raise PipelineIntegrityFailedError(
            "Persisted pipeline version failed canonical schema or fingerprint verification."
        ) from exc

    expected_schema_json = json.dumps(
        parsed.expected_input_schema.to_canonical_dict(),
        sort_keys=True,
        separators=(",", ":"),
        ensure_ascii=False,
    )
    predicted_schema_json = json.dumps(
        parsed.predicted_output_schema().to_canonical_dict(),
        sort_keys=True,
        separators=(",", ":"),
        ensure_ascii=False,
    )
    steps_json = json.dumps(
        [step.to_canonical_dict() for step in parsed.steps],
        sort_keys=True,
        separators=(",", ":"),
        ensure_ascii=False,
    )
    canonical_version_json = json.dumps(
        parsed.to_canonical_dict(),
        sort_keys=True,
        separators=(",", ":"),
        ensure_ascii=False,
    )
    if (
        parsed.pipeline_id != rec.pipeline_id
        or parsed.version_id != rec.id
        or parsed.version_number != rec.version_number
        or parsed.schema_version != rec.schema_version
        or parsed.state != PipelineDefinitionState.DRAFT
        or ensure_utc_datetime(parsed.created_at_utc) != ensure_utc_datetime(rec.created_at_utc)
        or parsed.notes != rec.notes
        or not SHA256_HEX_RE.fullmatch(rec.definition_fingerprint)
        or parsed.definition_fingerprint() != rec.definition_fingerprint
        or parsed.expected_input_schema.schema_fingerprint()
        != rec.expected_input_schema_fingerprint
        or parsed.predicted_output_schema().schema_fingerprint()
        != rec.predicted_output_schema_fingerprint
        or len(parsed.steps) != rec.step_count
        or rec.expected_input_schema_json != expected_schema_json
        or rec.predicted_output_schema_json != predicted_schema_json
        or rec.steps_json != steps_json
        or rec.canonical_version_json != canonical_version_json
    ):
        raise PipelineIntegrityFailedError(
            "Persisted pipeline version metadata disagrees with canonical definition."
        )
    return parsed


def _validate_persisted_pipeline_approval_integrity(
    rec: PipelineVersionRecord,
    decisions: list[PipelineApprovalDecisionORM],
) -> list[PipelineApprovalDecisionRecord]:
    """Verify approval state and its complete append-only decision chain."""
    records = [_to_decision_record(row) for row in decisions]
    current = PipelineVersionApprovalStatus.DRAFT
    unconsumed = {decision.id: decision for decision in records}
    approved: PipelineApprovalDecisionRecord | None = None
    rejected: PipelineApprovalDecisionRecord | None = None
    retired: PipelineApprovalDecisionRecord | None = None
    last_decided_at: dt.datetime | None = None
    ordered: list[PipelineApprovalDecisionRecord] = []

    while True:
        candidates = [
            decision for decision in unconsumed.values() if decision.previous_status == current
        ]
        if not candidates:
            break
        if len(candidates) != 1:
            raise PipelineIntegrityFailedError(
                "Persisted pipeline approval history contains a fork."
            )
        decision = candidates[0]
        if (
            decision.pipeline_id != rec.pipeline_id
            or decision.version_id != rec.id
            or decision.version_number != rec.version_number
            or decision.definition_fingerprint != rec.definition_fingerprint
            or not decision.explicit_confirmation
            or not decision.reason_code
            or not decision.decided_by
        ):
            raise PipelineIntegrityFailedError(
                "Persisted pipeline approval decision does not match its version."
            )
        try:
            require_valid_pipeline_approval_transition(current, decision.new_status)
        except StateConflictError as exc:
            raise PipelineIntegrityFailedError(
                "Persisted pipeline approval history contains an invalid transition."
            ) from exc
        if last_decided_at is not None and decision.decided_at_utc < last_decided_at:
            raise PipelineIntegrityFailedError(
                "Persisted pipeline approval decision timestamps are out of order."
            )
        unconsumed.pop(decision.id)
        last_decided_at = decision.decided_at_utc
        ordered.append(decision)
        current = decision.new_status
        if current == PipelineVersionApprovalStatus.APPROVED:
            approved = decision
        elif current == PipelineVersionApprovalStatus.REJECTED:
            rejected = decision
        elif current == PipelineVersionApprovalStatus.RETIRED:
            retired = decision

    if unconsumed or current != rec.approval_status:
        raise PipelineIntegrityFailedError(
            "Persisted pipeline approval status disagrees with its decision history."
        )
    if (
        rec.approval_decision_id != (approved.id if approved is not None else None)
        or rec.approved_at_utc != (approved.decided_at_utc if approved is not None else None)
        or rec.rejected_at_utc != (rejected.decided_at_utc if rejected is not None else None)
        or rec.retired_at_utc != (retired.decided_at_utc if retired is not None else None)
    ):
        raise PipelineIntegrityFailedError(
            "Persisted pipeline approval pointers or timestamps disagree with decision history."
        )
    return ordered


def _pipeline_approval_decisions(
    session: Session,
    version_id: str,
) -> list[PipelineApprovalDecisionORM]:
    return list(
        session.scalars(
            select(PipelineApprovalDecisionORM)
            .where(PipelineApprovalDecisionORM.version_id == version_id)
            .order_by(
                PipelineApprovalDecisionORM.decided_at_utc.asc(),
                PipelineApprovalDecisionORM.id.asc(),
            )
        ).all()
    )


def create_pipeline_tx(
    session_factory: DbSessionFactory,
    *,
    definition: PipelineDefinition,
) -> PipelineRecord:
    """Persist a new dataset-agnostic logical pipeline."""
    ts = ensure_utc_datetime(definition.created_at_utc)
    try:
        with session_scope(session_factory) as session:
            row = PipelineORM(
                id=str(definition.pipeline_id),
                name=definition.name,
                description=definition.description,
                schema_version=PIPELINE_DEFINITION_SCHEMA_VERSION,
                created_at_utc=ts,
                updated_at_utc=ts,
            )
            session.add(row)
            session.flush()
            return _to_pipeline_record(row)
    except IntegrityError as exc:
        raise StateConflictError(
            "A pipeline with this identifier already exists.",
            context={"entity_type": "pipeline"},
        ) from exc
    except SQLAlchemyError as exc:
        raise ServiceUnavailableError(
            "Failed to persist pipeline metadata.",
            internal_detail=type(exc).__name__,
        ) from exc


def list_pipelines_tx(
    session_factory: DbSessionFactory,
    *,
    limit: int,
    cursor_created_at: dt.datetime | None = None,
    cursor_id: str | None = None,
) -> tuple[list[PipelineRecord], bool]:
    """List persisted pipelines with keyset pagination newest-first."""
    with session_scope(session_factory) as session:
        stmt = select(PipelineORM)
        if cursor_created_at is not None and cursor_id is not None:
            cur_ts = ensure_utc_datetime(cursor_created_at)
            stmt = stmt.where(
                or_(
                    PipelineORM.created_at_utc < cur_ts,
                    and_(
                        PipelineORM.created_at_utc == cur_ts,
                        PipelineORM.id < cursor_id,
                    ),
                )
            )
        rows = list(
            session.scalars(
                stmt.order_by(PipelineORM.created_at_utc.desc(), PipelineORM.id.desc()).limit(
                    limit + 1
                )
            ).all()
        )
        has_more = len(rows) > limit
        return [_to_pipeline_record(r) for r in rows[:limit]], has_more


def get_pipeline_with_versions_tx(
    session_factory: DbSessionFactory,
    *,
    pipeline_id: PipelineId,
    limit: int,
) -> tuple[PipelineRecord, list[PipelineVersionRecord], int] | None:
    """Fetch one pipeline with its newest immutable versions."""
    pid_str = str(pipeline_id)
    with session_scope(session_factory) as session:
        pipe = session.get(PipelineORM, pid_str)
        if pipe is None:
            return None
        total_versions = int(
            session.scalar(
                select(func.count(PipelineVersionORM.id)).where(
                    PipelineVersionORM.pipeline_id == pid_str
                )
            )
            or 0
        )
        vers = list(
            session.scalars(
                select(PipelineVersionORM)
                .where(PipelineVersionORM.pipeline_id == pid_str)
                .order_by(PipelineVersionORM.version_number.desc())
                .limit(limit)
            ).all()
        )
        ver_records = [_to_version_record(v) for v in vers]
        for rec in ver_records:
            validate_persisted_pipeline_version_integrity(rec)
            _validate_persisted_pipeline_approval_integrity(
                rec,
                _pipeline_approval_decisions(session, str(rec.id)),
            )
        return _to_pipeline_record(pipe), ver_records, total_versions


def create_pipeline_version_tx(
    session_factory: DbSessionFactory,
    *,
    pipeline_id: PipelineId,
    version_id: PipelineVersionId,
    raw_version_payload: dict[str, Any],
    created_at_utc: dt.datetime,
) -> tuple[PipelineVersionRecord, PipelineVersionDefinition]:
    """Atomically allocate monotonic version_number and insert an immutable draft version."""
    pid_str = str(pipeline_id)
    ts = ensure_utc_datetime(created_at_utc)
    try:
        with session_scope(session_factory) as session:
            pipe = session.get(PipelineORM, pid_str)
            if pipe is None:
                raise ResourceNotFoundError(
                    "Target pipeline was not found.",
                    context={"entity_type": "pipeline"},
                )

            max_ver = int(
                session.scalar(
                    select(func.coalesce(func.max(PipelineVersionORM.version_number), 0)).where(
                        PipelineVersionORM.pipeline_id == pid_str
                    )
                )
                or 0
            )
            next_num = max_ver + 1

            build_payload = {
                **raw_version_payload,
                "pipeline_id": pid_str,
                "version_id": str(version_id),
                "version_number": next_num,
                "state": "draft",
                "created_at_utc": ts.isoformat(),
            }
            build_payload.pop("predicted_output_schema", None)
            build_payload.pop("definition_fingerprint", None)
            domain_ver = PipelineVersionDefinition.from_mapping(build_payload)
            canonical_dict = domain_ver.to_canonical_dict()
            predicted_out = domain_ver.predicted_output_schema()

            ver_row = PipelineVersionORM(
                id=str(version_id),
                pipeline_id=pid_str,
                version_number=next_num,
                schema_version=domain_ver.schema_version,
                approval_status=PipelineVersionApprovalStatus.DRAFT.value,
                step_count=len(domain_ver.steps),
                expected_input_schema_fingerprint=domain_ver.expected_input_schema.schema_fingerprint(),
                expected_input_schema_json=json.dumps(
                    domain_ver.expected_input_schema.to_canonical_dict(),
                    sort_keys=True,
                    separators=(",", ":"),
                    ensure_ascii=False,
                ),
                predicted_output_schema_fingerprint=predicted_out.schema_fingerprint(),
                predicted_output_schema_json=json.dumps(
                    predicted_out.to_canonical_dict(),
                    sort_keys=True,
                    separators=(",", ":"),
                    ensure_ascii=False,
                ),
                steps_json=json.dumps(
                    [s.to_canonical_dict() for s in domain_ver.steps],
                    sort_keys=True,
                    separators=(",", ":"),
                    ensure_ascii=False,
                ),
                definition_fingerprint=domain_ver.definition_fingerprint(),
                canonical_version_json=json.dumps(
                    canonical_dict,
                    sort_keys=True,
                    separators=(",", ":"),
                    ensure_ascii=False,
                ),
                notes=domain_ver.notes,
                approval_decision_id=None,
                approved_at_utc=None,
                rejected_at_utc=None,
                retired_at_utc=None,
                created_at_utc=ts,
            )
            pipe.updated_at_utc = ts
            session.add(ver_row)
            session.flush()
            return _to_version_record(ver_row), domain_ver
    except IntegrityError as exc:
        raise StateConflictError(
            "Pipeline version conflict detected; retry version creation.",
            context={"entity_type": "pipeline_version"},
        ) from exc
    except SQLAlchemyError as exc:
        raise ServiceUnavailableError(
            "Failed to persist immutable pipeline version.",
            internal_detail=type(exc).__name__,
        ) from exc


def get_pipeline_version_bundle_tx(
    session_factory: DbSessionFactory,
    *,
    version_id: PipelineVersionId,
) -> (
    tuple[
        PipelineRecord,
        PipelineVersionRecord,
        PipelineVersionDefinition,
        list[PipelineApprovalDecisionRecord],
    ]
    | None
):
    """Fetch version, parent pipeline, validated domain definition, and approval history."""
    with session_scope(session_factory) as session:
        # Establish a single SQLite WAL read snapshot before the first SELECT
        # (pysqlite does not emit BEGIN on SELECT with default isolation_level="").
        session.connection().exec_driver_sql("BEGIN")
        ver_row = session.get(PipelineVersionORM, str(version_id))
        if ver_row is None:
            return None
        pipe_row = session.get(PipelineORM, ver_row.pipeline_id)
        if pipe_row is None:
            raise DataIntegrityError("Pipeline version references missing parent pipeline.")
        ver_rec = _to_version_record(ver_row)
        domain_ver = validate_persisted_pipeline_version_integrity(ver_rec)
        decisions = _pipeline_approval_decisions(session, ver_row.id)
        decision_records = _validate_persisted_pipeline_approval_integrity(
            ver_rec,
            decisions,
        )
        return (
            _to_pipeline_record(pipe_row),
            ver_rec,
            domain_ver,
            decision_records,
        )


def apply_pipeline_approval_decision_tx(
    session_factory: DbSessionFactory,
    *,
    version_id: PipelineVersionId,
    decision_id: str,
    target_status: PipelineVersionApprovalStatus,
    explicit_confirmation: bool,
    expected_definition_fingerprint: str | None,
    reason_code: str,
    decision_note: str,
    decided_by: str,
    decided_at_utc: dt.datetime,
) -> tuple[PipelineVersionRecord, PipelineVersionDefinition, PipelineApprovalDecisionRecord]:
    """Atomically transition version approval status and append immutable audit decision."""
    if not explicit_confirmation:
        raise InvalidInputError("explicit_confirmation must be True for approval decisions.")
    ts = ensure_utc_datetime(decided_at_utc)
    vid_str = str(version_id)

    try:
        with session_scope(session_factory) as session:
            session.connection().exec_driver_sql("BEGIN IMMEDIATE")
            ver_row = session.get(PipelineVersionORM, vid_str)
            if ver_row is None:
                raise ResourceNotFoundError(
                    "Requested pipeline version was not found.",
                    context={"entity_type": "pipeline_version"},
                )
            ver_rec = _to_version_record(ver_row)
            domain_ver = validate_persisted_pipeline_version_integrity(ver_rec)
            _validate_persisted_pipeline_approval_integrity(
                ver_rec,
                _pipeline_approval_decisions(session, ver_row.id),
            )
            if (
                expected_definition_fingerprint is not None
                and expected_definition_fingerprint != ver_rec.definition_fingerprint
            ):
                raise StateConflictError(
                    "Pipeline version definition_fingerprint does not match the reviewed version.",
                    context={"entity_type": "pipeline_version"},
                )

            current_status = ver_rec.approval_status
            require_valid_pipeline_approval_transition(current_status, target_status)

            dec_row = PipelineApprovalDecisionORM(
                id=decision_id,
                pipeline_id=ver_row.pipeline_id,
                version_id=ver_row.id,
                version_number=ver_row.version_number,
                definition_fingerprint=ver_row.definition_fingerprint,
                previous_status=current_status.value,
                new_status=target_status.value,
                explicit_confirmation=True,
                reason_code=reason_code,
                decision_note=decision_note,
                decided_by=decided_by,
                decided_at_utc=ts,
            )
            session.add(dec_row)
            session.flush()

            version_updates: dict[str, Any] = {"approval_status": target_status.value}
            if target_status == PipelineVersionApprovalStatus.APPROVED:
                version_updates["approval_decision_id"] = decision_id
                version_updates["approved_at_utc"] = ts
            elif target_status == PipelineVersionApprovalStatus.REJECTED:
                version_updates["rejected_at_utc"] = ts
            elif target_status == PipelineVersionApprovalStatus.RETIRED:
                version_updates["retired_at_utc"] = ts

            transitioned = session.connection().execute(
                update(PipelineVersionORM)
                .where(
                    PipelineVersionORM.id == vid_str,
                    PipelineVersionORM.approval_status == current_status.value,
                )
                .values(**version_updates)
            )
            if transitioned.rowcount != 1:
                raise StateConflictError(
                    "Pipeline version approval state changed concurrently.",
                    context={"entity_type": "pipeline_version"},
                )
            session.refresh(ver_row)

            pipe_row = session.get(PipelineORM, ver_row.pipeline_id)
            if pipe_row is not None:
                pipe_row.updated_at_utc = ts

            session.flush()
            return (
                _to_version_record(ver_row),
                domain_ver,
                _to_decision_record(dec_row),
            )
    except IntegrityError as exc:
        raise StateConflictError(
            "Concurrent approval decision conflict detected.",
            context={"entity_type": "pipeline_version"},
        ) from exc
    except SQLAlchemyError as exc:
        raise ServiceUnavailableError(
            "Failed to persist pipeline approval decision.",
            internal_detail=type(exc).__name__,
        ) from exc


def consume_pipeline_authorization_tx(
    session_factory: DbSessionFactory,
    *,
    auth_nonce_sha256: str,
    auth_token_sha256: str,
    pipeline_id: PipelineId,
    version_id: PipelineVersionId,
    version_number: int,
    definition_fingerprint: str,
    dataset_id: DatasetId,
    materialization_id: MaterializationId,
    input_artifact_id: ArtifactId,
    input_artifact_sha256: str,
    input_schema_fingerprint: str,
    output_schema_fingerprint: str,
    consumed_at_utc: dt.datetime,
    source_snapshot_id: SnapshotId,
    execution_id: ExecutionId,
) -> None:
    """Atomically verify approved version + dataset state & record single-use auth consumption."""
    ts = ensure_utc_datetime(consumed_at_utc)
    ds_str = str(dataset_id)
    mat_str = str(materialization_id)
    vid_str = str(version_id)
    if not isinstance(execution_id, ExecutionId):
        raise InvalidInputError("execution_id must be an ExecutionId.")

    try:
        with session_scope(session_factory) as session:
            session.connection().exec_driver_sql("BEGIN IMMEDIATE")
            blocked = session.scalar(
                select(DeletionOperationORM.id).where(
                    DeletionOperationORM.status == str(DeletionOperationStatus.RECOVERY_BLOCKED)
                )
            )
            if blocked is not None:
                raise DeletionRecoveryBlockedError(
                    "An unresolved deletion recovery operation blocks pipeline execution."
                )

            active_del = session.scalar(
                select(DeletionOperationORM).where(
                    DeletionOperationORM.dataset_id == ds_str,
                    DeletionOperationORM.status.notin_(("completed", "rolled_back")),
                )
            )
            if active_del is not None:
                raise DeletionInProgressError(
                    "Dataset is currently undergoing deletion; pipeline execution unavailable.",
                    context={"status": active_del.status},
                )

            if session.get(DatasetORM, ds_str) is None:
                raise ResourceNotFoundError(
                    "Target dataset was not found.",
                    context={"entity_type": "dataset"},
                )

            mat_row = session.get(ConnectorMaterializationORM, mat_str)
            if mat_row is None or mat_row.dataset_id != ds_str or mat_row.status != "succeeded":
                raise StateConflictError(
                    "Input materialization is missing or not succeeded.",
                    context={"entity_type": "materialization"},
                )
            if (
                mat_row.derived_artifact_id != str(input_artifact_id)
                or mat_row.derived_sha256_hex != input_artifact_sha256
            ):
                raise StateConflictError(
                    "Pipeline authorization does not match the materialization input artifact.",
                    context={"entity_type": "materialization"},
                )
            if mat_row.source_snapshot_id != str(source_snapshot_id):
                raise StateConflictError(
                    "Pipeline authorization does not match the source snapshot.",
                    context={"entity_type": "source_snapshot"},
                )
            snapshot_row = session.get(SourceSnapshotORM, str(source_snapshot_id))
            if snapshot_row is None or snapshot_row.dataset_id != ds_str:
                raise StateConflictError(
                    "Pipeline authorization source snapshot does not belong to the dataset.",
                    context={"entity_type": "source_snapshot"},
                )
            input_artifact_row = session.get(ArtifactORM, str(input_artifact_id))
            if (
                input_artifact_row is None
                or input_artifact_row.dataset_id != ds_str
                or input_artifact_row.sha256_hex != input_artifact_sha256
            ):
                raise StateConflictError(
                    "Pipeline authorization input artifact failed persisted "
                    "integrity verification.",
                    context={"entity_type": "artifact"},
                )

            ver_row = session.get(PipelineVersionORM, vid_str)
            if ver_row is None:
                raise ResourceNotFoundError(
                    "Pipeline version was not found.",
                    context={"entity_type": "pipeline_version"},
                )
            ver_rec = _to_version_record(ver_row)
            validate_persisted_pipeline_version_integrity(ver_rec)
            _validate_persisted_pipeline_approval_integrity(
                ver_rec,
                _pipeline_approval_decisions(session, ver_row.id),
            )
            if (
                ver_rec.pipeline_id != pipeline_id
                or ver_rec.version_number != version_number
                or ver_rec.definition_fingerprint != definition_fingerprint
            ):
                raise PipelineIntegrityFailedError(
                    "Pipeline authorization does not match persisted pipeline version identity."
                )
            if ver_rec.approval_status != PipelineVersionApprovalStatus.APPROVED:
                raise PipelineVersionNotApprovedError(
                    "Pipeline version is not in approved state.",
                    context={"approval_status": str(ver_rec.approval_status)},
                )

            existing = session.scalar(
                select(PipelineAuthorizationConsumptionORM).where(
                    or_(
                        PipelineAuthorizationConsumptionORM.auth_nonce_sha256 == auth_nonce_sha256,
                        PipelineAuthorizationConsumptionORM.auth_token_sha256 == auth_token_sha256,
                    )
                )
            )
            if existing is not None:
                raise PipelineAuthorizationConsumedError(
                    "Pipeline authorization token has already been consumed."
                )

            session.add(
                PipelineAuthorizationConsumptionORM(
                    auth_nonce_sha256=auth_nonce_sha256,
                    auth_token_sha256=auth_token_sha256,
                    pipeline_id=str(pipeline_id),
                    version_id=vid_str,
                    version_number=version_number,
                    definition_fingerprint=definition_fingerprint,
                    dataset_id=ds_str,
                    source_snapshot_id=mat_row.source_snapshot_id,
                    materialization_id=mat_str,
                    input_artifact_id=str(input_artifact_id),
                    input_artifact_sha256=input_artifact_sha256,
                    input_schema_fingerprint=input_schema_fingerprint,
                    output_schema_fingerprint=output_schema_fingerprint,
                    consumed_at_utc=ts,
                    execution_status="started",
                    execution_id=execution_id.value,
                )
            )
            session.flush()
    except IntegrityError as exc:
        raise PipelineAuthorizationConsumedError(
            "Pipeline authorization token has already been consumed."
        ) from exc
    except SQLAlchemyError as exc:
        raise ServiceUnavailableError(
            "Failed to record pipeline authorization consumption.",
            internal_detail=type(exc).__name__,
        ) from exc


def finish_pipeline_authorization_execution_tx(
    session_factory: DbSessionFactory,
    *,
    auth_nonce_sha256: str,
    finished_at_utc: dt.datetime,
    failure_code: str | None,
) -> None:
    """Persist a terminal execution outcome without reopening consumed authorization."""
    ts = ensure_utc_datetime(finished_at_utc)
    status = "failed" if failure_code is not None else "succeeded"
    try:
        with session_scope(session_factory) as session:
            result = session.connection().execute(
                update(PipelineAuthorizationConsumptionORM)
                .where(
                    PipelineAuthorizationConsumptionORM.auth_nonce_sha256 == auth_nonce_sha256,
                    PipelineAuthorizationConsumptionORM.execution_status.in_(
                        ("started", "running")
                    ),
                )
                .values(
                    execution_status=status,
                    execution_finished_at_utc=ts,
                    execution_failure_code=failure_code,
                )
            )
            if result.rowcount != 1:
                raise DataIntegrityError(
                    "Pipeline authorization execution outcome is missing or already finalized."
                )
    except SQLAlchemyError as exc:
        raise ServiceUnavailableError(
            "Failed to persist pipeline authorization execution outcome.",
            internal_detail=type(exc).__name__,
        ) from exc


def mark_pipeline_authorization_worker_started_tx(
    session_factory: DbSessionFactory,
    *,
    auth_nonce_sha256: str,
    execution_id: ExecutionId,
    worker_pid: int,
    worker_started_at_utc: dt.datetime,
) -> None:
    """Persist the supervised worker identity before accepting its execution result."""
    if (
        not isinstance(execution_id, ExecutionId)
        or isinstance(worker_pid, bool)
        or not isinstance(worker_pid, int)
        or worker_pid <= 0
    ):
        raise InvalidInputError("A valid execution ID and positive worker PID are required.")
    started_at = ensure_utc_datetime(worker_started_at_utc)
    try:
        with session_scope(session_factory) as session:
            result = session.connection().execute(
                update(PipelineAuthorizationConsumptionORM)
                .where(
                    PipelineAuthorizationConsumptionORM.auth_nonce_sha256 == auth_nonce_sha256,
                    PipelineAuthorizationConsumptionORM.execution_id == execution_id.value,
                    PipelineAuthorizationConsumptionORM.execution_status == "started",
                )
                .values(
                    execution_status="running",
                    worker_pid=worker_pid,
                    worker_started_at_utc=started_at,
                )
            )
            if result.rowcount != 1:
                raise DataIntegrityError(
                    "Pipeline authorization cannot transition to worker-running state."
                )
    except SQLAlchemyError as exc:
        raise ServiceUnavailableError(
            "Failed to persist pipeline worker startup.",
            internal_detail=type(exc).__name__,
        ) from exc


def list_incomplete_pipeline_authorization_executions_tx(
    session_factory: DbSessionFactory,
) -> tuple[IncompletePipelineExecutionRecord, ...]:
    """Read consumed authorizations that require startup lifecycle reconciliation."""
    try:
        with session_scope(session_factory) as session:
            rows = session.scalars(
                select(PipelineAuthorizationConsumptionORM)
                .where(
                    or_(
                        PipelineAuthorizationConsumptionORM.execution_status.in_(
                            ("started", "running")
                        ),
                        and_(
                            PipelineAuthorizationConsumptionORM.execution_status == "indeterminate",
                            PipelineAuthorizationConsumptionORM.execution_recovery_code
                            == "WORKER_ACTIVE_AFTER_PARENT_EXIT",
                        ),
                    )
                )
                .order_by(
                    PipelineAuthorizationConsumptionORM.consumed_at_utc,
                    PipelineAuthorizationConsumptionORM.auth_nonce_sha256,
                )
            ).all()
            return tuple(
                IncompletePipelineExecutionRecord(
                    auth_nonce_sha256=row.auth_nonce_sha256,
                    execution_id=ExecutionId(row.execution_id) if row.execution_id else None,
                    dataset_id=DatasetId(row.dataset_id),
                    execution_status=row.execution_status,
                    worker_pid=row.worker_pid,
                    execution_recovery_code=row.execution_recovery_code,
                )
                for row in rows
            )
    except SQLAlchemyError as exc:
        raise ServiceUnavailableError(
            "Failed to read incomplete pipeline execution lifecycle records.",
            internal_detail=type(exc).__name__,
        ) from exc


def reconcile_pipeline_authorization_execution_tx(
    session_factory: DbSessionFactory,
    *,
    auth_nonce_sha256: str,
    finished_at_utc: dt.datetime,
    failure_code: str,
    recovery_code: str | None,
    terminal_status: str,
) -> bool:
    """Close an interrupted execution once, without changing its consumed authorization."""
    if terminal_status not in {"failed", "indeterminate"}:
        raise InvalidInputError("Recovery may only persist failed or indeterminate outcomes.")
    if not failure_code or len(failure_code) > 64:
        raise InvalidInputError("A bounded execution failure code is required.")
    if terminal_status == "indeterminate" and (not recovery_code or len(recovery_code) > 64):
        raise InvalidInputError("Indeterminate recovery requires a bounded recovery code.")
    finished_at = ensure_utc_datetime(finished_at_utc)
    try:
        with session_scope(session_factory) as session:
            result = session.connection().execute(
                update(PipelineAuthorizationConsumptionORM)
                .where(
                    PipelineAuthorizationConsumptionORM.auth_nonce_sha256 == auth_nonce_sha256,
                    PipelineAuthorizationConsumptionORM.execution_status.in_(
                        ("started", "running")
                    ),
                )
                .values(
                    execution_status=terminal_status,
                    execution_finished_at_utc=finished_at,
                    execution_failure_code=failure_code,
                    execution_recovery_code=recovery_code,
                )
            )
            return result.rowcount == 1
    except SQLAlchemyError as exc:
        raise ServiceUnavailableError(
            "Failed to persist interrupted pipeline execution outcome.",
            internal_detail=type(exc).__name__,
        ) from exc


@dataclass(frozen=True, slots=True)
class PipelineRecoveryApprovalRecord:
    """Persisted immutable human-approved schema-drift recovery decision (Part 5.4)."""

    id: str
    pipeline_id: PipelineId
    version_id: PipelineVersionId
    version_number: int
    definition_fingerprint: str
    dataset_id: DatasetId
    source_snapshot_id: SnapshotId
    materialization_id: MaterializationId
    input_artifact_id: ArtifactId
    input_artifact_sha256: str
    expected_schema_fingerprint: str
    actual_schema_fingerprint: str
    drift_status: str
    proposed_mapping_json: str
    mapping_fingerprint: str
    status: str
    token_nonce_sha256: str | None
    explicit_confirmation: bool
    decided_by: str
    decision_note: str
    decided_at_utc: dt.datetime
    expires_at_utc: dt.datetime
    consumed_at_utc: dt.datetime | None
    consumed_execution_id: ExecutionId | None

    def to_canonical_dict(self) -> dict[str, Any]:
        return {
            "recovery_id": self.id,
            "pipeline_id": str(self.pipeline_id),
            "version_id": str(self.version_id),
            "version_number": self.version_number,
            "definition_fingerprint": self.definition_fingerprint,
            "dataset_id": str(self.dataset_id),
            "source_snapshot_id": str(self.source_snapshot_id),
            "materialization_id": str(self.materialization_id),
            "input_artifact_id": str(self.input_artifact_id),
            "input_artifact_sha256": self.input_artifact_sha256,
            "expected_schema_fingerprint": self.expected_schema_fingerprint,
            "actual_schema_fingerprint": self.actual_schema_fingerprint,
            "drift_status": self.drift_status,
            "proposed_mapping": json.loads(self.proposed_mapping_json),
            "mapping_fingerprint": self.mapping_fingerprint,
            "status": self.status,
            "explicit_confirmation": self.explicit_confirmation,
            "decided_by": self.decided_by,
            "decision_note": self.decision_note,
            "decided_at_utc": self.decided_at_utc.astimezone(dt.UTC).isoformat(),
            "expires_at_utc": self.expires_at_utc.astimezone(dt.UTC).isoformat(),
            "consumed_at_utc": (
                self.consumed_at_utc.astimezone(dt.UTC).isoformat()
                if self.consumed_at_utc is not None
                else None
            ),
            "consumed_execution_id": (
                str(self.consumed_execution_id) if self.consumed_execution_id is not None else None
            ),
        }


def _to_recovery_record(row: PipelineRecoveryApprovalORM) -> PipelineRecoveryApprovalRecord:
    return PipelineRecoveryApprovalRecord(
        id=row.id,
        pipeline_id=PipelineId(row.pipeline_id),
        version_id=PipelineVersionId(row.version_id),
        version_number=int(row.version_number),
        definition_fingerprint=row.definition_fingerprint,
        dataset_id=DatasetId(row.dataset_id),
        source_snapshot_id=SnapshotId(row.source_snapshot_id),
        materialization_id=MaterializationId(row.materialization_id),
        input_artifact_id=ArtifactId(row.input_artifact_id),
        input_artifact_sha256=row.input_artifact_sha256,
        expected_schema_fingerprint=row.expected_schema_fingerprint,
        actual_schema_fingerprint=row.actual_schema_fingerprint,
        drift_status=row.drift_status,
        proposed_mapping_json=row.proposed_mapping_json,
        mapping_fingerprint=row.mapping_fingerprint,
        status=row.status,
        token_nonce_sha256=row.token_nonce_sha256,
        explicit_confirmation=bool(row.explicit_confirmation),
        decided_by=row.decided_by,
        decision_note=row.decision_note,
        decided_at_utc=ensure_utc_datetime(row.decided_at_utc),
        expires_at_utc=ensure_utc_datetime(row.expires_at_utc),
        consumed_at_utc=(
            ensure_utc_datetime(row.consumed_at_utc) if row.consumed_at_utc is not None else None
        ),
        consumed_execution_id=(
            ExecutionId(row.consumed_execution_id)
            if row.consumed_execution_id is not None
            else None
        ),
    )


def record_recovery_approval_tx(
    session_factory: DbSessionFactory,
    *,
    recovery_id: str,
    pipeline_id: PipelineId,
    version_id: PipelineVersionId,
    version_number: int,
    definition_fingerprint: str,
    dataset_id: DatasetId,
    source_snapshot_id: SnapshotId,
    materialization_id: MaterializationId,
    input_artifact_id: ArtifactId,
    input_artifact_sha256: str,
    expected_schema_fingerprint: str,
    actual_schema_fingerprint: str,
    drift_status: str,
    proposed_mapping_json: str,
    mapping_fingerprint: str,
    status: str,
    token_nonce_sha256: str | None,
    explicit_confirmation: bool,
    decided_by: str,
    decision_note: str,
    decided_at_utc: dt.datetime,
    expires_at_utc: dt.datetime,
) -> PipelineRecoveryApprovalRecord:
    """Persist an immutable human recovery decision (approve or reject)."""
    if status not in {"approved", "rejected"}:
        raise InvalidInputError("Initial recovery decision status must be approved or rejected.")
    decided_at = ensure_utc_datetime(decided_at_utc)
    expires_at = ensure_utc_datetime(expires_at_utc)
    try:
        with session_scope(session_factory) as session:
            existing = session.get(PipelineRecoveryApprovalORM, recovery_id)
            if existing is not None:
                if (
                    existing.status == status
                    and existing.dataset_id == dataset_id.value
                    and existing.version_id == version_id.value
                    and existing.materialization_id == materialization_id.value
                    and existing.input_artifact_sha256 == input_artifact_sha256
                    and existing.mapping_fingerprint == mapping_fingerprint
                    and existing.decided_by == decided_by
                ):
                    return _to_recovery_record(existing)
                raise StateConflictError(
                    "A conflicting recovery decision already exists for this recovery_id."
                )
            row = PipelineRecoveryApprovalORM(
                id=recovery_id,
                pipeline_id=pipeline_id.value,
                version_id=version_id.value,
                version_number=version_number,
                definition_fingerprint=definition_fingerprint,
                dataset_id=dataset_id.value,
                source_snapshot_id=source_snapshot_id.value,
                materialization_id=materialization_id.value,
                input_artifact_id=input_artifact_id.value,
                input_artifact_sha256=input_artifact_sha256,
                expected_schema_fingerprint=expected_schema_fingerprint,
                actual_schema_fingerprint=actual_schema_fingerprint,
                drift_status=drift_status,
                proposed_mapping_json=proposed_mapping_json,
                mapping_fingerprint=mapping_fingerprint,
                status=status,
                token_nonce_sha256=token_nonce_sha256,
                explicit_confirmation=explicit_confirmation,
                decided_by=decided_by,
                decision_note=decision_note,
                decided_at_utc=decided_at,
                expires_at_utc=expires_at,
                consumed_at_utc=None,
                consumed_execution_id=None,
            )
            session.add(row)
            session.flush()
            return _to_recovery_record(row)
    except IntegrityError as exc:
        raise StateConflictError(
            "Recovery approval conflicts with existing binding or token nonce."
        ) from exc


def get_recovery_approval_tx(
    session_factory: DbSessionFactory,
    *,
    recovery_id: str,
) -> PipelineRecoveryApprovalRecord | None:
    """Read one persisted human recovery decision by ID."""
    with session_scope(session_factory) as session:
        row = session.get(PipelineRecoveryApprovalORM, recovery_id)
        return _to_recovery_record(row) if row is not None else None


def consume_recovery_approval_tx(
    session_factory: DbSessionFactory,
    *,
    recovery_id: str,
    token_nonce_sha256: str,
    execution_id: ExecutionId,
    now_utc: dt.datetime,
) -> PipelineRecoveryApprovalRecord:
    """Atomically consume an approved, unexpired recovery decision exactly once."""
    now = ensure_utc_datetime(now_utc)
    with session_scope(session_factory) as session:
        row = session.get(PipelineRecoveryApprovalORM, recovery_id)
        if row is None:
            raise ResourceNotFoundError(
                "Requested recovery approval was not found.",
                context={"entity_type": "recovery_approval"},
            )
        if row.token_nonce_sha256 != token_nonce_sha256:
            raise StateConflictError("Recovery approval token nonce does not match record.")
        if row.status == "approved" and now >= ensure_utc_datetime(row.expires_at_utc):
            session.execute(
                update(PipelineRecoveryApprovalORM)
                .where(
                    PipelineRecoveryApprovalORM.id == recovery_id,
                    PipelineRecoveryApprovalORM.status == "approved",
                )
                .values(status="expired")
            )
            session.flush()
            raise StateConflictError(
                "Recovery approval has expired.",
                context={"recovery_id": recovery_id, "status": "expired"},
            )
        res = session.connection().execute(
            update(PipelineRecoveryApprovalORM)
            .where(
                PipelineRecoveryApprovalORM.id == recovery_id,
                PipelineRecoveryApprovalORM.status == "approved",
                PipelineRecoveryApprovalORM.token_nonce_sha256 == token_nonce_sha256,
            )
            .values(
                status="consumed",
                consumed_at_utc=now,
                consumed_execution_id=execution_id.value,
            )
        )
        if res.rowcount != 1:
            raise StateConflictError(
                "Recovery approval is not available for consumption (already used, rejected, "
                "or expired).",
                context={"recovery_id": recovery_id, "status": row.status},
            )
        session.expire_all()
        updated = session.get(PipelineRecoveryApprovalORM, recovery_id)
        assert updated is not None
        return _to_recovery_record(updated)


def expire_recovery_approval_tx(
    session_factory: DbSessionFactory,
    *,
    recovery_id: str,
) -> bool:
    """Mark an approved recovery record expired (idempotent if already terminal)."""
    with session_scope(session_factory) as session:
        res = session.connection().execute(
            update(PipelineRecoveryApprovalORM)
            .where(
                PipelineRecoveryApprovalORM.id == recovery_id,
                PipelineRecoveryApprovalORM.status == "approved",
            )
            .values(status="expired")
        )
        return res.rowcount == 1
