"""SQLite repository and atomic deletion transactions for Part 2.4.2 durable deletion."""

from __future__ import annotations

import datetime as dt
from collections.abc import Callable, Sequence
from dataclasses import dataclass
from typing import Any, cast

from sqlalchemy import CursorResult, delete, func, select, text
from sqlalchemy.exc import IntegrityError, SQLAlchemyError

from lighthouse_engine.domain.deletion import (
    ArtifactTransferState,
    DeletionEligibility,
    DeletionOperationStatus,
    validate_deletion_transition,
)
from lighthouse_engine.domain.identifiers import DatasetId, DeletionOperationId
from lighthouse_engine.domain.models import ensure_utc_datetime
from lighthouse_engine.errors import (
    DataIntegrityError,
    DeletionAuthorizationConsumedError,
    DeletionInProgressError,
    DeletionRecoveryBlockedError,
    ServiceUnavailableError,
    StateConflictError,
)
from lighthouse_engine.infrastructure.database.engine import DbSessionFactory, session_scope
from lighthouse_engine.infrastructure.database.models import (
    ArtifactORM,
    ConnectorMaterializationORM,
    DatasetORM,
    DeletionOperationArtifactORM,
    DeletionOperationORM,
    IngestionRecordORM,
    PipelineAuthorizationConsumptionORM,
    PipelineExecutionEvidenceORM,
    PipelineRecoveryApprovalORM,
    ProfilingRecordORM,
    QualityAssessmentRecordORM,
    RecommendationSetRecordORM,
    SourceSnapshotORM,
    TransformationAuthorizationConsumptionORM,
    TransformationExecutionORM,
)


@dataclass(frozen=True, slots=True)
class DeletionOperationRecord:
    """Immutable durable deletion journal record."""

    id: DeletionOperationId
    dataset_id: str
    operation_version: int
    plan_fingerprint: str
    auth_nonce_sha256: str
    auth_token_sha256: str | None
    status: DeletionOperationStatus
    eligibility: DeletionEligibility
    staging_relpath: str | None
    expected_snapshot_count: int
    expected_ingestion_count: int
    expected_materialization_count: int
    expected_artifact_count: int
    deleted_snapshot_count: int
    deleted_ingestion_count: int
    deleted_materialization_count: int
    deleted_artifact_count: int
    purged_file_count: int
    missing_file_count: int
    restored_file_count: int
    metadata_committed: bool
    error_code: str | None
    created_at_utc: dt.datetime
    updated_at_utc: dt.datetime
    completed_at_utc: dt.datetime | None


@dataclass(frozen=True, slots=True)
class DeletionOperationArtifactRecord:
    """Immutable per-artifact recovery checkpoint within a deletion journal."""

    id: str
    operation_id: DeletionOperationId
    artifact_id: str
    dataset_id: str
    category: str
    original_relpath: str
    staging_relpath: str
    expected_byte_size: int
    initial_safety_status: str
    file_device_id: str | None
    file_inode: str | None
    transfer_state: ArtifactTransferState


@dataclass(frozen=True, slots=True)
class PlannedDeletionArtifactInput:
    """Validated per-artifact inventory entry registered into a deletion journal."""

    record_id: str
    artifact_id: str
    dataset_id: str
    category: str
    original_relpath: str
    staging_relpath: str
    expected_byte_size: int
    initial_safety_status: str
    transfer_state: ArtifactTransferState


@dataclass(frozen=True, slots=True)
class AmbiguousCommitAssessment:
    """Authoritative post-error DB check distinguishing committed vs rolled-back metadata."""

    outcome: str  # "committed" | "rolled_back" | "ambiguous"
    operation: DeletionOperationRecord | None
    dataset_exists: bool


def _to_op_record(row: DeletionOperationORM) -> DeletionOperationRecord:
    return DeletionOperationRecord(
        id=DeletionOperationId(row.id),
        dataset_id=row.dataset_id,
        operation_version=int(row.operation_version),
        plan_fingerprint=row.plan_fingerprint,
        auth_nonce_sha256=row.auth_nonce_sha256,
        auth_token_sha256=row.auth_token_sha256,
        status=DeletionOperationStatus(row.status),
        eligibility=DeletionEligibility(row.eligibility),
        staging_relpath=row.staging_relpath,
        expected_snapshot_count=int(row.expected_snapshot_count),
        expected_ingestion_count=int(row.expected_ingestion_count),
        expected_materialization_count=int(row.expected_materialization_count),
        expected_artifact_count=int(row.expected_artifact_count),
        deleted_snapshot_count=int(row.deleted_snapshot_count),
        deleted_ingestion_count=int(row.deleted_ingestion_count),
        deleted_materialization_count=int(row.deleted_materialization_count),
        deleted_artifact_count=int(row.deleted_artifact_count),
        purged_file_count=int(row.purged_file_count),
        missing_file_count=int(row.missing_file_count),
        restored_file_count=int(row.restored_file_count),
        metadata_committed=bool(row.metadata_committed),
        error_code=row.error_code,
        created_at_utc=ensure_utc_datetime(row.created_at_utc),
        updated_at_utc=ensure_utc_datetime(row.updated_at_utc),
        completed_at_utc=(
            ensure_utc_datetime(row.completed_at_utc) if row.completed_at_utc is not None else None
        ),
    )


def _to_op_artifact_record(row: DeletionOperationArtifactORM) -> DeletionOperationArtifactRecord:
    return DeletionOperationArtifactRecord(
        id=row.id,
        operation_id=DeletionOperationId(row.operation_id),
        artifact_id=row.artifact_id,
        dataset_id=row.dataset_id,
        category=row.category,
        original_relpath=row.original_relpath,
        staging_relpath=row.staging_relpath,
        expected_byte_size=int(row.expected_byte_size),
        initial_safety_status=row.initial_safety_status,
        file_device_id=row.file_device_id,
        file_inode=row.file_inode,
        transfer_state=ArtifactTransferState(row.transfer_state),
    )


def _chunked(values: Sequence[str], size: int = 400) -> list[list[str]]:
    return [list(values[i : i + size]) for i in range(0, len(values), size)]


def create_authorized_deletion_operation_tx(
    session_factory: DbSessionFactory,
    *,
    operation_id: DeletionOperationId,
    dataset_id: DatasetId,
    plan_fingerprint: str,
    auth_nonce_sha256: str,
    auth_token_sha256: str,
    eligibility: DeletionEligibility,
    staging_relpath: str,
    expected_snapshot_count: int,
    expected_ingestion_count: int,
    expected_materialization_count: int,
    expected_artifact_count: int,
    artifacts: Sequence[PlannedDeletionArtifactInput],
    now_utc: dt.datetime,
) -> tuple[DeletionOperationRecord, bool]:
    """Durably consume authorization nonce and register deletion journal intent in SQLite.

    Returns (record, created_new). If the same authorization nonce already exists for the same
    (dataset_id, plan_fingerprint), returns (existing_record, False) for idempotent replay.
    """
    ts = ensure_utc_datetime(now_utc)
    ds_str = str(dataset_id)

    try:
        with session_scope(session_factory) as session:
            blocked_any = session.scalar(
                select(DeletionOperationORM.id).where(
                    DeletionOperationORM.status == str(DeletionOperationStatus.RECOVERY_BLOCKED)
                )
            )
            if blocked_any is not None:
                raise DeletionRecoveryBlockedError(
                    "An unresolved deletion recovery operation blocks new deletion executions."
                )

            existing_by_nonce = session.scalar(
                select(DeletionOperationORM).where(
                    DeletionOperationORM.auth_nonce_sha256 == auth_nonce_sha256
                )
            )
            if existing_by_nonce is not None:
                if (
                    existing_by_nonce.dataset_id != ds_str
                    or existing_by_nonce.plan_fingerprint != plan_fingerprint
                ):
                    raise DeletionAuthorizationConsumedError(
                        "Deletion authorization has already been consumed."
                    )
                return _to_op_record(existing_by_nonce), False

            active_for_ds = session.scalar(
                select(DeletionOperationORM).where(
                    DeletionOperationORM.dataset_id == ds_str,
                    DeletionOperationORM.status.notin_(("completed", "rolled_back")),
                )
            )
            if active_for_ds is not None:
                raise DeletionInProgressError(
                    "Another active deletion operation already exists for this dataset.",
                    context={"status": active_for_ds.status},
                )

            row = DeletionOperationORM(
                id=str(operation_id),
                dataset_id=ds_str,
                operation_version=1,
                plan_fingerprint=plan_fingerprint,
                auth_nonce_sha256=auth_nonce_sha256,
                auth_token_sha256=auth_token_sha256,
                status=str(DeletionOperationStatus.AUTHORIZED),
                eligibility=str(eligibility),
                staging_relpath=staging_relpath,
                expected_snapshot_count=expected_snapshot_count,
                expected_ingestion_count=expected_ingestion_count,
                expected_materialization_count=expected_materialization_count,
                expected_artifact_count=expected_artifact_count,
                deleted_snapshot_count=0,
                deleted_ingestion_count=0,
                deleted_materialization_count=0,
                deleted_artifact_count=0,
                purged_file_count=0,
                missing_file_count=0,
                restored_file_count=0,
                metadata_committed=False,
                error_code=None,
                created_at_utc=ts,
                updated_at_utc=ts,
                completed_at_utc=None,
            )
            session.add(row)
            session.flush()

            for item in artifacts:
                session.add(
                    DeletionOperationArtifactORM(
                        id=item.record_id,
                        operation_id=str(operation_id),
                        artifact_id=item.artifact_id,
                        dataset_id=item.dataset_id,
                        category=item.category,
                        original_relpath=item.original_relpath,
                        staging_relpath=item.staging_relpath,
                        expected_byte_size=item.expected_byte_size,
                        initial_safety_status=item.initial_safety_status,
                        file_device_id=None,
                        file_inode=None,
                        transfer_state=str(item.transfer_state),
                    )
                )
            session.flush()
            return _to_op_record(row), True
    except IntegrityError as exc:
        existing = lookup_deletion_operation_by_nonce_sha256_tx(session_factory, auth_nonce_sha256)
        if existing is not None:
            if existing.dataset_id == ds_str and existing.plan_fingerprint == plan_fingerprint:
                return existing, False
            raise DeletionAuthorizationConsumedError(
                "Deletion authorization has already been consumed."
            ) from exc
        raise DeletionInProgressError(
            "Another active deletion operation conflicts with this request."
        ) from exc
    except SQLAlchemyError as exc:
        raise ServiceUnavailableError(
            "Database error recording deletion authorization.",
            internal_detail=type(exc).__name__,
        ) from exc


def lookup_deletion_operation_by_nonce_sha256_tx(
    session_factory: DbSessionFactory,
    auth_nonce_sha256: str,
) -> DeletionOperationRecord | None:
    """Fetch a durable deletion operation by its hashed authorization nonce."""
    with session_scope(session_factory) as session:
        row = session.scalar(
            select(DeletionOperationORM).where(
                DeletionOperationORM.auth_nonce_sha256 == auth_nonce_sha256
            )
        )
        return _to_op_record(row) if row is not None else None


def lookup_deletion_operation_by_token_sha256_tx(
    session_factory: DbSessionFactory,
    auth_token_sha256: str,
) -> DeletionOperationRecord | None:
    """Fetch a durable deletion operation by the exact complete-token digest."""
    with session_scope(session_factory) as session:
        row = session.scalar(
            select(DeletionOperationORM).where(
                DeletionOperationORM.auth_token_sha256 == auth_token_sha256
            )
        )
        return _to_op_record(row) if row is not None else None


def get_deletion_operation_tx(
    session_factory: DbSessionFactory,
    operation_id: DeletionOperationId,
) -> DeletionOperationRecord | None:
    """Fetch a durable deletion operation record by ID."""
    with session_scope(session_factory) as session:
        row = session.get(DeletionOperationORM, str(operation_id))
        return _to_op_record(row) if row is not None else None


def list_deletion_operation_artifacts_tx(
    session_factory: DbSessionFactory,
    operation_id: DeletionOperationId,
) -> tuple[DeletionOperationArtifactRecord, ...]:
    """Return ordered per-artifact recovery inventory for an operation."""
    with session_scope(session_factory) as session:
        rows = session.scalars(
            select(DeletionOperationArtifactORM)
            .where(DeletionOperationArtifactORM.operation_id == str(operation_id))
            .order_by(DeletionOperationArtifactORM.artifact_id.asc())
        ).all()
        return tuple(_to_op_artifact_record(r) for r in rows)


def list_incomplete_deletion_operations_tx(
    session_factory: DbSessionFactory,
) -> tuple[DeletionOperationRecord, ...]:
    """List all deletion operations not yet in a clean completed/rolled_back state."""
    with session_scope(session_factory) as session:
        rows = session.scalars(
            select(DeletionOperationORM)
            .where(DeletionOperationORM.status.notin_(("completed", "rolled_back")))
            .order_by(DeletionOperationORM.created_at_utc.asc(), DeletionOperationORM.id.asc())
        ).all()
        return tuple(_to_op_record(r) for r in rows)


def transition_deletion_operation_tx(
    session_factory: DbSessionFactory,
    operation_id: DeletionOperationId,
    *,
    target_status: DeletionOperationStatus,
    now_utc: dt.datetime,
    error_code: str | None = None,
    purged_file_count: int | None = None,
    missing_file_count: int | None = None,
    restored_file_count: int | None = None,
) -> DeletionOperationRecord:
    """Atomically validate and persist a state machine transition for a deletion operation."""
    ts = ensure_utc_datetime(now_utc)
    with session_scope(session_factory) as session:
        row = session.get(DeletionOperationORM, str(operation_id))
        if row is None:
            raise StateConflictError("Deletion operation was not found.")
        current = DeletionOperationStatus(row.status)
        if current != target_status:
            validate_deletion_transition(current, target_status)
            row.status = str(target_status)
        if error_code is not None:
            row.error_code = error_code
        if purged_file_count is not None:
            row.purged_file_count = purged_file_count
        if missing_file_count is not None:
            row.missing_file_count = missing_file_count
        if restored_file_count is not None:
            row.restored_file_count = restored_file_count
        row.updated_at_utc = ts
        session.flush()
        return _to_op_record(row)


def update_deletion_artifact_transfer_tx(
    session_factory: DbSessionFactory,
    *,
    operation_id: DeletionOperationId,
    artifact_id: str,
    transfer_state: ArtifactTransferState,
    file_device_id: str | None = None,
    file_inode: str | None = None,
) -> None:
    """Persist per-artifact staging/rollback/purge checkpoint state and file identity."""
    with session_scope(session_factory) as session:
        row = session.scalar(
            select(DeletionOperationArtifactORM).where(
                DeletionOperationArtifactORM.operation_id == str(operation_id),
                DeletionOperationArtifactORM.artifact_id == artifact_id,
            )
        )
        if row is None:
            raise StateConflictError("Deletion artifact inventory entry was not found.")
        row.transfer_state = str(transfer_state)
        if file_device_id is not None:
            row.file_device_id = file_device_id
        if file_inode is not None:
            row.file_inode = file_inode
        session.flush()


def commit_dataset_metadata_deletion_tx(
    session_factory: DbSessionFactory,
    *,
    operation_id: DeletionOperationId,
    dataset_id: DatasetId,
    expected_plan_fingerprint: str,
    materialization_ids: Sequence[str],
    ingestion_ids: Sequence[str],
    snapshot_ids: Sequence[str],
    artifact_ids: Sequence[str],
    profile_ids: Sequence[str] = (),
    quality_assessment_ids: Sequence[str] = (),
    transformation_execution_ids: Sequence[str] = (),
    expected_transformation_auth_count: int | None = None,
    expected_pipeline_auth_count: int | None = None,
    pipeline_auth_ids: Sequence[str] | None = None,
    recommendation_set_ids: Sequence[str] = (),
    now_utc: dt.datetime,
    before_commit_hook: Callable[[str], None] | None = None,
) -> DeletionOperationRecord:
    """Delete dataset metadata in exact FK dependency order + commit journal metadata_committed."""
    ts = ensure_utc_datetime(now_utc)
    ds_str = str(dataset_id)

    with session_scope(session_factory) as session:
        fk_enabled = session.execute(text("PRAGMA foreign_keys")).scalar_one()
        if int(fk_enabled) != 1:
            raise DataIntegrityError("SQLite foreign_keys enforcement is disabled.")

        op_row = session.get(DeletionOperationORM, str(operation_id))
        if op_row is None:
            raise StateConflictError("Deletion operation was not found.")
        if (
            op_row.status != str(DeletionOperationStatus.STAGED)
            or op_row.metadata_committed
            or op_row.dataset_id != ds_str
            or op_row.plan_fingerprint != expected_plan_fingerprint
        ):
            raise StateConflictError(
                "Deletion operation is not ready for transactional metadata deletion.",
                context={"status": op_row.status},
            )

        ds_row = session.get(DatasetORM, ds_str)
        if ds_row is None:
            raise StateConflictError("Target dataset row is already missing before commit.")

        # Verify current DB entity counts match authorized plan before deleting anything
        actual_mat_count = int(
            session.scalar(
                select(func.count(ConnectorMaterializationORM.id)).where(
                    ConnectorMaterializationORM.dataset_id == ds_str
                )
            )
            or 0
        )
        actual_ing_count = int(
            session.scalar(
                select(func.count(IngestionRecordORM.id)).where(
                    IngestionRecordORM.dataset_id == ds_str
                )
            )
            or 0
        )
        actual_snap_count = int(
            session.scalar(
                select(func.count(SourceSnapshotORM.id)).where(
                    SourceSnapshotORM.dataset_id == ds_str
                )
            )
            or 0
        )
        actual_art_count = int(
            session.scalar(
                select(func.count(ArtifactORM.id)).where(ArtifactORM.dataset_id == ds_str)
            )
            or 0
        )
        actual_profile_count = int(
            session.scalar(
                select(func.count(ProfilingRecordORM.id)).where(
                    ProfilingRecordORM.dataset_id == ds_str
                )
            )
            or 0
        )
        actual_qa_count = int(
            session.scalar(
                select(func.count(QualityAssessmentRecordORM.id)).where(
                    QualityAssessmentRecordORM.dataset_id == ds_str
                )
            )
            or 0
        )
        actual_tx_count = int(
            session.scalar(
                select(func.count(TransformationExecutionORM.id)).where(
                    TransformationExecutionORM.dataset_id == ds_str
                )
            )
            or 0
        )
        actual_tx_auth_count = int(
            session.scalar(
                select(
                    func.count(TransformationAuthorizationConsumptionORM.auth_nonce_sha256)
                ).where(TransformationAuthorizationConsumptionORM.dataset_id == ds_str)
            )
            or 0
        )
        actual_rec_count = int(
            session.scalar(
                select(func.count(RecommendationSetRecordORM.id)).where(
                    RecommendationSetRecordORM.dataset_id == ds_str
                )
            )
            or 0
        )
        actual_pipeline_auth_ids = tuple(
            sorted(
                str(v)
                for v in session.scalars(
                    select(PipelineAuthorizationConsumptionORM.auth_nonce_sha256).where(
                        PipelineAuthorizationConsumptionORM.dataset_id == ds_str
                    )
                ).all()
            )
        )
        actual_pipeline_auth_count = len(actual_pipeline_auth_ids)
        planned_pipeline_auth_ids = (
            actual_pipeline_auth_ids
            if pipeline_auth_ids is None
            else tuple(sorted(str(v) for v in pipeline_auth_ids))
        )

        if (
            actual_mat_count != len(materialization_ids)
            or actual_ing_count != len(ingestion_ids)
            or actual_snap_count != len(snapshot_ids)
            or actual_art_count != len(artifact_ids)
            or actual_profile_count != len(profile_ids)
            or actual_qa_count != len(quality_assessment_ids)
            or actual_tx_count != len(transformation_execution_ids)
            or (
                expected_transformation_auth_count is not None
                and actual_tx_auth_count != expected_transformation_auth_count
            )
            or (
                expected_pipeline_auth_count is not None
                and actual_pipeline_auth_count != expected_pipeline_auth_count
            )
            or actual_rec_count != len(recommendation_set_ids)
        ):
            raise StateConflictError("Database dependency counts changed prior to deletion commit.")
        if pipeline_auth_ids is not None and actual_pipeline_auth_ids != planned_pipeline_auth_ids:
            raise StateConflictError(
                "Pipeline authorization identities changed prior to deletion commit."
            )

        # 0a. recommendation sets (leaf dependents on quality assessments & profiling records)
        del_rec = 0
        for chunk in _chunked(recommendation_set_ids):
            res = cast(
                CursorResult[Any],
                session.execute(
                    delete(RecommendationSetRecordORM).where(
                        RecommendationSetRecordORM.dataset_id == ds_str,
                        RecommendationSetRecordORM.id.in_(chunk),
                    )
                ),
            )
            del_rec += int(res.rowcount or 0)
        if del_rec != len(recommendation_set_ids):
            raise StateConflictError("Recommendation set deletion affected unexpected row count.")

        # 0a. pipeline execution evidence & recovery approvals (leaf dependents)
        session.execute(
            delete(PipelineExecutionEvidenceORM).where(
                PipelineExecutionEvidenceORM.dataset_id == ds_str
            )
        )
        session.execute(
            delete(PipelineRecoveryApprovalORM).where(
                PipelineRecoveryApprovalORM.dataset_id == ds_str
            )
        )

        # 0b. transformation & pipeline authorizations + transformation executions (leaf dependents)
        del_pipe_auth = 0
        for chunk in _chunked(planned_pipeline_auth_ids):
            res_pipe_auth = cast(
                CursorResult[Any],
                session.execute(
                    delete(PipelineAuthorizationConsumptionORM).where(
                        PipelineAuthorizationConsumptionORM.dataset_id == ds_str,
                        PipelineAuthorizationConsumptionORM.auth_nonce_sha256.in_(chunk),
                    )
                ),
            )
            del_pipe_auth += int(res_pipe_auth.rowcount or 0)
        if del_pipe_auth != len(planned_pipeline_auth_ids):
            raise StateConflictError(
                "Pipeline authorization deletion affected unexpected row count."
            )
        res_tx_auth = cast(
            CursorResult[Any],
            session.execute(
                delete(TransformationAuthorizationConsumptionORM).where(
                    TransformationAuthorizationConsumptionORM.dataset_id == ds_str
                )
            ),
        )
        if int(res_tx_auth.rowcount or 0) != actual_tx_auth_count:
            raise StateConflictError(
                "Transformation authorization deletion affected unexpected row count."
            )
        del_tx = 0
        for chunk in _chunked(transformation_execution_ids):
            res = cast(
                CursorResult[Any],
                session.execute(
                    delete(TransformationExecutionORM).where(
                        TransformationExecutionORM.dataset_id == ds_str,
                        TransformationExecutionORM.id.in_(chunk),
                    )
                ),
            )
            del_tx += int(res.rowcount or 0)
        if del_tx != len(transformation_execution_ids):
            raise StateConflictError(
                "Transformation execution deletion affected unexpected row count."
            )

        # 1. quality assessment records (leaf dependents on profiling_records)
        del_qa = 0
        for chunk in _chunked(quality_assessment_ids):
            res = cast(
                CursorResult[Any],
                session.execute(
                    delete(QualityAssessmentRecordORM).where(
                        QualityAssessmentRecordORM.dataset_id == ds_str,
                        QualityAssessmentRecordORM.id.in_(chunk),
                    )
                ),
            )
            del_qa += int(res.rowcount or 0)
        if del_qa != len(quality_assessment_ids):
            raise StateConflictError(
                "Quality assessment record deletion affected unexpected row count."
            )

        # 2. profiling records
        del_profile = 0
        for chunk in _chunked(profile_ids):
            res = cast(
                CursorResult[Any],
                session.execute(
                    delete(ProfilingRecordORM).where(
                        ProfilingRecordORM.dataset_id == ds_str,
                        ProfilingRecordORM.id.in_(chunk),
                    )
                ),
            )
            del_profile += int(res.rowcount or 0)
        if del_profile != len(profile_ids):
            raise StateConflictError("Profiling record deletion affected unexpected row count.")

        # 2. connector_materializations (succeeded + failed)
        del_mat = 0
        for chunk in _chunked(materialization_ids):
            res = cast(
                CursorResult[Any],
                session.execute(
                    delete(ConnectorMaterializationORM).where(
                        ConnectorMaterializationORM.dataset_id == ds_str,
                        ConnectorMaterializationORM.id.in_(chunk),
                    )
                ),
            )
            del_mat += int(res.rowcount or 0)
        if del_mat != len(materialization_ids):
            raise StateConflictError("Materialization deletion affected unexpected row count.")

        # 2. ingestion_records
        del_ing = 0
        for chunk in _chunked(ingestion_ids):
            res = cast(
                CursorResult[Any],
                session.execute(
                    delete(IngestionRecordORM).where(
                        IngestionRecordORM.dataset_id == ds_str,
                        IngestionRecordORM.id.in_(chunk),
                    )
                ),
            )
            del_ing += int(res.rowcount or 0)
        if del_ing != len(ingestion_ids):
            raise StateConflictError("Ingestion record deletion affected unexpected row count.")

        # 3. source_snapshots
        del_snap = 0
        for chunk in _chunked(snapshot_ids):
            res = cast(
                CursorResult[Any],
                session.execute(
                    delete(SourceSnapshotORM).where(
                        SourceSnapshotORM.dataset_id == ds_str,
                        SourceSnapshotORM.id.in_(chunk),
                    )
                ),
            )
            del_snap += int(res.rowcount or 0)
        if del_snap != len(snapshot_ids):
            raise StateConflictError("Source snapshot deletion affected unexpected row count.")

        # 4. artifacts
        del_art = 0
        for chunk in _chunked(artifact_ids):
            res = cast(
                CursorResult[Any],
                session.execute(
                    delete(ArtifactORM).where(
                        ArtifactORM.dataset_id == ds_str,
                        ArtifactORM.id.in_(chunk),
                    )
                ),
            )
            del_art += int(res.rowcount or 0)
        if del_art != len(artifact_ids):
            raise StateConflictError("Artifact deletion affected unexpected row count.")

        # 5. datasets root row
        res_ds = cast(
            CursorResult[Any],
            session.execute(delete(DatasetORM).where(DatasetORM.id == ds_str)),
        )
        if int(res_ds.rowcount or 0) != 1:
            raise StateConflictError("Dataset deletion affected unexpected row count.")

        validate_deletion_transition(
            DeletionOperationStatus(op_row.status),
            DeletionOperationStatus.METADATA_COMMITTED,
        )
        op_row.status = str(DeletionOperationStatus.METADATA_COMMITTED)
        op_row.metadata_committed = True
        op_row.deleted_materialization_count = del_mat
        op_row.deleted_ingestion_count = del_ing
        op_row.deleted_snapshot_count = del_snap
        op_row.deleted_artifact_count = del_art
        op_row.updated_at_utc = ts
        session.flush()

        if callable(before_commit_hook):
            before_commit_hook("during_metadata_transaction_before_commit")

        return _to_op_record(op_row)


def inspect_ambiguous_deletion_commit_tx(
    session_factory: DbSessionFactory,
    *,
    operation_id: DeletionOperationId,
    dataset_id: DatasetId,
) -> AmbiguousCommitAssessment:
    """Inspect fresh DB state after an uncertain commit error without guessing."""
    try:
        with session_scope(session_factory) as session:
            op_row = session.get(DeletionOperationORM, str(operation_id))
            ds_exists = session.get(DatasetORM, str(dataset_id)) is not None
            if op_row is None:
                return AmbiguousCommitAssessment(
                    outcome="ambiguous",
                    operation=None,
                    dataset_exists=ds_exists,
                )
            op = _to_op_record(op_row)
            if (
                op.metadata_committed
                and op.status == DeletionOperationStatus.METADATA_COMMITTED
                and not ds_exists
            ):
                return AmbiguousCommitAssessment(
                    outcome="committed",
                    operation=op,
                    dataset_exists=False,
                )
            if (
                not op.metadata_committed
                and op.status == DeletionOperationStatus.STAGED
                and ds_exists
            ):
                return AmbiguousCommitAssessment(
                    outcome="rolled_back",
                    operation=op,
                    dataset_exists=True,
                )
            return AmbiguousCommitAssessment(
                outcome="ambiguous",
                operation=op,
                dataset_exists=ds_exists,
            )
    except SQLAlchemyError:
        return AmbiguousCommitAssessment(
            outcome="ambiguous",
            operation=None,
            dataset_exists=True,
        )


def finalize_completed_deletion_tx(
    session_factory: DbSessionFactory,
    *,
    operation_id: DeletionOperationId,
    purged_file_count: int,
    missing_file_count: int,
    now_utc: dt.datetime,
) -> DeletionOperationRecord:
    """Mark post-commit purge COMPLETED and delete sensitive per-artifact inventory rows."""
    ts = ensure_utc_datetime(now_utc)
    with session_scope(session_factory) as session:
        op_row = session.get(DeletionOperationORM, str(operation_id))
        if op_row is None or not op_row.metadata_committed:
            raise StateConflictError(
                "Cannot complete deletion without committed metadata deletion."
            )
        current = DeletionOperationStatus(op_row.status)
        if current != DeletionOperationStatus.COMPLETED:
            validate_deletion_transition(current, DeletionOperationStatus.COMPLETED)
            op_row.status = str(DeletionOperationStatus.COMPLETED)
        op_row.purged_file_count = purged_file_count
        op_row.missing_file_count = missing_file_count
        op_row.staging_relpath = None
        op_row.error_code = None
        op_row.updated_at_utc = ts
        op_row.completed_at_utc = ts
        session.execute(
            delete(DeletionOperationArtifactORM).where(
                DeletionOperationArtifactORM.operation_id == str(operation_id)
            )
        )
        session.flush()
        return _to_op_record(op_row)


def finalize_rolled_back_deletion_tx(
    session_factory: DbSessionFactory,
    *,
    operation_id: DeletionOperationId,
    restored_file_count: int,
    error_code: str | None,
    now_utc: dt.datetime,
) -> DeletionOperationRecord:
    """Mark pre-commit rollback ROLLED_BACK and prune temporary artifact tracking rows."""
    ts = ensure_utc_datetime(now_utc)
    with session_scope(session_factory) as session:
        op_row = session.get(DeletionOperationORM, str(operation_id))
        if op_row is None or op_row.metadata_committed:
            raise StateConflictError("Cannot mark committed deletion as rolled_back.")
        current = DeletionOperationStatus(op_row.status)
        if current != DeletionOperationStatus.ROLLED_BACK:
            validate_deletion_transition(current, DeletionOperationStatus.ROLLED_BACK)
            op_row.status = str(DeletionOperationStatus.ROLLED_BACK)
        op_row.restored_file_count = restored_file_count
        op_row.staging_relpath = None
        op_row.error_code = error_code
        op_row.updated_at_utc = ts
        op_row.completed_at_utc = ts
        session.execute(
            delete(DeletionOperationArtifactORM).where(
                DeletionOperationArtifactORM.operation_id == str(operation_id)
            )
        )
        session.flush()
        return _to_op_record(op_row)


def get_active_deletion_statuses_by_dataset_tx(
    session_factory: DbSessionFactory,
    dataset_ids: Sequence[str],
) -> dict[str, str]:
    """Return active non-terminal deletion status per dataset ID in one batched read."""
    if not dataset_ids:
        return {}
    result: dict[str, str] = {}
    with session_scope(session_factory) as session:
        for chunk in _chunked(list(dict.fromkeys(dataset_ids))):
            rows = session.execute(
                select(DeletionOperationORM.dataset_id, DeletionOperationORM.status).where(
                    DeletionOperationORM.dataset_id.in_(chunk),
                    DeletionOperationORM.status.notin_(("completed", "rolled_back")),
                )
            ).all()
            for ds_id, status in rows:
                result[str(ds_id)] = str(status)
    return result


def get_active_deletion_for_dataset_tx(
    session_factory: DbSessionFactory,
    dataset_id: DatasetId,
) -> DeletionOperationRecord | None:
    """Return any incomplete or recovery-blocked deletion operation for one dataset."""
    with session_scope(session_factory) as session:
        row = session.scalar(
            select(DeletionOperationORM).where(
                DeletionOperationORM.dataset_id == str(dataset_id),
                DeletionOperationORM.status.notin_(("completed", "rolled_back")),
            )
        )
        return _to_op_record(row) if row is not None else None


def has_recovery_blocked_deletion_tx(
    session_factory: DbSessionFactory,
) -> bool:
    """Return True if any unresolved recovery_blocked deletion operation exists."""
    with session_scope(session_factory) as session:
        found = session.scalar(
            select(DeletionOperationORM.id).where(
                DeletionOperationORM.status == str(DeletionOperationStatus.RECOVERY_BLOCKED)
            )
        )
        return found is not None


def dataset_row_exists_tx(
    session_factory: DbSessionFactory,
    dataset_id: DatasetId,
) -> bool:
    """Return True if target dataset row still exists in SQLite."""
    with session_scope(session_factory) as session:
        return (
            session.scalar(select(DatasetORM.id).where(DatasetORM.id == str(dataset_id)))
            is not None
        )
