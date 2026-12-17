"""SQLite repository and atomic execution/auth transitions for Part 3.3.4 transformations."""

from __future__ import annotations

import datetime as dt
import json
from collections.abc import Callable, Sequence
from dataclasses import dataclass

from sqlalchemy import and_, or_, select
from sqlalchemy.exc import IntegrityError, SQLAlchemyError

from lighthouse_engine.domain.deletion import DeletionOperationStatus
from lighthouse_engine.domain.identifiers import (
    ArtifactId,
    DatasetId,
    ExecutionId,
    MaterializationId,
    SnapshotId,
)
from lighthouse_engine.domain.models import SHA256_HEX_RE, ensure_utc_datetime
from lighthouse_engine.domain.transformations import (
    CANONICAL_REPRESENTATION_VERSION,
    SAFE_TRANSFORMATION_ENGINE_VERSION,
    TRANSFORMATION_OPERATION_REGISTRY_VERSION,
    TRANSFORMED_REPRESENTATION_VERSION,
)
from lighthouse_engine.errors import (
    DataIntegrityError,
    DeletionInProgressError,
    DeletionRecoveryBlockedError,
    ResourceNotFoundError,
    ServiceUnavailableError,
    StateConflictError,
    TransformationAuthorizationConsumedError,
    TransformationBusyError,
    TransformationIntegrityFailedError,
)
from lighthouse_engine.infrastructure.database.engine import DbSessionFactory, session_scope
from lighthouse_engine.infrastructure.database.models import (
    ArtifactORM,
    ConnectorMaterializationORM,
    DatasetORM,
    DeletionOperationORM,
    TransformationAuthorizationConsumptionORM,
    TransformationExecutionORM,
)
from lighthouse_engine.infrastructure.database.repositories import (
    ArtifactRecord,
    _to_artifact_record,
    create_artifact,
    touch_dataset_updated_at,
)


@dataclass(frozen=True, slots=True)
class TransformationExecutionRecord:
    """Returned transformation execution attempt or immutable succeeded record."""

    id: ExecutionId
    logical_execution_id: str
    dataset_id: DatasetId
    source_snapshot_id: SnapshotId
    materialization_id: MaterializationId
    input_artifact_id: ArtifactId
    input_artifact_sha256: str
    input_representation_version: str
    input_schema_fingerprint: str
    operation: str
    operation_version: str
    registry_version: str
    algorithm_version: str
    configuration_fingerprint: str
    configuration_json: str
    evidence_trust_boundary: str
    status: str
    output_artifact_id: ArtifactId | None
    output_artifact_sha256: str | None
    output_byte_size: int
    output_representation_version: str | None
    output_schema_fingerprint: str | None
    output_schema_json: str | None
    lineage_artifact_id: ArtifactId | None
    lineage_artifact_sha256: str | None
    lineage_byte_size: int
    lineage_strategy: str | None
    lineage_json: str | None
    input_row_count: int | None
    output_row_count: int | None
    retained_row_count: int | None
    removed_row_count: int | None
    quarantined_row_count: int | None
    affected_row_count: int | None
    changed_cell_count: int | None
    changed_column_count: int | None
    error_code: str | None
    error_detail_json: str | None
    created_at_utc: dt.datetime
    completed_at_utc: dt.datetime | None


@dataclass(frozen=True, slots=True)
class AmbiguousTransformationCommitAssessment:
    """Authoritative post-error DB check distinguishing committed vs running/failed execution."""

    outcome: str  # "committed" | "uncommitted" | "ambiguous"
    execution: TransformationExecutionRecord | None


def _to_execution_record(row: TransformationExecutionORM) -> TransformationExecutionRecord:
    return TransformationExecutionRecord(
        id=ExecutionId(row.id),
        logical_execution_id=row.logical_execution_id,
        dataset_id=DatasetId(row.dataset_id),
        source_snapshot_id=SnapshotId(row.source_snapshot_id),
        materialization_id=MaterializationId(row.materialization_id),
        input_artifact_id=ArtifactId(row.input_artifact_id),
        input_artifact_sha256=row.input_artifact_sha256,
        input_representation_version=row.input_representation_version,
        input_schema_fingerprint=row.input_schema_fingerprint,
        operation=row.operation,
        operation_version=row.operation_version,
        registry_version=row.registry_version,
        algorithm_version=row.algorithm_version,
        configuration_fingerprint=row.configuration_fingerprint,
        configuration_json=row.configuration_json,
        evidence_trust_boundary=row.evidence_trust_boundary,
        status=row.status,
        output_artifact_id=(
            ArtifactId(row.output_artifact_id) if row.output_artifact_id is not None else None
        ),
        output_artifact_sha256=row.output_artifact_sha256,
        output_byte_size=int(row.output_byte_size),
        output_representation_version=row.output_representation_version,
        output_schema_fingerprint=row.output_schema_fingerprint,
        output_schema_json=row.output_schema_json,
        lineage_artifact_id=(
            ArtifactId(row.lineage_artifact_id) if row.lineage_artifact_id is not None else None
        ),
        lineage_artifact_sha256=row.lineage_artifact_sha256,
        lineage_byte_size=int(row.lineage_byte_size),
        lineage_strategy=row.lineage_strategy,
        lineage_json=row.lineage_json,
        input_row_count=row.input_row_count,
        output_row_count=row.output_row_count,
        retained_row_count=row.retained_row_count,
        removed_row_count=row.removed_row_count,
        quarantined_row_count=row.quarantined_row_count,
        affected_row_count=row.affected_row_count,
        changed_cell_count=row.changed_cell_count,
        changed_column_count=row.changed_column_count,
        error_code=row.error_code,
        error_detail_json=row.error_detail_json,
        created_at_utc=ensure_utc_datetime(row.created_at_utc),
        completed_at_utc=(
            ensure_utc_datetime(row.completed_at_utc) if row.completed_at_utc is not None else None
        ),
    )


def authorize_or_reuse_transformation_tx(
    session_factory: DbSessionFactory,
    *,
    execution_id: ExecutionId,
    logical_execution_id: str,
    dataset_id: DatasetId,
    source_snapshot_id: SnapshotId,
    materialization_id: MaterializationId,
    input_artifact_id: ArtifactId,
    input_artifact_sha256: str,
    input_representation_version: str,
    input_schema_fingerprint: str,
    operation: str,
    operation_version: str,
    registry_version: str,
    algorithm_version: str,
    configuration_fingerprint: str,
    configuration_json: str,
    auth_nonce_sha256: str,
    auth_token_sha256: str,
    now_utc: dt.datetime,
) -> tuple[TransformationExecutionRecord, bool, bool]:
    """Atomically consume single-use authorization & either start running or reuse succeeded.

    Returns (record, newly_started_worker, reused).
    """
    ts = ensure_utc_datetime(now_utc)
    ds_str = str(dataset_id)
    mat_str = str(materialization_id)

    try:
        with session_scope(session_factory) as session:
            blocked = session.scalar(
                select(DeletionOperationORM.id).where(
                    DeletionOperationORM.status == str(DeletionOperationStatus.RECOVERY_BLOCKED)
                )
            )
            if blocked is not None:
                raise DeletionRecoveryBlockedError(
                    "An unresolved deletion recovery operation blocks transformations."
                )

            active_del = session.scalar(
                select(DeletionOperationORM).where(
                    DeletionOperationORM.dataset_id == ds_str,
                    DeletionOperationORM.status.notin_(("completed", "rolled_back")),
                )
            )
            if active_del is not None:
                raise DeletionInProgressError(
                    "Dataset is currently undergoing deletion; transformations are unavailable.",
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

            existing_auth = session.scalar(
                select(TransformationAuthorizationConsumptionORM).where(
                    or_(
                        TransformationAuthorizationConsumptionORM.auth_nonce_sha256
                        == auth_nonce_sha256,
                        TransformationAuthorizationConsumptionORM.auth_token_sha256
                        == auth_token_sha256,
                    )
                )
            )
            if existing_auth is not None:
                if (
                    existing_auth.auth_nonce_sha256 != auth_nonce_sha256
                    or existing_auth.auth_token_sha256 != auth_token_sha256
                    or existing_auth.dataset_id != ds_str
                    or existing_auth.materialization_id != mat_str
                    or existing_auth.configuration_fingerprint != configuration_fingerprint
                    or existing_auth.logical_execution_id != logical_execution_id
                ):
                    raise TransformationAuthorizationConsumedError(
                        "Transformation authorization token has already been consumed."
                    )
                linked_exec = session.get(TransformationExecutionORM, existing_auth.execution_id)
                if linked_exec is None:
                    raise TransformationAuthorizationConsumedError(
                        "Transformation authorization references an unavailable execution."
                    )
                if linked_exec.status == "succeeded":
                    return _to_execution_record(linked_exec), False, True
                if linked_exec.status == "running":
                    raise TransformationBusyError(
                        "An authorized transformation execution is already running for this token."
                    )
                raise TransformationAuthorizationConsumedError(
                    "Transformation authorization was already consumed by a failed attempt."
                )

            running_for_ds = session.scalar(
                select(TransformationExecutionORM.id).where(
                    TransformationExecutionORM.dataset_id == ds_str,
                    TransformationExecutionORM.status == "running",
                )
            )
            if running_for_ds is not None:
                raise TransformationBusyError(
                    "Another transformation execution is already running for this dataset."
                )

            existing_succeeded = session.scalar(
                select(TransformationExecutionORM).where(
                    TransformationExecutionORM.logical_execution_id == logical_execution_id,
                    TransformationExecutionORM.status == "succeeded",
                )
            )
            if existing_succeeded is not None:
                # Reuse exact immutable execution while still consuming this fresh auth nonce.
                session.add(
                    TransformationAuthorizationConsumptionORM(
                        auth_nonce_sha256=auth_nonce_sha256,
                        auth_token_sha256=auth_token_sha256,
                        dataset_id=ds_str,
                        materialization_id=mat_str,
                        execution_id=existing_succeeded.id,
                        configuration_fingerprint=configuration_fingerprint,
                        logical_execution_id=logical_execution_id,
                        consumed_at_utc=ts,
                    )
                )
                session.flush()
                return _to_execution_record(existing_succeeded), False, True

            new_exec = TransformationExecutionORM(
                id=str(execution_id),
                logical_execution_id=logical_execution_id,
                dataset_id=ds_str,
                source_snapshot_id=str(source_snapshot_id),
                materialization_id=mat_str,
                input_artifact_id=str(input_artifact_id),
                input_artifact_sha256=input_artifact_sha256,
                input_representation_version=input_representation_version,
                input_schema_fingerprint=input_schema_fingerprint,
                operation=operation,
                operation_version=operation_version,
                registry_version=registry_version,
                algorithm_version=algorithm_version,
                configuration_fingerprint=configuration_fingerprint,
                configuration_json=configuration_json,
                evidence_trust_boundary="full_storage_and_artifact_verified",
                status="running",
                output_artifact_id=None,
                output_artifact_sha256=None,
                output_byte_size=0,
                output_representation_version=None,
                output_schema_fingerprint=None,
                output_schema_json=None,
                lineage_artifact_id=None,
                lineage_artifact_sha256=None,
                lineage_byte_size=0,
                lineage_strategy=None,
                lineage_json=None,
                input_row_count=None,
                output_row_count=None,
                retained_row_count=None,
                removed_row_count=None,
                quarantined_row_count=None,
                affected_row_count=None,
                changed_cell_count=None,
                changed_column_count=None,
                error_code=None,
                error_detail_json=None,
                created_at_utc=ts,
                completed_at_utc=None,
            )
            session.add(new_exec)
            session.flush()
            session.add(
                TransformationAuthorizationConsumptionORM(
                    auth_nonce_sha256=auth_nonce_sha256,
                    auth_token_sha256=auth_token_sha256,
                    dataset_id=ds_str,
                    materialization_id=mat_str,
                    execution_id=str(execution_id),
                    configuration_fingerprint=configuration_fingerprint,
                    logical_execution_id=logical_execution_id,
                    consumed_at_utc=ts,
                )
            )
            session.flush()
            return _to_execution_record(new_exec), True, False
    except IntegrityError as exc:
        raise TransformationAuthorizationConsumedError(
            "Transformation authorization nonce or token was already consumed.",
            internal_detail=type(exc).__name__,
        ) from exc
    except SQLAlchemyError as exc:
        raise ServiceUnavailableError(
            "Database error consuming transformation authorization.",
            internal_detail=type(exc).__name__,
        ) from exc


def commit_transformation_success_tx(
    session_factory: DbSessionFactory,
    *,
    execution_id: ExecutionId,
    dataset_id: DatasetId,
    output_artifact_id: ArtifactId,
    output_relative_path: str,
    output_sha256_hex: str,
    output_byte_size: int,
    output_representation_version: str,
    output_schema_fingerprint: str,
    output_schema_json: str,
    lineage_artifact_id: ArtifactId | None,
    lineage_relative_path: str | None,
    lineage_sha256_hex: str | None,
    lineage_byte_size: int,
    lineage_strategy: str,
    lineage_json: str | None,
    input_row_count: int,
    output_row_count: int,
    retained_row_count: int,
    removed_row_count: int,
    quarantined_row_count: int,
    affected_row_count: int | None,
    changed_cell_count: int | None,
    changed_column_count: int | None,
    completed_at_utc: dt.datetime,
    before_commit_hook: Callable[[str], None] | None = None,
) -> TransformationExecutionRecord:
    """Atomically register processed outputs and finalize an immutable succeeded execution."""
    done_ts = ensure_utc_datetime(completed_at_utc)
    try:
        with session_scope(session_factory) as session:
            row = session.get(TransformationExecutionORM, str(execution_id))
            if row is None or row.dataset_id != str(dataset_id):
                raise StateConflictError("Target transformation execution record was not found.")
            if row.status != "running":
                raise StateConflictError(
                    "Only a running transformation execution can commit succeeded outputs.",
                    context={"status": row.status},
                )

            touch_dataset_updated_at(session, dataset_id=dataset_id, now_utc=done_ts)
            create_artifact(
                session,
                artifact_id=output_artifact_id,
                dataset_id=dataset_id,
                category="processed_output",
                relative_path=output_relative_path,
                sha256_hex=output_sha256_hex,
                byte_size=output_byte_size,
                now_utc=done_ts,
            )
            if lineage_artifact_id is not None:
                if lineage_relative_path is None or lineage_sha256_hex is None:
                    raise DataIntegrityError("Sidecar lineage artifact metadata is incomplete.")
                create_artifact(
                    session,
                    artifact_id=lineage_artifact_id,
                    dataset_id=dataset_id,
                    category="processed_output",
                    relative_path=lineage_relative_path,
                    sha256_hex=lineage_sha256_hex,
                    byte_size=lineage_byte_size,
                    now_utc=done_ts,
                )

            row.status = "succeeded"
            row.output_artifact_id = str(output_artifact_id)
            row.output_artifact_sha256 = output_sha256_hex
            row.output_byte_size = output_byte_size
            row.output_representation_version = output_representation_version
            row.output_schema_fingerprint = output_schema_fingerprint
            row.output_schema_json = output_schema_json
            row.lineage_artifact_id = (
                str(lineage_artifact_id) if lineage_artifact_id is not None else None
            )
            row.lineage_artifact_sha256 = lineage_sha256_hex
            row.lineage_byte_size = lineage_byte_size
            row.lineage_strategy = lineage_strategy
            row.lineage_json = lineage_json
            row.input_row_count = input_row_count
            row.output_row_count = output_row_count
            row.retained_row_count = retained_row_count
            row.removed_row_count = removed_row_count
            row.quarantined_row_count = quarantined_row_count
            row.affected_row_count = affected_row_count
            row.changed_cell_count = changed_cell_count
            row.changed_column_count = changed_column_count
            row.error_code = None
            row.error_detail_json = None
            row.completed_at_utc = done_ts
            session.flush()

            if callable(before_commit_hook):
                before_commit_hook("during_transaction_before_commit")
            return _to_execution_record(row)
    except IntegrityError as exc:
        raise StateConflictError(
            "Transformation commit conflicted with an existing succeeded execution or artifact.",
            internal_detail=type(exc).__name__,
        ) from exc
    except SQLAlchemyError as exc:
        raise ServiceUnavailableError(
            "Database error committing transformation execution.",
            internal_detail=type(exc).__name__,
        ) from exc


def mark_transformation_failed_tx(
    session_factory: DbSessionFactory,
    *,
    execution_id: ExecutionId,
    error_code: str,
    error_detail_json: str | None,
    completed_at_utc: dt.datetime,
) -> TransformationExecutionRecord | None:
    """Mark a non-succeeded execution attempt FAILED without touching succeeded records."""
    done_ts = ensure_utc_datetime(completed_at_utc)
    try:
        with session_scope(session_factory) as session:
            row = session.get(TransformationExecutionORM, str(execution_id))
            if row is None or row.status != "running":
                return _to_execution_record(row) if row is not None else None
            row.status = "failed"
            row.output_artifact_id = None
            row.output_artifact_sha256 = None
            row.output_byte_size = 0
            row.lineage_artifact_id = None
            row.lineage_artifact_sha256 = None
            row.lineage_byte_size = 0
            row.error_code = error_code[:64]
            row.error_detail_json = error_detail_json
            row.completed_at_utc = done_ts
            session.flush()
            return _to_execution_record(row)
    except SQLAlchemyError as exc:
        raise ServiceUnavailableError(
            "Database error recording failed transformation execution.",
            internal_detail=type(exc).__name__,
        ) from exc


def inspect_ambiguous_transformation_commit_tx(
    session_factory: DbSessionFactory,
    *,
    execution_id: ExecutionId,
    output_artifact_id: ArtifactId,
) -> AmbiguousTransformationCommitAssessment:
    """Inspect fresh DB state after an uncertain commit error without guessing."""
    try:
        with session_scope(session_factory) as session:
            row = session.get(TransformationExecutionORM, str(execution_id))
            if row is None:
                return AmbiguousTransformationCommitAssessment(
                    outcome="uncommitted", execution=None
                )
            rec = _to_execution_record(row)
            if (
                rec.status == "succeeded"
                and session.get(ArtifactORM, str(output_artifact_id)) is not None
            ):
                return AmbiguousTransformationCommitAssessment(outcome="committed", execution=rec)
            return AmbiguousTransformationCommitAssessment(outcome="uncommitted", execution=rec)
    except SQLAlchemyError:
        return AmbiguousTransformationCommitAssessment(outcome="ambiguous", execution=None)


def get_transformation_execution_tx(
    session_factory: DbSessionFactory,
    execution_id: ExecutionId,
) -> (
    tuple[
        TransformationExecutionRecord,
        ArtifactRecord | None,
        ArtifactRecord | None,
        ArtifactRecord | None,
    ]
    | None
):
    """Fetch execution record plus input, optional output & optional lineage artifact metadata."""
    with session_scope(session_factory) as session:
        row = session.get(TransformationExecutionORM, str(execution_id))
        if row is None:
            return None
        rec = _to_execution_record(row)
        in_art_orm = session.get(ArtifactORM, str(rec.input_artifact_id))
        out_art_orm = (
            session.get(ArtifactORM, str(rec.output_artifact_id))
            if rec.output_artifact_id is not None
            else None
        )
        lin_art_orm = (
            session.get(ArtifactORM, str(rec.lineage_artifact_id))
            if rec.lineage_artifact_id is not None
            else None
        )
        return (
            rec,
            _to_artifact_record(in_art_orm) if in_art_orm is not None else None,
            _to_artifact_record(out_art_orm) if out_art_orm is not None else None,
            _to_artifact_record(lin_art_orm) if lin_art_orm is not None else None,
        )


def lookup_succeeded_transformation_by_logical_id_tx(
    session_factory: DbSessionFactory,
    logical_execution_id: str,
) -> (
    tuple[
        TransformationExecutionRecord,
        ArtifactRecord | None,
        ArtifactRecord | None,
        ArtifactRecord | None,
    ]
    | None
):
    """Look up an immutable succeeded transformation by logical execution identity."""
    with session_scope(session_factory) as session:
        row = session.scalar(
            select(TransformationExecutionORM).where(
                TransformationExecutionORM.logical_execution_id == logical_execution_id,
                TransformationExecutionORM.status == "succeeded",
            )
        )
        if row is None:
            return None
        rec = _to_execution_record(row)
        in_art_orm = session.get(ArtifactORM, str(rec.input_artifact_id))
        out_art_orm = (
            session.get(ArtifactORM, str(rec.output_artifact_id))
            if rec.output_artifact_id is not None
            else None
        )
        lin_art_orm = (
            session.get(ArtifactORM, str(rec.lineage_artifact_id))
            if rec.lineage_artifact_id is not None
            else None
        )
        return (
            rec,
            _to_artifact_record(in_art_orm) if in_art_orm is not None else None,
            _to_artifact_record(out_art_orm) if out_art_orm is not None else None,
            _to_artifact_record(lin_art_orm) if lin_art_orm is not None else None,
        )


def list_transformation_executions_tx(
    session_factory: DbSessionFactory,
    *,
    materialization_id: MaterializationId,
    limit: int,
    cursor_created_at: dt.datetime | None = None,
    cursor_id: str | None = None,
    status_filter: str | None = None,
) -> tuple[bool, tuple[TransformationExecutionRecord, ...], bool]:
    """Return (materialization_exists, paginated execution history, has_more)."""
    with session_scope(session_factory) as session:
        if session.get(ConnectorMaterializationORM, str(materialization_id)) is None:
            return False, (), False
        stmt = select(TransformationExecutionORM).where(
            TransformationExecutionORM.materialization_id == str(materialization_id)
        )
        if status_filter is not None:
            stmt = stmt.where(TransformationExecutionORM.status == status_filter)
        if cursor_created_at is not None and cursor_id is not None:
            c_ts = ensure_utc_datetime(cursor_created_at)
            stmt = stmt.where(
                or_(
                    TransformationExecutionORM.created_at_utc < c_ts,
                    and_(
                        TransformationExecutionORM.created_at_utc == c_ts,
                        TransformationExecutionORM.id < cursor_id,
                    ),
                )
            )
        stmt = stmt.order_by(
            TransformationExecutionORM.created_at_utc.desc(),
            TransformationExecutionORM.id.desc(),
        ).limit(limit + 1)
        rows = list(session.scalars(stmt).all())
        has_more = len(rows) > limit
        return True, tuple(_to_execution_record(r) for r in rows[:limit]), has_more


def list_running_transformation_executions_tx(
    session_factory: DbSessionFactory,
) -> tuple[TransformationExecutionRecord, ...]:
    """Return any in-flight RUNNING executions for startup crash reconciliation."""
    with session_scope(session_factory) as session:
        rows = session.scalars(
            select(TransformationExecutionORM).where(TransformationExecutionORM.status == "running")
        ).all()
        return tuple(_to_execution_record(r) for r in rows)


def list_committed_processed_output_artifacts_tx(
    session_factory: DbSessionFactory,
) -> tuple[ArtifactRecord, ...]:
    """Return all committed processed_output artifacts across non-failed executions."""
    with session_scope(session_factory) as session:
        rows = session.scalars(
            select(ArtifactORM)
            .where(ArtifactORM.category == "processed_output")
            .order_by(ArtifactORM.created_at_utc.asc(), ArtifactORM.id.asc())
        ).all()
        return tuple(_to_artifact_record(r) for r in rows)


def validate_persisted_transformation_integrity(
    record: TransformationExecutionRecord,
    *,
    input_artifact: ArtifactRecord | None,
    output_artifact: ArtifactRecord | None,
    lineage_artifact: ArtifactRecord | None,
) -> None:
    """Verify persisted execution metadata, checksums, and artifact ownership invariants."""
    if record.registry_version != TRANSFORMATION_OPERATION_REGISTRY_VERSION:
        raise TransformationIntegrityFailedError("Unsupported persisted registry_version.")
    if record.algorithm_version != SAFE_TRANSFORMATION_ENGINE_VERSION:
        raise TransformationIntegrityFailedError("Unsupported persisted algorithm_version.")
    if record.input_representation_version != CANONICAL_REPRESENTATION_VERSION:
        raise TransformationIntegrityFailedError("Unexpected input_representation_version.")
    if input_artifact is None or input_artifact.id != record.input_artifact_id:
        raise TransformationIntegrityFailedError("Persisted input artifact ownership mismatch.")
    if (
        input_artifact.dataset_id != record.dataset_id
        or input_artifact.sha256_hex != record.input_artifact_sha256
    ):
        raise TransformationIntegrityFailedError("Input artifact ownership or SHA-256 drifted.")

    if record.status != "succeeded":
        return

    if record.output_representation_version != TRANSFORMED_REPRESENTATION_VERSION:
        raise TransformationIntegrityFailedError("Unexpected output_representation_version.")
    if (
        record.output_artifact_id is None
        or record.output_artifact_sha256 is None
        or not SHA256_HEX_RE.fullmatch(record.output_artifact_sha256)
        or output_artifact is None
        or output_artifact.id != record.output_artifact_id
        or output_artifact.dataset_id != record.dataset_id
        or output_artifact.category != "processed_output"
        or output_artifact.sha256_hex != record.output_artifact_sha256
        or output_artifact.byte_size != record.output_byte_size
    ):
        raise TransformationIntegrityFailedError(
            "Persisted output artifact metadata disagrees with execution record."
        )

    if record.lineage_strategy == "bounded_sidecar_artifact":
        if (
            record.lineage_artifact_id is None
            or record.lineage_artifact_sha256 is None
            or not SHA256_HEX_RE.fullmatch(record.lineage_artifact_sha256)
            or lineage_artifact is None
            or lineage_artifact.id != record.lineage_artifact_id
            or lineage_artifact.dataset_id != record.dataset_id
            or lineage_artifact.category != "processed_output"
            or lineage_artifact.sha256_hex != record.lineage_artifact_sha256
            or lineage_artifact.byte_size != record.lineage_byte_size
        ):
            raise TransformationIntegrityFailedError(
                "Persisted sidecar lineage artifact metadata disagrees with execution record."
            )

    if (
        record.input_row_count is None
        or record.output_row_count is None
        or record.retained_row_count is None
        or record.removed_row_count is None
        or record.quarantined_row_count != 0
        or record.retained_row_count + record.removed_row_count != record.input_row_count
        or record.output_row_count != record.retained_row_count
    ):
        raise TransformationIntegrityFailedError("Persisted execution violates row conservation.")

    try:
        json.loads(record.configuration_json)
        if record.output_schema_json is None:
            raise ValueError("missing output schema")
        json.loads(record.output_schema_json)
    except ValueError as exc:
        raise TransformationIntegrityFailedError(
            "Persisted transformation JSON metadata is malformed."
        ) from exc


def list_transformation_ids_for_dataset_tx(
    session_factory: DbSessionFactory,
    dataset_id: DatasetId,
) -> tuple[tuple[str, ...], int, int]:
    """Return (ordered execution IDs, total executions, consumed auth count) for deletion."""
    ds_str = str(dataset_id)
    with session_scope(session_factory) as session:
        exec_ids = tuple(
            str(eid)
            for eid in session.scalars(
                select(TransformationExecutionORM.id)
                .where(TransformationExecutionORM.dataset_id == ds_str)
                .order_by(TransformationExecutionORM.id.asc())
            ).all()
        )
        auth_rows: Sequence[str] = session.scalars(
            select(TransformationAuthorizationConsumptionORM.auth_nonce_sha256).where(
                TransformationAuthorizationConsumptionORM.dataset_id == ds_str
            )
        ).all()
        return exec_ids, len(exec_ids), len(auth_rows)
