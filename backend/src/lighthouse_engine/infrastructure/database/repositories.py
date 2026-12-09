"""Minimal metadata persistence primitives with caller-owned transactions."""

from __future__ import annotations

import datetime as dt
from dataclasses import dataclass

from sqlalchemy import select
from sqlalchemy.exc import IntegrityError, SQLAlchemyError
from sqlalchemy.orm import Session

from lighthouse_engine.domain.identifiers import (
    ArtifactId,
    DatasetId,
    IngestionId,
    MaterializationId,
    SnapshotId,
)
from lighthouse_engine.domain.models import ensure_utc_datetime
from lighthouse_engine.errors import (
    DataIntegrityError,
    InvalidInputError,
    ResourceNotFoundError,
    ServiceUnavailableError,
    StateConflictError,
)
from lighthouse_engine.infrastructure.database.engine import DbSessionFactory, session_scope
from lighthouse_engine.infrastructure.database.models import (
    ArtifactORM,
    ConnectorMaterializationORM,
    DatasetORM,
    IngestionRecordORM,
    SourceSnapshotORM,
)
from lighthouse_engine.infrastructure.paths import ensure_safe_relative_path


@dataclass(frozen=True, slots=True)
class DatasetRecord:
    """Returned dataset metadata representation."""

    id: DatasetId
    name: str
    created_at_utc: dt.datetime
    updated_at_utc: dt.datetime


@dataclass(frozen=True, slots=True)
class ArtifactRecord:
    """Returned workspace-relative artifact ownership metadata."""

    id: ArtifactId
    dataset_id: DatasetId
    category: str
    relative_path: str
    sha256_hex: str
    byte_size: int
    created_at_utc: dt.datetime


@dataclass(frozen=True, slots=True)
class SourceSnapshotRecord:
    """Returned immutable source snapshot metadata."""

    id: SnapshotId
    dataset_id: DatasetId
    source_artifact_id: ArtifactId
    original_filename: str
    source_format: str
    sha256_hex: str
    byte_size: int
    created_at_utc: dt.datetime


@dataclass(frozen=True, slots=True)
class IngestionRecord:
    """Returned committed ingestion idempotency record."""

    id: IngestionId
    idempotency_key: str
    request_fingerprint: str
    operation_scope: str
    dataset_id: DatasetId
    snapshot_id: SnapshotId
    artifact_id: ArtifactId
    dataset_name: str
    original_filename: str
    source_format: str
    sha256_hex: str
    byte_size: int
    created_at_utc: dt.datetime


@dataclass(frozen=True, slots=True)
class DatasetMetadataBundle:
    """Aggregated metadata owned by a dataset."""

    dataset: DatasetRecord
    artifacts: tuple[ArtifactRecord, ...]
    snapshots: tuple[SourceSnapshotRecord, ...]


@dataclass(frozen=True, slots=True)
class ConnectorMaterializationRecord:
    """Returned committed canonical Parquet materialization metadata."""

    id: MaterializationId
    dataset_id: DatasetId
    source_snapshot_id: SnapshotId
    source_artifact_id: ArtifactId
    source_sha256_hex: str
    derived_artifact_id: ArtifactId | None
    derived_sha256_hex: str | None
    derived_byte_size: int
    connector_version: str
    canonical_version: str
    source_format: str
    config_fingerprint: str
    config_json: str
    schema_fingerprint: str | None
    schema_json: str | None
    provenance_json: str | None
    diagnostics_json: str
    row_count: int
    column_count: int
    status: str
    error_code: str | None
    created_at_utc: dt.datetime
    completed_at_utc: dt.datetime


def _translate_flush_error(exc: SQLAlchemyError, *, entity: str) -> Exception:
    if isinstance(exc, IntegrityError):
        msg = str(exc.orig).lower() if exc.orig else ""
        if "unique" in msg or "primary key" in msg:
            return StateConflictError(
                f"{entity} identifier or unique reference already exists.",
                context={"entity_type": entity},
                internal_detail=type(exc).__name__,
            )
        return DataIntegrityError(
            f"{entity} persistence violates database integrity constraints.",
            context={"entity_type": entity},
            internal_detail=type(exc).__name__,
        )
    return ServiceUnavailableError(
        f"Database operation failed while persisting {entity}.",
        context={"entity_type": entity},
        internal_detail=type(exc).__name__,
    )


def _to_dataset_record(row: DatasetORM) -> DatasetRecord:
    return DatasetRecord(
        id=DatasetId(row.id),
        name=row.name,
        created_at_utc=row.created_at_utc,
        updated_at_utc=row.updated_at_utc,
    )


def _to_artifact_record(row: ArtifactORM) -> ArtifactRecord:
    return ArtifactRecord(
        id=ArtifactId(row.id),
        dataset_id=DatasetId(row.dataset_id),
        category=row.category,
        relative_path=row.relative_path,
        sha256_hex=row.sha256_hex,
        byte_size=row.byte_size,
        created_at_utc=row.created_at_utc,
    )


def _to_snapshot_record(row: SourceSnapshotORM) -> SourceSnapshotRecord:
    return SourceSnapshotRecord(
        id=SnapshotId(row.id),
        dataset_id=DatasetId(row.dataset_id),
        source_artifact_id=ArtifactId(row.source_artifact_id),
        original_filename=row.original_filename,
        source_format=row.source_format,
        sha256_hex=row.sha256_hex,
        byte_size=row.byte_size,
        created_at_utc=row.created_at_utc,
    )


def _to_ingestion_record(row: IngestionRecordORM) -> IngestionRecord:
    return IngestionRecord(
        id=IngestionId(row.id),
        idempotency_key=row.idempotency_key,
        request_fingerprint=row.request_fingerprint,
        operation_scope=row.operation_scope,
        dataset_id=DatasetId(row.dataset_id),
        snapshot_id=SnapshotId(row.snapshot_id),
        artifact_id=ArtifactId(row.artifact_id),
        dataset_name=row.dataset_name,
        original_filename=row.original_filename,
        source_format=row.source_format,
        sha256_hex=row.sha256_hex,
        byte_size=row.byte_size,
        created_at_utc=row.created_at_utc,
    )


def _to_materialization_record(
    row: ConnectorMaterializationORM,
) -> ConnectorMaterializationRecord:
    return ConnectorMaterializationRecord(
        id=MaterializationId(row.id),
        dataset_id=DatasetId(row.dataset_id),
        source_snapshot_id=SnapshotId(row.source_snapshot_id),
        source_artifact_id=ArtifactId(row.source_artifact_id),
        source_sha256_hex=row.source_sha256_hex,
        derived_artifact_id=(
            ArtifactId(row.derived_artifact_id) if row.derived_artifact_id is not None else None
        ),
        derived_sha256_hex=row.derived_sha256_hex,
        derived_byte_size=row.derived_byte_size,
        connector_version=row.connector_version,
        canonical_version=row.canonical_version,
        source_format=row.source_format,
        config_fingerprint=row.config_fingerprint,
        config_json=row.config_json,
        schema_fingerprint=row.schema_fingerprint,
        schema_json=row.schema_json,
        provenance_json=row.provenance_json,
        diagnostics_json=row.diagnostics_json,
        row_count=row.row_count,
        column_count=row.column_count,
        status=row.status,
        error_code=row.error_code,
        created_at_utc=row.created_at_utc,
        completed_at_utc=row.completed_at_utc,
    )


def create_dataset(
    session: Session,
    *,
    dataset_id: DatasetId,
    name: str,
    now_utc: dt.datetime,
) -> DatasetRecord:
    """Insert dataset metadata inside the caller's active transaction."""
    if not name or not name.strip():
        raise InvalidInputError("Dataset name must be non-empty.", context={"field": "name"})
    ts = ensure_utc_datetime(now_utc, field_name="now_utc")
    row = DatasetORM(id=str(dataset_id), name=name.strip(), created_at_utc=ts, updated_at_utc=ts)
    session.add(row)
    try:
        session.flush()
    except SQLAlchemyError as exc:
        raise _translate_flush_error(exc, entity="dataset") from exc
    return _to_dataset_record(row)


def get_dataset(session: Session, dataset_id: DatasetId) -> DatasetRecord | None:
    """Fetch dataset metadata by identifier, or None if absent."""
    row = session.get(DatasetORM, str(dataset_id))
    return _to_dataset_record(row) if row is not None else None


def create_artifact(
    session: Session,
    *,
    artifact_id: ArtifactId,
    dataset_id: DatasetId,
    category: str,
    relative_path: str,
    sha256_hex: str,
    byte_size: int,
    now_utc: dt.datetime,
) -> ArtifactRecord:
    """Insert workspace-relative artifact ownership metadata inside active transaction."""
    safe_rel = ensure_safe_relative_path(relative_path).as_posix()
    if byte_size < 0:
        raise InvalidInputError(
            "byte_size must be non-negative.",
            context={"field": "byte_size"},
        )
    ts = ensure_utc_datetime(now_utc, field_name="now_utc")
    row = ArtifactORM(
        id=str(artifact_id),
        dataset_id=str(dataset_id),
        category=category,
        relative_path=safe_rel,
        sha256_hex=sha256_hex,
        byte_size=byte_size,
        created_at_utc=ts,
    )
    session.add(row)
    try:
        session.flush()
    except SQLAlchemyError as exc:
        raise _translate_flush_error(exc, entity="artifact") from exc
    return _to_artifact_record(row)


def get_artifact(session: Session, artifact_id: ArtifactId) -> ArtifactRecord | None:
    """Fetch artifact metadata by identifier, or None if absent."""
    row = session.get(ArtifactORM, str(artifact_id))
    return _to_artifact_record(row) if row is not None else None


def create_source_snapshot(
    session: Session,
    *,
    snapshot_id: SnapshotId,
    dataset_id: DatasetId,
    source_artifact_id: ArtifactId,
    original_filename: str,
    source_format: str,
    sha256_hex: str,
    byte_size: int,
    now_utc: dt.datetime,
) -> SourceSnapshotRecord:
    """Insert immutable source snapshot metadata enforcing same-dataset artifact ownership."""
    if not original_filename or not original_filename.strip():
        raise InvalidInputError(
            "original_filename must be non-empty.",
            context={"field": "original_filename"},
        )
    if byte_size < 0:
        raise InvalidInputError(
            "byte_size must be non-negative.",
            context={"field": "byte_size"},
        )
    ts = ensure_utc_datetime(now_utc, field_name="now_utc")

    # Application-layer cross-dataset check in addition to composite FK constraint
    artifact = session.get(ArtifactORM, str(source_artifact_id))
    if artifact is not None and artifact.dataset_id != str(dataset_id):
        raise DataIntegrityError(
            "Snapshot cannot reference an artifact owned by another dataset.",
            context={"entity_type": "source_snapshot"},
        )

    row = SourceSnapshotORM(
        id=str(snapshot_id),
        dataset_id=str(dataset_id),
        source_artifact_id=str(source_artifact_id),
        original_filename=original_filename.strip(),
        source_format=source_format,
        sha256_hex=sha256_hex,
        byte_size=byte_size,
        created_at_utc=ts,
    )
    session.add(row)
    try:
        session.flush()
    except SQLAlchemyError as exc:
        raise _translate_flush_error(exc, entity="source_snapshot") from exc
    return _to_snapshot_record(row)


def get_source_snapshot(session: Session, snapshot_id: SnapshotId) -> SourceSnapshotRecord | None:
    """Fetch source snapshot metadata by identifier, or None if absent."""
    row = session.get(SourceSnapshotORM, str(snapshot_id))
    return _to_snapshot_record(row) if row is not None else None


def list_dataset_metadata(session: Session, dataset_id: DatasetId) -> DatasetMetadataBundle | None:
    """Fetch dataset, owned artifacts, and owned snapshots without creating directories."""
    dataset = get_dataset(session, dataset_id)
    if dataset is None:
        return None
    artifact_rows = session.scalars(
        select(ArtifactORM)
        .where(ArtifactORM.dataset_id == str(dataset_id))
        .order_by(ArtifactORM.created_at_utc, ArtifactORM.id)
    ).all()
    snapshot_rows = session.scalars(
        select(SourceSnapshotORM)
        .where(SourceSnapshotORM.dataset_id == str(dataset_id))
        .order_by(SourceSnapshotORM.created_at_utc, SourceSnapshotORM.id)
    ).all()
    return DatasetMetadataBundle(
        dataset=dataset,
        artifacts=tuple(_to_artifact_record(r) for r in artifact_rows),
        snapshots=tuple(_to_snapshot_record(r) for r in snapshot_rows),
    )


def touch_dataset_updated_at(
    session: Session,
    *,
    dataset_id: DatasetId,
    now_utc: dt.datetime,
) -> DatasetRecord:
    """Update dataset.updated_at_utc inside an active transaction or fail cleanly if missing."""
    row = session.get(DatasetORM, str(dataset_id))
    if row is None:
        raise ResourceNotFoundError(
            "Target dataset was not found.",
            context={"entity_type": "dataset"},
        )
    row.updated_at_utc = ensure_utc_datetime(now_utc, field_name="now_utc")
    try:
        session.flush()
    except SQLAlchemyError as exc:
        raise _translate_flush_error(exc, entity="dataset") from exc
    return _to_dataset_record(row)


def get_ingestion_by_idempotency_key(
    session: Session,
    idempotency_key: str,
) -> IngestionRecord | None:
    """Fetch committed ingestion record matching idempotency_key, if present."""
    row = session.scalar(
        select(IngestionRecordORM).where(IngestionRecordORM.idempotency_key == idempotency_key)
    )
    return _to_ingestion_record(row) if row is not None else None


def create_ingestion_record(
    session: Session,
    *,
    ingestion_id: IngestionId,
    idempotency_key: str,
    request_fingerprint: str,
    operation_scope: str,
    dataset_id: DatasetId,
    snapshot_id: SnapshotId,
    artifact_id: ArtifactId,
    dataset_name: str,
    original_filename: str,
    source_format: str,
    sha256_hex: str,
    byte_size: int,
    now_utc: dt.datetime,
) -> IngestionRecord:
    """Persist committed idempotency ledger entry inside caller transaction."""
    ts = ensure_utc_datetime(now_utc, field_name="now_utc")
    row = IngestionRecordORM(
        id=str(ingestion_id),
        idempotency_key=idempotency_key,
        request_fingerprint=request_fingerprint,
        operation_scope=operation_scope,
        dataset_id=str(dataset_id),
        snapshot_id=str(snapshot_id),
        artifact_id=str(artifact_id),
        dataset_name=dataset_name,
        original_filename=original_filename,
        source_format=source_format,
        sha256_hex=sha256_hex,
        byte_size=byte_size,
        created_at_utc=ts,
    )
    session.add(row)
    try:
        session.flush()
    except SQLAlchemyError as exc:
        raise _translate_flush_error(exc, entity="ingestion_record") from exc
    return _to_ingestion_record(row)


def list_source_snapshot_artifacts(session: Session) -> tuple[ArtifactRecord, ...]:
    """List all committed source_snapshot artifacts ordered deterministically."""
    rows = session.scalars(
        select(ArtifactORM)
        .where(ArtifactORM.category == "source_snapshot")
        .order_by(ArtifactORM.created_at_utc, ArtifactORM.id)
    ).all()
    return tuple(_to_artifact_record(r) for r in rows)


def lookup_committed_artifact_tx(
    session_factory: DbSessionFactory,
    artifact_id: ArtifactId,
) -> ArtifactRecord | None:
    """Open a read-only session inside DB boundary to fetch committed artifact metadata."""
    with session_factory() as session:
        return get_artifact(session, artifact_id)


def list_committed_snapshot_artifacts_tx(
    session_factory: DbSessionFactory,
) -> tuple[ArtifactRecord, ...]:
    """Open a read-only session inside DB boundary to list committed source_snapshot artifacts."""
    with session_factory() as session:
        return list_source_snapshot_artifacts(session)


def list_committed_snapshots_with_artifacts_tx(
    session_factory: DbSessionFactory,
) -> tuple[tuple[SourceSnapshotRecord, ArtifactRecord | None], ...]:
    """List every committed source snapshot paired with its backing artifact record."""
    with session_factory() as session:
        snap_rows = session.scalars(
            select(SourceSnapshotORM).order_by(
                SourceSnapshotORM.created_at_utc, SourceSnapshotORM.id
            )
        ).all()
        return tuple(
            (_to_snapshot_record(row), get_artifact(session, ArtifactId(row.source_artifact_id)))
            for row in snap_rows
        )


def lookup_committed_snapshot_bundle_tx(
    session_factory: DbSessionFactory,
    *,
    dataset_id: DatasetId,
    snapshot_id: SnapshotId,
) -> tuple[DatasetRecord | None, SourceSnapshotRecord | None, ArtifactRecord | None]:
    """Fetch dataset, snapshot, and backing artifact inside one read-only session."""
    with session_factory() as session:
        ds = get_dataset(session, dataset_id)
        snap = get_source_snapshot(session, snapshot_id)
        art = get_artifact(session, snap.source_artifact_id) if snap is not None else None
        return ds, snap, art


def lookup_ingestion_and_dataset_tx(
    session_factory: DbSessionFactory,
    *,
    idempotency_key: str,
    target_dataset_id: DatasetId | None,
) -> tuple[IngestionRecord | None, DatasetRecord | None]:
    """Read committed idempotency ledger entry and optional target dataset inside one session."""
    with session_factory() as session:
        existing_ing = get_ingestion_by_idempotency_key(session, idempotency_key)
        existing_ds = (
            get_dataset(session, target_dataset_id) if target_dataset_id is not None else None
        )
        return existing_ing, existing_ds


def commit_ingestion_bundle_tx(
    session_factory: DbSessionFactory,
    *,
    operation_id: IngestionId,
    idempotency_key: str,
    request_fingerprint: str,
    operation_scope: str,
    create_new_dataset: bool,
    dataset_id: DatasetId,
    dataset_name: str,
    snapshot_id: SnapshotId,
    artifact_id: ArtifactId,
    artifact_category: str,
    artifact_relative_path: str,
    original_filename: str,
    source_format: str,
    sha256_hex: str,
    byte_size: int,
    now_utc: dt.datetime,
    before_commit_hook: object | None = None,
) -> str:
    """Atomically commit dataset, snapshot, artifact, and idempotency metadata."""
    with session_scope(session_factory) as session:
        if create_new_dataset:
            ds_rec = create_dataset(
                session,
                dataset_id=dataset_id,
                name=dataset_name,
                now_utc=now_utc,
            )
            committed_name = ds_rec.name
        else:
            ds_rec = touch_dataset_updated_at(session, dataset_id=dataset_id, now_utc=now_utc)
            committed_name = ds_rec.name

        create_artifact(
            session,
            artifact_id=artifact_id,
            dataset_id=dataset_id,
            category=artifact_category,
            relative_path=artifact_relative_path,
            sha256_hex=sha256_hex,
            byte_size=byte_size,
            now_utc=now_utc,
        )
        create_source_snapshot(
            session,
            snapshot_id=snapshot_id,
            dataset_id=dataset_id,
            source_artifact_id=artifact_id,
            original_filename=original_filename,
            source_format=source_format,
            sha256_hex=sha256_hex,
            byte_size=byte_size,
            now_utc=now_utc,
        )
        create_ingestion_record(
            session,
            ingestion_id=operation_id,
            idempotency_key=idempotency_key,
            request_fingerprint=request_fingerprint,
            operation_scope=operation_scope,
            dataset_id=dataset_id,
            snapshot_id=snapshot_id,
            artifact_id=artifact_id,
            dataset_name=committed_name,
            original_filename=original_filename,
            source_format=source_format,
            sha256_hex=sha256_hex,
            byte_size=byte_size,
            now_utc=now_utc,
        )
        if callable(before_commit_hook):
            before_commit_hook("during_transaction_before_commit")
        return committed_name


def lookup_snapshot_by_id_tx(
    session_factory: DbSessionFactory,
    snapshot_id: SnapshotId,
) -> tuple[DatasetRecord | None, SourceSnapshotRecord | None, ArtifactRecord | None]:
    """Fetch dataset, snapshot, and backing source artifact by snapshot_id alone."""
    with session_factory() as session:
        snap = get_source_snapshot(session, snapshot_id)
        if snap is None:
            return None, None, None
        ds = get_dataset(session, snap.dataset_id)
        art = get_artifact(session, snap.source_artifact_id)
        return ds, snap, art


def list_committed_canonical_artifacts_tx(
    session_factory: DbSessionFactory,
) -> tuple[ArtifactRecord, ...]:
    """List all committed canonical_dataset derived Parquet artifacts."""
    with session_factory() as session:
        rows = session.scalars(
            select(ArtifactORM)
            .where(ArtifactORM.category == "canonical_dataset")
            .order_by(ArtifactORM.created_at_utc, ArtifactORM.id)
        ).all()
        return tuple(_to_artifact_record(r) for r in rows)


def list_committed_materializations_with_artifacts_tx(
    session_factory: DbSessionFactory,
) -> tuple[tuple[ConnectorMaterializationRecord, ArtifactRecord | None], ...]:
    """List succeeded materializations paired with their derived artifact metadata."""
    with session_factory() as session:
        rows = session.scalars(
            select(ConnectorMaterializationORM)
            .where(ConnectorMaterializationORM.status == "succeeded")
            .order_by(
                ConnectorMaterializationORM.created_at_utc,
                ConnectorMaterializationORM.id,
            )
        ).all()
        return tuple(
            (
                _to_materialization_record(r),
                get_artifact(session, ArtifactId(r.derived_artifact_id))
                if r.derived_artifact_id is not None
                else None,
            )
            for r in rows
        )


def lookup_succeeded_materialization_tx(
    session_factory: DbSessionFactory,
    *,
    source_snapshot_id: SnapshotId,
    source_sha256_hex: str,
    config_fingerprint: str,
    connector_version: str,
    canonical_version: str,
) -> tuple[ConnectorMaterializationRecord | None, ArtifactRecord | None]:
    """Look up an existing succeeded materialization matching full logical identity."""
    with session_factory() as session:
        row = session.scalar(
            select(ConnectorMaterializationORM).where(
                ConnectorMaterializationORM.status == "succeeded",
                ConnectorMaterializationORM.source_snapshot_id == str(source_snapshot_id),
                ConnectorMaterializationORM.source_sha256_hex == source_sha256_hex,
                ConnectorMaterializationORM.config_fingerprint == config_fingerprint,
                ConnectorMaterializationORM.connector_version == connector_version,
                ConnectorMaterializationORM.canonical_version == canonical_version,
            )
        )
        if row is None:
            return None, None
        mat = _to_materialization_record(row)
        art = get_artifact(session, mat.derived_artifact_id) if mat.derived_artifact_id else None
        return mat, art


def lookup_committed_materialization_by_id_tx(
    session_factory: DbSessionFactory,
    materialization_id: MaterializationId,
) -> ConnectorMaterializationRecord | None:
    """Fetch committed materialization record by ID in a fresh session."""
    with session_factory() as session:
        row = session.get(ConnectorMaterializationORM, str(materialization_id))
        return _to_materialization_record(row) if row is not None else None


def commit_materialization_bundle_tx(
    session_factory: DbSessionFactory,
    *,
    materialization_id: MaterializationId,
    dataset_id: DatasetId,
    source_snapshot_id: SnapshotId,
    source_artifact_id: ArtifactId,
    source_sha256_hex: str,
    derived_artifact_id: ArtifactId,
    derived_relative_path: str,
    derived_sha256_hex: str,
    derived_byte_size: int,
    connector_version: str,
    canonical_version: str,
    source_format: str,
    config_fingerprint: str,
    config_json: str,
    schema_fingerprint: str,
    schema_json: str,
    provenance_json: str,
    diagnostics_json: str,
    row_count: int,
    column_count: int,
    created_at_utc: dt.datetime,
    completed_at_utc: dt.datetime,
    before_commit_hook: object | None = None,
) -> ConnectorMaterializationRecord:
    """Atomically register derived canonical_dataset artifact and succeeded materialization."""
    c_ts = ensure_utc_datetime(created_at_utc, field_name="created_at_utc")
    done_ts = ensure_utc_datetime(completed_at_utc, field_name="completed_at_utc")
    with session_scope(session_factory) as session:
        touch_dataset_updated_at(session, dataset_id=dataset_id, now_utc=done_ts)
        create_artifact(
            session,
            artifact_id=derived_artifact_id,
            dataset_id=dataset_id,
            category="canonical_dataset",
            relative_path=derived_relative_path,
            sha256_hex=derived_sha256_hex,
            byte_size=derived_byte_size,
            now_utc=done_ts,
        )
        row = ConnectorMaterializationORM(
            id=str(materialization_id),
            dataset_id=str(dataset_id),
            source_snapshot_id=str(source_snapshot_id),
            source_artifact_id=str(source_artifact_id),
            source_sha256_hex=source_sha256_hex,
            derived_artifact_id=str(derived_artifact_id),
            derived_sha256_hex=derived_sha256_hex,
            derived_byte_size=derived_byte_size,
            connector_version=connector_version,
            canonical_version=canonical_version,
            source_format=source_format,
            config_fingerprint=config_fingerprint,
            config_json=config_json,
            schema_fingerprint=schema_fingerprint,
            schema_json=schema_json,
            provenance_json=provenance_json,
            diagnostics_json=diagnostics_json,
            row_count=row_count,
            column_count=column_count,
            status="succeeded",
            error_code=None,
            created_at_utc=c_ts,
            completed_at_utc=done_ts,
        )
        session.add(row)
        try:
            session.flush()
        except SQLAlchemyError as exc:
            raise _translate_flush_error(exc, entity="connector_materialization") from exc
        if callable(before_commit_hook):
            before_commit_hook("during_transaction_before_commit")
        return _to_materialization_record(row)


def record_failed_materialization_tx(
    session_factory: DbSessionFactory,
    *,
    materialization_id: MaterializationId,
    dataset_id: DatasetId,
    source_snapshot_id: SnapshotId,
    source_artifact_id: ArtifactId,
    source_sha256_hex: str,
    connector_version: str,
    canonical_version: str,
    source_format: str,
    config_fingerprint: str,
    config_json: str,
    diagnostics_json: str,
    error_code: str,
    created_at_utc: dt.datetime,
    completed_at_utc: dt.datetime,
) -> None:
    """Persist an explicit failed materialization state without registering any derived artifact."""
    c_ts = ensure_utc_datetime(created_at_utc, field_name="created_at_utc")
    done_ts = ensure_utc_datetime(completed_at_utc, field_name="completed_at_utc")
    with session_scope(session_factory) as session:
        row = ConnectorMaterializationORM(
            id=str(materialization_id),
            dataset_id=str(dataset_id),
            source_snapshot_id=str(source_snapshot_id),
            source_artifact_id=str(source_artifact_id),
            source_sha256_hex=source_sha256_hex,
            derived_artifact_id=None,
            derived_sha256_hex=None,
            derived_byte_size=0,
            connector_version=connector_version,
            canonical_version=canonical_version,
            source_format=source_format,
            config_fingerprint=config_fingerprint,
            config_json=config_json,
            schema_fingerprint=None,
            schema_json=None,
            provenance_json=None,
            diagnostics_json=diagnostics_json,
            row_count=0,
            column_count=0,
            status="failed",
            error_code=error_code,
            created_at_utc=c_ts,
            completed_at_utc=done_ts,
        )
        session.add(row)
        try:
            session.flush()
        except SQLAlchemyError as exc:
            raise _translate_flush_error(exc, entity="connector_materialization") from exc
