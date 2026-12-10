"""Bounded, read-only metadata registry and history queries without N+1 patterns."""

from __future__ import annotations

import datetime as dt
from collections.abc import Sequence
from dataclasses import dataclass
from typing import Any

from sqlalchemy import and_, case, func, or_, select
from sqlalchemy.orm import Session

from lighthouse_engine.domain.identifiers import (
    ArtifactId,
    DatasetId,
    MaterializationId,
    SnapshotId,
)
from lighthouse_engine.domain.metadata import PaginationCursor
from lighthouse_engine.infrastructure.database.engine import DbSessionFactory
from lighthouse_engine.infrastructure.database.models import (
    ArtifactORM,
    ConnectorMaterializationORM,
    DatasetORM,
    SourceSnapshotORM,
)
from lighthouse_engine.infrastructure.database.repositories import (
    ArtifactRecord,
    ConnectorMaterializationRecord,
    DatasetRecord,
    SourceSnapshotRecord,
    _to_artifact_record,
    _to_dataset_record,
    _to_materialization_record,
    _to_snapshot_record,
    get_dataset,
    get_source_snapshot,
)


@dataclass(frozen=True, slots=True)
class MaterializationSummaryRow:
    """Lightweight projection omitting large schema_json/provenance_json/config_json blobs."""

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
    schema_fingerprint: str | None
    diagnostics_json: str
    row_count: int
    column_count: int
    status: str
    error_code: str | None
    created_at_utc: dt.datetime
    completed_at_utc: dt.datetime


@dataclass(frozen=True, slots=True)
class DatasetRegistryItemRow:
    """Bounded summary projection for one paginated dataset row."""

    dataset: DatasetRecord
    snapshot_count: int
    successful_materialization_count: int
    latest_snapshot: SourceSnapshotRecord | None
    latest_snapshot_attempt: MaterializationSummaryRow | None
    latest_successful_materialization: MaterializationSummaryRow | None


@dataclass(frozen=True, slots=True)
class DatasetDetailQueryResult:
    """Read-only bundle for single-dataset detail retrieval."""

    dataset: DatasetRecord
    snapshot_count: int
    successful_materialization_count: int
    latest_snapshot: SourceSnapshotRecord | None
    latest_snapshot_source_artifact: ArtifactRecord | None
    latest_snapshot_attempt: MaterializationSummaryRow | None
    latest_snapshot_attempt_derived_artifact: ArtifactRecord | None
    latest_successful_materialization: MaterializationSummaryRow | None
    latest_successful_derived_artifact: ArtifactRecord | None


@dataclass(frozen=True, slots=True)
class SnapshotHistoryItemRow:
    """Snapshot history row paired with its latest attempt and latest successful summary."""

    snapshot: SourceSnapshotRecord
    attempt_count: int
    latest_attempt: MaterializationSummaryRow | None
    latest_successful: MaterializationSummaryRow | None


@dataclass(frozen=True, slots=True)
class SnapshotDetailQueryResult:
    """Single source snapshot detail bundle with backing artifact and materialization summaries."""

    dataset: DatasetRecord | None
    snapshot: SourceSnapshotRecord
    source_artifact: ArtifactRecord | None
    attempt_count: int
    succeeded_count: int
    failed_count: int
    latest_attempt: MaterializationSummaryRow | None
    latest_successful: MaterializationSummaryRow | None
    latest_successful_derived_artifact: ArtifactRecord | None


@dataclass(frozen=True, slots=True)
class MaterializationDetailQueryResult:
    """Full materialization row paired with parent metadata and optional derived artifact."""

    dataset: DatasetRecord | None
    snapshot: SourceSnapshotRecord | None
    materialization: ConnectorMaterializationRecord
    source_artifact: ArtifactRecord | None
    derived_artifact: ArtifactRecord | None


def _summary_columns() -> tuple[Any, ...]:
    """Select only compact metadata columns, excluding large config/schema/provenance JSON."""
    return (
        ConnectorMaterializationORM.id,
        ConnectorMaterializationORM.dataset_id,
        ConnectorMaterializationORM.source_snapshot_id,
        ConnectorMaterializationORM.source_artifact_id,
        ConnectorMaterializationORM.source_sha256_hex,
        ConnectorMaterializationORM.derived_artifact_id,
        ConnectorMaterializationORM.derived_sha256_hex,
        ConnectorMaterializationORM.derived_byte_size,
        ConnectorMaterializationORM.connector_version,
        ConnectorMaterializationORM.canonical_version,
        ConnectorMaterializationORM.source_format,
        ConnectorMaterializationORM.config_fingerprint,
        ConnectorMaterializationORM.schema_fingerprint,
        ConnectorMaterializationORM.diagnostics_json,
        ConnectorMaterializationORM.row_count,
        ConnectorMaterializationORM.column_count,
        ConnectorMaterializationORM.status,
        ConnectorMaterializationORM.error_code,
        ConnectorMaterializationORM.created_at_utc,
        ConnectorMaterializationORM.completed_at_utc,
    )


def _row_to_mat_summary(row: Any) -> MaterializationSummaryRow:
    return MaterializationSummaryRow(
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
        schema_fingerprint=row.schema_fingerprint,
        diagnostics_json=row.diagnostics_json,
        row_count=row.row_count,
        column_count=row.column_count,
        status=row.status,
        error_code=row.error_code,
        created_at_utc=row.created_at_utc,
        completed_at_utc=row.completed_at_utc,
    )


def _keyset_desc_predicate(
    ts_col: Any,
    id_col: Any,
    cursor: PaginationCursor | None,
) -> Any | None:
    if cursor is None:
        return None
    return or_(
        ts_col < cursor.created_at_utc,
        and_(ts_col == cursor.created_at_utc, id_col < cursor.record_id),
    )


def _fetch_artifacts_map(
    session: Session,
    artifact_ids: Sequence[ArtifactId],
) -> dict[str, ArtifactRecord]:
    unique_ids = sorted({str(aid) for aid in artifact_ids})
    if not unique_ids:
        return {}
    rows = session.scalars(select(ArtifactORM).where(ArtifactORM.id.in_(unique_ids))).all()
    return {r.id: _to_artifact_record(r) for r in rows}


def _fetch_latest_snapshot_attempts(
    session: Session,
    snapshot_ids: Sequence[str],
) -> tuple[dict[str, MaterializationSummaryRow], dict[str, int]]:
    if not snapshot_ids:
        return {}, {}
    sub = (
        select(
            *_summary_columns(),
            func.count()
            .over(partition_by=ConnectorMaterializationORM.source_snapshot_id)
            .label("cnt"),
            func.row_number()
            .over(
                partition_by=ConnectorMaterializationORM.source_snapshot_id,
                order_by=(
                    ConnectorMaterializationORM.created_at_utc.desc(),
                    ConnectorMaterializationORM.id.desc(),
                ),
            )
            .label("rn"),
        )
        .where(ConnectorMaterializationORM.source_snapshot_id.in_(snapshot_ids))
        .subquery()
    )
    rows = session.execute(select(sub).where(sub.c.rn == 1)).all()
    by_snap: dict[str, MaterializationSummaryRow] = {}
    counts: dict[str, int] = {}
    for row in rows:
        summary = _row_to_mat_summary(row)
        by_snap[str(summary.source_snapshot_id)] = summary
        counts[str(summary.source_snapshot_id)] = int(row.cnt)
    return by_snap, counts


def _fetch_latest_succeeded_by_snapshot(
    session: Session,
    snapshot_ids: Sequence[str],
) -> dict[str, MaterializationSummaryRow]:
    if not snapshot_ids:
        return {}
    sub = (
        select(
            *_summary_columns(),
            func.row_number()
            .over(
                partition_by=ConnectorMaterializationORM.source_snapshot_id,
                order_by=(
                    ConnectorMaterializationORM.created_at_utc.desc(),
                    ConnectorMaterializationORM.id.desc(),
                ),
            )
            .label("rn"),
        )
        .where(
            ConnectorMaterializationORM.source_snapshot_id.in_(snapshot_ids),
            ConnectorMaterializationORM.status == "succeeded",
        )
        .subquery()
    )
    rows = session.execute(select(sub).where(sub.c.rn == 1)).all()
    out: dict[str, MaterializationSummaryRow] = {}
    for row in rows:
        summary = _row_to_mat_summary(row)
        out[str(summary.source_snapshot_id)] = summary
    return out


def list_datasets_page_tx(
    session_factory: DbSessionFactory,
    *,
    limit: int,
    cursor: PaginationCursor | None,
) -> tuple[tuple[DatasetRegistryItemRow, ...], bool]:
    """Fetch bounded keyset-paginated dataset registry page in constant (<=4) SQL queries."""
    with session_factory() as session:
        stmt = select(DatasetORM)
        pred = _keyset_desc_predicate(DatasetORM.created_at_utc, DatasetORM.id, cursor)
        if pred is not None:
            stmt = stmt.where(pred)
        stmt = stmt.order_by(DatasetORM.created_at_utc.desc(), DatasetORM.id.desc()).limit(
            limit + 1
        )
        ds_rows = list(session.scalars(stmt).all())
        has_more = len(ds_rows) > limit
        page_rows = ds_rows[:limit]
        if not page_rows:
            return (), False

        ds_ids = [r.id for r in page_rows]

        # Query 2: Latest snapshot + per-dataset snapshot count via SQLite window function
        snap_sub = (
            select(
                SourceSnapshotORM,
                func.count().over(partition_by=SourceSnapshotORM.dataset_id).label("snap_count"),
                func.row_number()
                .over(
                    partition_by=SourceSnapshotORM.dataset_id,
                    order_by=(SourceSnapshotORM.created_at_utc.desc(), SourceSnapshotORM.id.desc()),
                )
                .label("rn"),
            )
            .where(SourceSnapshotORM.dataset_id.in_(ds_ids))
            .subquery()
        )
        latest_snap_by_ds: dict[str, SourceSnapshotRecord] = {}
        snap_count_by_ds: dict[str, int] = {}
        for row in session.execute(select(snap_sub).where(snap_sub.c.rn == 1)).all():
            snap_rec = SourceSnapshotRecord(
                id=SnapshotId(row.id),
                dataset_id=DatasetId(row.dataset_id),
                source_artifact_id=ArtifactId(row.source_artifact_id),
                original_filename=row.original_filename,
                source_format=row.source_format,
                sha256_hex=row.sha256_hex,
                byte_size=row.byte_size,
                created_at_utc=row.created_at_utc,
            )
            latest_snap_by_ds[row.dataset_id] = snap_rec
            snap_count_by_ds[row.dataset_id] = int(row.snap_count)

        latest_snap_ids = [str(s.id) for s in latest_snap_by_ds.values()]
        # Query 3: Latest materialization attempt per dataset's latest snapshot (compact projection)
        latest_attempt_by_snap, _ = _fetch_latest_snapshot_attempts(session, latest_snap_ids)

        # Query 4: Most recent successful materialization + succeeded count per dataset
        succ_sub = (
            select(
                *_summary_columns(),
                func.count()
                .over(partition_by=ConnectorMaterializationORM.dataset_id)
                .label("succ_count"),
                func.row_number()
                .over(
                    partition_by=ConnectorMaterializationORM.dataset_id,
                    order_by=(
                        ConnectorMaterializationORM.created_at_utc.desc(),
                        ConnectorMaterializationORM.id.desc(),
                    ),
                )
                .label("rn"),
            )
            .where(
                ConnectorMaterializationORM.dataset_id.in_(ds_ids),
                ConnectorMaterializationORM.status == "succeeded",
            )
            .subquery()
        )
        succ_by_ds: dict[str, MaterializationSummaryRow] = {}
        succ_count_by_ds: dict[str, int] = {}
        for row in session.execute(select(succ_sub).where(succ_sub.c.rn == 1)).all():
            summary = _row_to_mat_summary(row)
            succ_by_ds[str(summary.dataset_id)] = summary
            succ_count_by_ds[str(summary.dataset_id)] = int(row.succ_count)

        items: list[DatasetRegistryItemRow] = []
        for ds_orm in page_rows:
            ds_rec = _to_dataset_record(ds_orm)
            snap = latest_snap_by_ds.get(ds_orm.id)
            attempt = latest_attempt_by_snap.get(str(snap.id)) if snap is not None else None
            items.append(
                DatasetRegistryItemRow(
                    dataset=ds_rec,
                    snapshot_count=snap_count_by_ds.get(ds_orm.id, 0),
                    successful_materialization_count=succ_count_by_ds.get(ds_orm.id, 0),
                    latest_snapshot=snap,
                    latest_snapshot_attempt=attempt,
                    latest_successful_materialization=succ_by_ds.get(ds_orm.id),
                )
            )
        return tuple(items), has_more


def get_dataset_detail_bundle_tx(
    session_factory: DbSessionFactory,
    dataset_id: DatasetId,
) -> DatasetDetailQueryResult | None:
    """Fetch complete single-dataset summary metadata and referenced artifacts in one session."""
    with session_factory() as session:
        ds = get_dataset(session, dataset_id)
        if ds is None:
            return None

        snap_count = int(
            session.scalar(
                select(func.count())
                .select_from(SourceSnapshotORM)
                .where(SourceSnapshotORM.dataset_id == str(dataset_id))
            )
            or 0
        )
        latest_snap_orm = session.scalar(
            select(SourceSnapshotORM)
            .where(SourceSnapshotORM.dataset_id == str(dataset_id))
            .order_by(SourceSnapshotORM.created_at_utc.desc(), SourceSnapshotORM.id.desc())
            .limit(1)
        )
        latest_snap = _to_snapshot_record(latest_snap_orm) if latest_snap_orm is not None else None

        latest_attempt: MaterializationSummaryRow | None = None
        if latest_snap is not None:
            row_att = session.execute(
                select(*_summary_columns())
                .where(ConnectorMaterializationORM.source_snapshot_id == str(latest_snap.id))
                .order_by(
                    ConnectorMaterializationORM.created_at_utc.desc(),
                    ConnectorMaterializationORM.id.desc(),
                )
                .limit(1)
            ).first()
            if row_att is not None:
                latest_attempt = _row_to_mat_summary(row_att)

        succ_count = int(
            session.scalar(
                select(func.count())
                .select_from(ConnectorMaterializationORM)
                .where(
                    ConnectorMaterializationORM.dataset_id == str(dataset_id),
                    ConnectorMaterializationORM.status == "succeeded",
                )
            )
            or 0
        )
        row_succ = session.execute(
            select(*_summary_columns())
            .where(
                ConnectorMaterializationORM.dataset_id == str(dataset_id),
                ConnectorMaterializationORM.status == "succeeded",
            )
            .order_by(
                ConnectorMaterializationORM.created_at_utc.desc(),
                ConnectorMaterializationORM.id.desc(),
            )
            .limit(1)
        ).first()
        latest_succ = _row_to_mat_summary(row_succ) if row_succ is not None else None

        art_ids: list[ArtifactId] = []
        if latest_snap is not None:
            art_ids.append(latest_snap.source_artifact_id)
        if latest_attempt is not None and latest_attempt.derived_artifact_id is not None:
            art_ids.append(latest_attempt.derived_artifact_id)
        if latest_succ is not None and latest_succ.derived_artifact_id is not None:
            art_ids.append(latest_succ.derived_artifact_id)
        art_map = _fetch_artifacts_map(session, art_ids)

        return DatasetDetailQueryResult(
            dataset=ds,
            snapshot_count=snap_count,
            successful_materialization_count=succ_count,
            latest_snapshot=latest_snap,
            latest_snapshot_source_artifact=(
                art_map.get(str(latest_snap.source_artifact_id)) if latest_snap else None
            ),
            latest_snapshot_attempt=latest_attempt,
            latest_snapshot_attempt_derived_artifact=(
                art_map.get(str(latest_attempt.derived_artifact_id))
                if latest_attempt and latest_attempt.derived_artifact_id is not None
                else None
            ),
            latest_successful_materialization=latest_succ,
            latest_successful_derived_artifact=(
                art_map.get(str(latest_succ.derived_artifact_id))
                if latest_succ and latest_succ.derived_artifact_id is not None
                else None
            ),
        )


def list_dataset_snapshots_page_tx(
    session_factory: DbSessionFactory,
    *,
    dataset_id: DatasetId,
    limit: int,
    cursor: PaginationCursor | None,
) -> tuple[bool, tuple[SnapshotHistoryItemRow, ...], bool]:
    """Return (dataset_exists, paginated snapshot history items, has_more)."""
    with session_factory() as session:
        if get_dataset(session, dataset_id) is None:
            return False, (), False

        stmt = select(SourceSnapshotORM).where(SourceSnapshotORM.dataset_id == str(dataset_id))
        pred = _keyset_desc_predicate(
            SourceSnapshotORM.created_at_utc, SourceSnapshotORM.id, cursor
        )
        if pred is not None:
            stmt = stmt.where(pred)
        stmt = stmt.order_by(
            SourceSnapshotORM.created_at_utc.desc(), SourceSnapshotORM.id.desc()
        ).limit(limit + 1)

        snap_rows = list(session.scalars(stmt).all())
        has_more = len(snap_rows) > limit
        page_snaps = snap_rows[:limit]
        if not page_snaps:
            return True, (), False

        snap_ids = [s.id for s in page_snaps]
        latest_attempts, attempt_counts = _fetch_latest_snapshot_attempts(session, snap_ids)
        latest_succeeded = _fetch_latest_succeeded_by_snapshot(session, snap_ids)

        items = tuple(
            SnapshotHistoryItemRow(
                snapshot=_to_snapshot_record(s),
                attempt_count=attempt_counts.get(s.id, 0),
                latest_attempt=latest_attempts.get(s.id),
                latest_successful=latest_succeeded.get(s.id),
            )
            for s in page_snaps
        )
        return True, items, has_more


def get_snapshot_detail_bundle_tx(
    session_factory: DbSessionFactory,
    snapshot_id: SnapshotId,
) -> SnapshotDetailQueryResult | None:
    """Fetch single source snapshot, backing artifact, and materialization summary."""
    with session_factory() as session:
        snap = get_source_snapshot(session, snapshot_id)
        if snap is None:
            return None
        ds = get_dataset(session, snap.dataset_id)

        counts_row = session.execute(
            select(
                func.count().label("total"),
                func.sum(
                    case((ConnectorMaterializationORM.status == "succeeded", 1), else_=0)
                ).label("succ"),
                func.sum(case((ConnectorMaterializationORM.status == "failed", 1), else_=0)).label(
                    "fail"
                ),
            ).where(ConnectorMaterializationORM.source_snapshot_id == str(snapshot_id))
        ).first()
        attempt_count = int(counts_row.total or 0) if counts_row else 0
        succ_count = int(counts_row.succ or 0) if counts_row else 0
        fail_count = int(counts_row.fail or 0) if counts_row else 0

        att_row = session.execute(
            select(*_summary_columns())
            .where(ConnectorMaterializationORM.source_snapshot_id == str(snapshot_id))
            .order_by(
                ConnectorMaterializationORM.created_at_utc.desc(),
                ConnectorMaterializationORM.id.desc(),
            )
            .limit(1)
        ).first()
        latest_attempt = _row_to_mat_summary(att_row) if att_row is not None else None

        succ_row = session.execute(
            select(*_summary_columns())
            .where(
                ConnectorMaterializationORM.source_snapshot_id == str(snapshot_id),
                ConnectorMaterializationORM.status == "succeeded",
            )
            .order_by(
                ConnectorMaterializationORM.created_at_utc.desc(),
                ConnectorMaterializationORM.id.desc(),
            )
            .limit(1)
        ).first()
        latest_succ = _row_to_mat_summary(succ_row) if succ_row is not None else None

        art_ids = [snap.source_artifact_id]
        if latest_succ is not None and latest_succ.derived_artifact_id is not None:
            art_ids.append(latest_succ.derived_artifact_id)
        art_map = _fetch_artifacts_map(session, art_ids)

        return SnapshotDetailQueryResult(
            dataset=ds,
            snapshot=snap,
            source_artifact=art_map.get(str(snap.source_artifact_id)),
            attempt_count=attempt_count,
            succeeded_count=succ_count,
            failed_count=fail_count,
            latest_attempt=latest_attempt,
            latest_successful=latest_succ,
            latest_successful_derived_artifact=(
                art_map.get(str(latest_succ.derived_artifact_id))
                if latest_succ and latest_succ.derived_artifact_id is not None
                else None
            ),
        )


def list_snapshot_materializations_page_tx(
    session_factory: DbSessionFactory,
    *,
    snapshot_id: SnapshotId,
    limit: int,
    cursor: PaginationCursor | None,
    status_filter: str | None = None,
) -> tuple[bool, tuple[MaterializationSummaryRow, ...], bool]:
    """Return (snapshot_exists, paginated compact materialization summaries, has_more)."""
    with session_factory() as session:
        if get_source_snapshot(session, snapshot_id) is None:
            return False, (), False

        stmt = select(*_summary_columns()).where(
            ConnectorMaterializationORM.source_snapshot_id == str(snapshot_id)
        )
        if status_filter is not None:
            stmt = stmt.where(ConnectorMaterializationORM.status == status_filter)
        pred = _keyset_desc_predicate(
            ConnectorMaterializationORM.created_at_utc,
            ConnectorMaterializationORM.id,
            cursor,
        )
        if pred is not None:
            stmt = stmt.where(pred)
        stmt = stmt.order_by(
            ConnectorMaterializationORM.created_at_utc.desc(),
            ConnectorMaterializationORM.id.desc(),
        ).limit(limit + 1)

        rows = list(session.execute(stmt).all())
        has_more = len(rows) > limit
        items = tuple(_row_to_mat_summary(r) for r in rows[:limit])
        return True, items, has_more


def get_materialization_detail_bundle_tx(
    session_factory: DbSessionFactory,
    materialization_id: MaterializationId,
) -> MaterializationDetailQueryResult | None:
    """Fetch complete persisted materialization metadata and referenced source/derived artifacts."""
    with session_factory() as session:
        row = session.get(ConnectorMaterializationORM, str(materialization_id))
        if row is None:
            return None
        mat = _to_materialization_record(row)
        ds = get_dataset(session, mat.dataset_id)
        snap = get_source_snapshot(session, mat.source_snapshot_id)

        art_ids = [mat.source_artifact_id]
        if mat.derived_artifact_id is not None:
            art_ids.append(mat.derived_artifact_id)
        art_map = _fetch_artifacts_map(session, art_ids)

        return MaterializationDetailQueryResult(
            dataset=ds,
            snapshot=snap,
            materialization=mat,
            source_artifact=art_map.get(str(mat.source_artifact_id)),
            derived_artifact=(
                art_map.get(str(mat.derived_artifact_id))
                if mat.derived_artifact_id is not None
                else None
            ),
        )
