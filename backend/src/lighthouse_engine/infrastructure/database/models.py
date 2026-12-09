"""SQLAlchemy ORM metadata models for Lighthouse initial persistence foundation."""

from __future__ import annotations

import datetime as dt

from sqlalchemy import (
    CheckConstraint,
    ForeignKey,
    ForeignKeyConstraint,
    Index,
    Integer,
    String,
    Text,
    UniqueConstraint,
    text,
)
from sqlalchemy.engine import Dialect
from sqlalchemy.orm import DeclarativeBase, Mapped, mapped_column
from sqlalchemy.types import TypeDecorator

from lighthouse_engine.domain.models import ensure_utc_datetime


class UtcDateTime(TypeDecorator[dt.datetime]):
    """Persist timezone-aware UTC timestamps reliably in SQLite as ISO-8601 UTC text."""

    impl = String(64)
    cache_ok = True

    def process_bind_param(self, value: dt.datetime | None, dialect: Dialect) -> str | None:
        if value is None:
            return None
        return ensure_utc_datetime(value).isoformat()

    def process_result_value(self, value: str | None, dialect: Dialect) -> dt.datetime | None:
        if value is None:
            return None
        parsed = dt.datetime.fromisoformat(value)
        return ensure_utc_datetime(parsed)


class Base(DeclarativeBase):
    """Declarative base for Lighthouse production SQLite metadata."""


class DatasetORM(Base):
    """Persistent dataset metadata (display name is never a filesystem path)."""

    __tablename__ = "datasets"

    id: Mapped[str] = mapped_column(String(64), primary_key=True)
    name: Mapped[str] = mapped_column(String(255), nullable=False)
    created_at_utc: Mapped[dt.datetime] = mapped_column(UtcDateTime(), nullable=False)
    updated_at_utc: Mapped[dt.datetime] = mapped_column(UtcDateTime(), nullable=False)


class ArtifactORM(Base):
    """Persistent workspace-relative artifact ownership metadata."""

    __tablename__ = "artifacts"
    __table_args__ = (
        UniqueConstraint("id", "dataset_id", name="uq_artifacts_id_dataset"),
        CheckConstraint("byte_size >= 0", name="ck_artifacts_byte_size_non_negative"),
        CheckConstraint(
            "category IN ('source_snapshot', 'canonical_dataset', 'processed_output', "
            "'quarantine', 'staging', 'orphan', 'preview')",
            name="ck_artifacts_category_valid",
        ),
        Index("ix_artifacts_dataset_category", "dataset_id", "category"),
    )

    id: Mapped[str] = mapped_column(String(64), primary_key=True)
    dataset_id: Mapped[str] = mapped_column(
        String(64),
        ForeignKey("datasets.id", ondelete="RESTRICT"),
        nullable=False,
    )
    category: Mapped[str] = mapped_column(String(32), nullable=False)
    relative_path: Mapped[str] = mapped_column(String(512), nullable=False, unique=True)
    sha256_hex: Mapped[str] = mapped_column(String(64), nullable=False)
    byte_size: Mapped[int] = mapped_column(Integer, nullable=False)
    created_at_utc: Mapped[dt.datetime] = mapped_column(UtcDateTime(), nullable=False)


class SourceSnapshotORM(Base):
    """Immutable retained source snapshot metadata bound to same-dataset artifact."""

    __tablename__ = "source_snapshots"
    __table_args__ = (
        ForeignKeyConstraint(
            ["source_artifact_id", "dataset_id"],
            ["artifacts.id", "artifacts.dataset_id"],
            ondelete="RESTRICT",
            name="fk_snapshots_artifact_same_dataset",
        ),
        CheckConstraint("byte_size >= 0", name="ck_snapshots_byte_size_non_negative"),
        CheckConstraint(
            "source_format IN ('csv', 'xlsx')",
            name="ck_snapshots_source_format_valid",
        ),
        Index("ix_source_snapshots_dataset_created", "dataset_id", "created_at_utc"),
    )

    id: Mapped[str] = mapped_column(String(64), primary_key=True)
    dataset_id: Mapped[str] = mapped_column(
        String(64),
        ForeignKey("datasets.id", ondelete="RESTRICT"),
        nullable=False,
    )
    source_artifact_id: Mapped[str] = mapped_column(String(64), nullable=False, unique=True)
    original_filename: Mapped[str] = mapped_column(String(255), nullable=False)
    source_format: Mapped[str] = mapped_column(String(16), nullable=False)
    sha256_hex: Mapped[str] = mapped_column(String(64), nullable=False)
    byte_size: Mapped[int] = mapped_column(Integer, nullable=False)
    created_at_utc: Mapped[dt.datetime] = mapped_column(UtcDateTime(), nullable=False)


class IngestionRecordORM(Base):
    """Committed source-ingestion idempotency and provenance ledger."""

    __tablename__ = "ingestion_records"
    __table_args__ = (
        UniqueConstraint("idempotency_key", name="uq_ingestion_records_idempotency_key"),
        UniqueConstraint("snapshot_id", name="uq_ingestion_records_snapshot_id"),
        UniqueConstraint("artifact_id", name="uq_ingestion_records_artifact_id"),
        UniqueConstraint("snapshot_id", "dataset_id", name="uq_ingestion_snapshot_dataset"),
        ForeignKeyConstraint(
            ["artifact_id", "dataset_id"],
            ["artifacts.id", "artifacts.dataset_id"],
            ondelete="RESTRICT",
            name="fk_ingestion_artifact_same_dataset",
        ),
        CheckConstraint("byte_size > 0", name="ck_ingestion_byte_size_positive"),
        CheckConstraint(
            "source_format IN ('csv', 'xlsx')",
            name="ck_ingestion_source_format_valid",
        ),
        CheckConstraint(
            "operation_scope IN ('create_dataset', 'add_snapshot')",
            name="ck_ingestion_scope_valid",
        ),
    )

    id: Mapped[str] = mapped_column(String(64), primary_key=True)
    idempotency_key: Mapped[str] = mapped_column(String(128), nullable=False)
    request_fingerprint: Mapped[str] = mapped_column(String(64), nullable=False)
    operation_scope: Mapped[str] = mapped_column(String(32), nullable=False)
    dataset_id: Mapped[str] = mapped_column(
        String(64),
        ForeignKey("datasets.id", ondelete="RESTRICT"),
        nullable=False,
    )
    snapshot_id: Mapped[str] = mapped_column(
        String(64),
        ForeignKey("source_snapshots.id", ondelete="RESTRICT"),
        nullable=False,
    )
    artifact_id: Mapped[str] = mapped_column(String(64), nullable=False)
    dataset_name: Mapped[str] = mapped_column(String(255), nullable=False)
    original_filename: Mapped[str] = mapped_column(String(255), nullable=False)
    source_format: Mapped[str] = mapped_column(String(16), nullable=False)
    sha256_hex: Mapped[str] = mapped_column(String(64), nullable=False)
    byte_size: Mapped[int] = mapped_column(Integer, nullable=False)
    created_at_utc: Mapped[dt.datetime] = mapped_column(UtcDateTime(), nullable=False)


class ConnectorMaterializationORM(Base):
    """Persistent derived canonical Parquet provenance and reproducibility record."""

    __tablename__ = "connector_materializations"
    __table_args__ = (
        ForeignKeyConstraint(["dataset_id"], ["datasets.id"], ondelete="RESTRICT"),
        ForeignKeyConstraint(["source_snapshot_id"], ["source_snapshots.id"], ondelete="RESTRICT"),
        ForeignKeyConstraint(["source_artifact_id"], ["artifacts.id"], ondelete="RESTRICT"),
        ForeignKeyConstraint(
            ["derived_artifact_id", "dataset_id"],
            ["artifacts.id", "artifacts.dataset_id"],
            ondelete="RESTRICT",
            name="fk_materializations_derived_artifact_same_dataset",
        ),
        UniqueConstraint("derived_artifact_id", name="uq_materializations_derived_artifact"),
        Index(
            "uq_materializations_succeeded_identity",
            "source_snapshot_id",
            "source_sha256_hex",
            "config_fingerprint",
            "connector_version",
            "canonical_version",
            unique=True,
            sqlite_where=text("status = 'succeeded'"),
        ),
        CheckConstraint(
            "source_format IN ('csv', 'xlsx')",
            name="ck_materializations_source_format",
        ),
        CheckConstraint(
            "status IN ('succeeded', 'failed')",
            name="ck_materializations_status",
        ),
        CheckConstraint(
            "row_count >= 0 AND column_count >= 0 AND derived_byte_size >= 0",
            name="ck_materializations_counts_non_negative",
        ),
        Index(
            "ix_materializations_snapshot_created",
            "source_snapshot_id",
            "created_at_utc",
        ),
    )

    id: Mapped[str] = mapped_column(String(64), primary_key=True)
    dataset_id: Mapped[str] = mapped_column(String(64), nullable=False)
    source_snapshot_id: Mapped[str] = mapped_column(String(64), nullable=False)
    source_artifact_id: Mapped[str] = mapped_column(String(64), nullable=False)
    source_sha256_hex: Mapped[str] = mapped_column(String(64), nullable=False)
    derived_artifact_id: Mapped[str | None] = mapped_column(String(64), nullable=True)
    derived_sha256_hex: Mapped[str | None] = mapped_column(String(64), nullable=True)
    derived_byte_size: Mapped[int] = mapped_column(Integer, nullable=False, default=0)
    connector_version: Mapped[str] = mapped_column(String(32), nullable=False)
    canonical_version: Mapped[str] = mapped_column(String(32), nullable=False)
    source_format: Mapped[str] = mapped_column(String(16), nullable=False)
    config_fingerprint: Mapped[str] = mapped_column(String(64), nullable=False)
    config_json: Mapped[str] = mapped_column(Text, nullable=False)
    schema_fingerprint: Mapped[str | None] = mapped_column(String(64), nullable=True)
    schema_json: Mapped[str | None] = mapped_column(Text, nullable=True)
    provenance_json: Mapped[str | None] = mapped_column(Text, nullable=True)
    diagnostics_json: Mapped[str] = mapped_column(Text, nullable=False)
    row_count: Mapped[int] = mapped_column(Integer, nullable=False, default=0)
    column_count: Mapped[int] = mapped_column(Integer, nullable=False, default=0)
    status: Mapped[str] = mapped_column(String(16), nullable=False)
    error_code: Mapped[str | None] = mapped_column(String(64), nullable=True)
    created_at_utc: Mapped[dt.datetime] = mapped_column(UtcDateTime(), nullable=False)
    completed_at_utc: Mapped[dt.datetime] = mapped_column(UtcDateTime(), nullable=False)
