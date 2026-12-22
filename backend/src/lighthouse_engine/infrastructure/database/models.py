"""SQLAlchemy ORM metadata models for Lighthouse initial persistence foundation."""

from __future__ import annotations

import datetime as dt

from sqlalchemy import (
    Boolean,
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
        Index("uq_snapshots_id_dataset", "id", "dataset_id", unique=True),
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
        Index(
            "uq_materializations_ownership",
            "id",
            "dataset_id",
            "source_snapshot_id",
            "derived_artifact_id",
            unique=True,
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


class ProfilingRecordORM(Base):
    """Persistent validated aggregate profile bound to one exact materialization."""

    __tablename__ = "profiling_records"
    __table_args__ = (
        ForeignKeyConstraint(
            ["canonical_artifact_id", "dataset_id"],
            ["artifacts.id", "artifacts.dataset_id"],
            ondelete="RESTRICT",
            name="fk_profiling_artifact_same_dataset",
        ),
        ForeignKeyConstraint(
            ["source_snapshot_id", "dataset_id"],
            ["source_snapshots.id", "source_snapshots.dataset_id"],
            ondelete="RESTRICT",
            name="fk_profiling_snapshot_same_dataset",
        ),
        ForeignKeyConstraint(
            ["materialization_id", "dataset_id", "source_snapshot_id", "canonical_artifact_id"],
            [
                "connector_materializations.id",
                "connector_materializations.dataset_id",
                "connector_materializations.source_snapshot_id",
                "connector_materializations.derived_artifact_id",
            ],
            ondelete="RESTRICT",
            name="fk_profiling_materialization_same_ownership",
        ),
        UniqueConstraint(
            "profile_identity_fingerprint",
            name="uq_profiling_records_identity",
        ),
        CheckConstraint(
            "length(canonical_artifact_sha256) = 64",
            name="ck_profiling_artifact_sha256_length",
        ),
        CheckConstraint(
            "length(canonical_schema_fingerprint) = 64",
            name="ck_profiling_schema_fingerprint_length",
        ),
        CheckConstraint(
            "length(configuration_fingerprint) = 64",
            name="ck_profiling_config_fingerprint_length",
        ),
        CheckConstraint(
            "length(profile_identity_fingerprint) = 64",
            name="ck_profiling_identity_fingerprint_length",
        ),
        CheckConstraint(
            "length(profile_result_sha256) = 64",
            name="ck_profiling_result_sha256_length",
        ),
        CheckConstraint("profile_byte_size >= 0", name="ck_profiling_byte_size_non_negative"),
        Index(
            "ix_profiling_records_materialization_created", "materialization_id", "created_at_utc"
        ),
        Index("ix_profiling_records_dataset_created", "dataset_id", "created_at_utc"),
        Index(
            "uq_profiling_records_ownership",
            "id",
            "dataset_id",
            "source_snapshot_id",
            "materialization_id",
            "canonical_artifact_id",
            "profile_identity_fingerprint",
            "profile_result_sha256",
            unique=True,
        ),
    )

    id: Mapped[str] = mapped_column(String(64), primary_key=True)
    dataset_id: Mapped[str] = mapped_column(
        String(64),
        ForeignKey("datasets.id", ondelete="RESTRICT"),
        nullable=False,
    )
    source_snapshot_id: Mapped[str] = mapped_column(
        String(64),
        ForeignKey("source_snapshots.id", ondelete="RESTRICT"),
        nullable=False,
    )
    materialization_id: Mapped[str] = mapped_column(
        String(64),
        ForeignKey("connector_materializations.id", ondelete="RESTRICT"),
        nullable=False,
    )
    canonical_artifact_id: Mapped[str] = mapped_column(
        String(64),
        ForeignKey("artifacts.id", ondelete="RESTRICT"),
        nullable=False,
    )
    canonical_artifact_sha256: Mapped[str] = mapped_column(String(64), nullable=False)
    canonical_schema_fingerprint: Mapped[str] = mapped_column(String(64), nullable=False)
    configuration_fingerprint: Mapped[str] = mapped_column(String(64), nullable=False)
    algorithm_version: Mapped[str] = mapped_column(String(64), nullable=False)
    result_schema_version: Mapped[str] = mapped_column(String(64), nullable=False)
    profile_identity_fingerprint: Mapped[str] = mapped_column(String(64), nullable=False)
    profile_json: Mapped[str] = mapped_column(Text, nullable=False)
    profile_result_sha256: Mapped[str] = mapped_column(String(64), nullable=False)
    profile_byte_size: Mapped[int] = mapped_column(Integer, nullable=False)
    created_at_utc: Mapped[dt.datetime] = mapped_column(UtcDateTime(), nullable=False)


class DeletionOperationORM(Base):
    """Durable crash-safe deletion journal surviving target dataset metadata removal."""

    __tablename__ = "deletion_operations"
    __table_args__ = (
        UniqueConstraint("auth_nonce_sha256", name="uq_deletion_operations_auth_nonce"),
        Index(
            "uq_deletion_operations_auth_token",
            "auth_token_sha256",
            unique=True,
            sqlite_where=text("auth_token_sha256 IS NOT NULL"),
        ),
        Index(
            "uq_deletion_operations_active_dataset",
            "dataset_id",
            unique=True,
            sqlite_where=text("status NOT IN ('completed', 'rolled_back')"),
        ),
        Index(
            "ix_deletion_operations_status_created",
            "status",
            "created_at_utc",
        ),
        CheckConstraint(
            "status IN ('authorized', 'staging', 'staged', 'metadata_committed', "
            "'purging', 'completed', 'rollback_pending', 'rolled_back', 'recovery_blocked')",
            name="ck_deletion_operations_status_valid",
        ),
        CheckConstraint(
            "eligibility IN ('eligible', 'eligible_with_warnings')",
            name="ck_deletion_operations_eligibility_valid",
        ),
        CheckConstraint(
            "operation_version >= 1 "
            "AND expected_snapshot_count >= 0 AND expected_ingestion_count >= 0 "
            "AND expected_materialization_count >= 0 AND expected_artifact_count >= 0 "
            "AND deleted_snapshot_count >= 0 AND deleted_ingestion_count >= 0 "
            "AND deleted_materialization_count >= 0 AND deleted_artifact_count >= 0 "
            "AND purged_file_count >= 0 AND missing_file_count >= 0 AND restored_file_count >= 0",
            name="ck_deletion_operations_counts_non_negative",
        ),
    )

    id: Mapped[str] = mapped_column(String(64), primary_key=True)
    dataset_id: Mapped[str] = mapped_column(String(64), nullable=False)
    operation_version: Mapped[int] = mapped_column(Integer, nullable=False, default=1)
    plan_fingerprint: Mapped[str] = mapped_column(String(64), nullable=False)
    auth_nonce_sha256: Mapped[str] = mapped_column(String(64), nullable=False)
    auth_token_sha256: Mapped[str | None] = mapped_column(String(64), nullable=True)
    status: Mapped[str] = mapped_column(String(32), nullable=False)
    eligibility: Mapped[str] = mapped_column(String(32), nullable=False)
    staging_relpath: Mapped[str | None] = mapped_column(String(512), nullable=True)
    expected_snapshot_count: Mapped[int] = mapped_column(Integer, nullable=False)
    expected_ingestion_count: Mapped[int] = mapped_column(Integer, nullable=False)
    expected_materialization_count: Mapped[int] = mapped_column(Integer, nullable=False)
    expected_artifact_count: Mapped[int] = mapped_column(Integer, nullable=False)
    deleted_snapshot_count: Mapped[int] = mapped_column(Integer, nullable=False, default=0)
    deleted_ingestion_count: Mapped[int] = mapped_column(Integer, nullable=False, default=0)
    deleted_materialization_count: Mapped[int] = mapped_column(Integer, nullable=False, default=0)
    deleted_artifact_count: Mapped[int] = mapped_column(Integer, nullable=False, default=0)
    purged_file_count: Mapped[int] = mapped_column(Integer, nullable=False, default=0)
    missing_file_count: Mapped[int] = mapped_column(Integer, nullable=False, default=0)
    restored_file_count: Mapped[int] = mapped_column(Integer, nullable=False, default=0)
    metadata_committed: Mapped[bool] = mapped_column(Boolean, nullable=False, default=False)
    error_code: Mapped[str | None] = mapped_column(String(64), nullable=True)
    created_at_utc: Mapped[dt.datetime] = mapped_column(UtcDateTime(), nullable=False)
    updated_at_utc: Mapped[dt.datetime] = mapped_column(UtcDateTime(), nullable=False)
    completed_at_utc: Mapped[dt.datetime | None] = mapped_column(UtcDateTime(), nullable=True)


class DeletionOperationArtifactORM(Base):
    """Per-artifact durable relocation and recovery inventory for active deletions."""

    __tablename__ = "deletion_operation_artifacts"
    __table_args__ = (
        UniqueConstraint("operation_id", "artifact_id", name="uq_deletion_op_artifacts_op_art"),
        Index("ix_deletion_op_artifacts_operation", "operation_id"),
        CheckConstraint("expected_byte_size >= 0", name="ck_deletion_op_artifacts_size_nonneg"),
        CheckConstraint(
            "initial_safety_status IN ('present', 'missing', 'size_mismatch')",
            name="ck_deletion_op_artifacts_safety_valid",
        ),
        CheckConstraint(
            "transfer_state IN ('pending', 'missing_at_plan', 'staging_initiated', 'staged', "
            "'restored', 'purged', 'missing_at_purge', 'blocked')",
            name="ck_deletion_op_artifacts_state_valid",
        ),
    )

    id: Mapped[str] = mapped_column(String(64), primary_key=True)
    operation_id: Mapped[str] = mapped_column(
        String(64),
        ForeignKey("deletion_operations.id", ondelete="RESTRICT"),
        nullable=False,
    )
    artifact_id: Mapped[str] = mapped_column(String(64), nullable=False)
    dataset_id: Mapped[str] = mapped_column(String(64), nullable=False)
    category: Mapped[str] = mapped_column(String(32), nullable=False)
    original_relpath: Mapped[str] = mapped_column(String(512), nullable=False)
    staging_relpath: Mapped[str] = mapped_column(String(512), nullable=False)
    expected_byte_size: Mapped[int] = mapped_column(Integer, nullable=False)
    initial_safety_status: Mapped[str] = mapped_column(String(32), nullable=False)
    file_device_id: Mapped[str | None] = mapped_column(String(64), nullable=True)
    file_inode: Mapped[str | None] = mapped_column(String(64), nullable=True)
    transfer_state: Mapped[str] = mapped_column(String(32), nullable=False)


class QualityAssessmentRecordORM(Base):
    """Immutable persisted quality assessment bound to one verified profile and materialization."""

    __tablename__ = "quality_assessment_records"
    __table_args__ = (
        ForeignKeyConstraint(
            ["source_snapshot_id", "dataset_id"],
            ["source_snapshots.id", "source_snapshots.dataset_id"],
            ondelete="RESTRICT",
            name="fk_qa_snapshot_same_dataset",
        ),
        ForeignKeyConstraint(
            ["canonical_artifact_id", "dataset_id"],
            ["artifacts.id", "artifacts.dataset_id"],
            ondelete="RESTRICT",
            name="fk_qa_artifact_same_dataset",
        ),
        ForeignKeyConstraint(
            ["materialization_id", "dataset_id", "source_snapshot_id", "canonical_artifact_id"],
            [
                "connector_materializations.id",
                "connector_materializations.dataset_id",
                "connector_materializations.source_snapshot_id",
                "connector_materializations.derived_artifact_id",
            ],
            ondelete="RESTRICT",
            name="fk_qa_materialization_same_ownership",
        ),
        ForeignKeyConstraint(
            [
                "profile_id",
                "dataset_id",
                "source_snapshot_id",
                "materialization_id",
                "canonical_artifact_id",
                "profile_identity_fingerprint",
                "profile_result_sha256",
            ],
            [
                "profiling_records.id",
                "profiling_records.dataset_id",
                "profiling_records.source_snapshot_id",
                "profiling_records.materialization_id",
                "profiling_records.canonical_artifact_id",
                "profiling_records.profile_identity_fingerprint",
                "profiling_records.profile_result_sha256",
            ],
            ondelete="RESTRICT",
            name="fk_qa_profile_same_ownership",
        ),
        UniqueConstraint(
            "assessment_identity_fingerprint",
            name="uq_quality_assessments_identity",
        ),
        CheckConstraint(
            "length(profile_identity_fingerprint) = 64",
            name="ck_qa_profile_identity_length",
        ),
        CheckConstraint(
            "length(profile_result_sha256) = 64",
            name="ck_qa_profile_sha256_length",
        ),
        CheckConstraint(
            "length(canonical_artifact_sha256) = 64",
            name="ck_qa_artifact_sha256_length",
        ),
        CheckConstraint(
            "length(canonical_schema_fingerprint) = 64",
            name="ck_qa_schema_fp_length",
        ),
        CheckConstraint(
            "length(profiling_configuration_fingerprint) = 64",
            name="ck_qa_prof_config_fp_length",
        ),
        CheckConstraint(
            "length(assessment_configuration_fingerprint) = 64",
            name="ck_qa_assess_config_fp_length",
        ),
        CheckConstraint(
            "length(assessment_identity_fingerprint) = 64",
            name="ck_qa_assess_identity_length",
        ),
        CheckConstraint(
            "length(assessment_result_sha256) = 64",
            name="ck_qa_assess_result_sha256_length",
        ),
        CheckConstraint(
            "total_configured_rules >= 0 AND passed_rules >= 0 "
            "AND failed_rules >= 0 AND unevaluated_rules >= 0 "
            "AND (passed_rules + failed_rules + unevaluated_rules) = total_configured_rules",
            name="ck_qa_rule_count_invariant",
        ),
        CheckConstraint(
            "critical_failed_rules >= 0 AND critical_failed_rules <= failed_rules "
            "AND critical_unevaluated_rules >= 0 "
            "AND critical_unevaluated_rules <= unevaluated_rules",
            name="ck_qa_critical_count_invariant",
        ),
        CheckConstraint("observation_count >= 0", name="ck_qa_observation_count_nonneg"),
        CheckConstraint("assessment_byte_size >= 0", name="ck_qa_byte_size_nonneg"),
        CheckConstraint(
            "overall_outcome IN ('observation_only', 'critical_failed_and_incomplete', "
            "'critical_failed', 'failed_and_incomplete', 'failed', "
            "'incomplete_critical_evidence', 'incomplete', 'all_passed')",
            name="ck_qa_overall_outcome_valid",
        ),
        CheckConstraint(
            "evidence_trust_boundary IN ("
            "'persisted_profile_and_ownership_verified', "
            "'full_storage_and_artifact_verified')",
            name="ck_qa_trust_boundary_valid",
        ),
        Index(
            "ix_quality_assessments_profile_created",
            "profile_id",
            "created_at_utc",
        ),
        Index(
            "ix_quality_assessments_dataset_created",
            "dataset_id",
            "created_at_utc",
        ),
        Index(
            "ix_quality_assessments_mat_created",
            "materialization_id",
            "created_at_utc",
        ),
        Index(
            "uq_qa_records_ownership",
            "id",
            "dataset_id",
            "source_snapshot_id",
            "materialization_id",
            "canonical_artifact_id",
            "profile_id",
            "assessment_identity_fingerprint",
            "assessment_result_sha256",
            unique=True,
        ),
    )

    id: Mapped[str] = mapped_column(String(64), primary_key=True)
    dataset_id: Mapped[str] = mapped_column(
        String(64),
        ForeignKey("datasets.id", ondelete="RESTRICT"),
        nullable=False,
    )
    source_snapshot_id: Mapped[str] = mapped_column(
        String(64),
        ForeignKey("source_snapshots.id", ondelete="RESTRICT"),
        nullable=False,
    )
    materialization_id: Mapped[str] = mapped_column(
        String(64),
        ForeignKey("connector_materializations.id", ondelete="RESTRICT"),
        nullable=False,
    )
    canonical_artifact_id: Mapped[str] = mapped_column(
        String(64),
        ForeignKey("artifacts.id", ondelete="RESTRICT"),
        nullable=False,
    )
    profile_id: Mapped[str] = mapped_column(
        String(64),
        ForeignKey("profiling_records.id", ondelete="RESTRICT"),
        nullable=False,
    )
    profile_identity_fingerprint: Mapped[str] = mapped_column(String(64), nullable=False)
    profile_result_sha256: Mapped[str] = mapped_column(String(64), nullable=False)
    canonical_artifact_sha256: Mapped[str] = mapped_column(String(64), nullable=False)
    canonical_schema_fingerprint: Mapped[str] = mapped_column(String(64), nullable=False)
    profiling_configuration_fingerprint: Mapped[str] = mapped_column(String(64), nullable=False)
    assessment_config_version: Mapped[str] = mapped_column(String(64), nullable=False)
    assessment_configuration_fingerprint: Mapped[str] = mapped_column(String(64), nullable=False)
    metric_registry_version: Mapped[str] = mapped_column(String(64), nullable=False)
    algorithm_version: Mapped[str] = mapped_column(String(64), nullable=False)
    result_schema_version: Mapped[str] = mapped_column(String(64), nullable=False)
    evidence_trust_boundary: Mapped[str] = mapped_column(String(64), nullable=False)
    assessment_identity_fingerprint: Mapped[str] = mapped_column(String(64), nullable=False)
    configuration_json: Mapped[str] = mapped_column(Text, nullable=False)
    overall_outcome: Mapped[str] = mapped_column(String(64), nullable=False)
    is_observation_only: Mapped[bool] = mapped_column(Boolean, nullable=False)
    total_configured_rules: Mapped[int] = mapped_column(Integer, nullable=False)
    passed_rules: Mapped[int] = mapped_column(Integer, nullable=False)
    failed_rules: Mapped[int] = mapped_column(Integer, nullable=False)
    unevaluated_rules: Mapped[int] = mapped_column(Integer, nullable=False)
    critical_failed_rules: Mapped[int] = mapped_column(Integer, nullable=False)
    critical_unevaluated_rules: Mapped[int] = mapped_column(Integer, nullable=False)
    observation_count: Mapped[int] = mapped_column(Integer, nullable=False)
    assessment_json: Mapped[str] = mapped_column(Text, nullable=False)
    assessment_result_sha256: Mapped[str] = mapped_column(String(64), nullable=False)
    assessment_byte_size: Mapped[int] = mapped_column(Integer, nullable=False)
    created_at_utc: Mapped[dt.datetime] = mapped_column(UtcDateTime(), nullable=False)


class TransformationExecutionORM(Base):
    """Persistent execution attempt & immutable succeeded record for safe transformations."""

    __tablename__ = "transformation_executions"
    __table_args__ = (
        ForeignKeyConstraint(
            ["source_snapshot_id", "dataset_id"],
            ["source_snapshots.id", "source_snapshots.dataset_id"],
            ondelete="RESTRICT",
            name="fk_tx_snapshot_same_dataset",
        ),
        ForeignKeyConstraint(
            ["input_artifact_id", "dataset_id"],
            ["artifacts.id", "artifacts.dataset_id"],
            ondelete="RESTRICT",
            name="fk_tx_input_artifact_same_dataset",
        ),
        ForeignKeyConstraint(
            ["materialization_id", "dataset_id", "source_snapshot_id", "input_artifact_id"],
            [
                "connector_materializations.id",
                "connector_materializations.dataset_id",
                "connector_materializations.source_snapshot_id",
                "connector_materializations.derived_artifact_id",
            ],
            ondelete="RESTRICT",
            name="fk_tx_materialization_same_ownership",
        ),
        ForeignKeyConstraint(
            ["output_artifact_id", "dataset_id"],
            ["artifacts.id", "artifacts.dataset_id"],
            ondelete="RESTRICT",
            name="fk_tx_output_artifact_same_dataset",
        ),
        ForeignKeyConstraint(
            ["lineage_artifact_id", "dataset_id"],
            ["artifacts.id", "artifacts.dataset_id"],
            ondelete="RESTRICT",
            name="fk_tx_lineage_artifact_same_dataset",
        ),
        Index(
            "uq_transformation_executions_succeeded_logical",
            "logical_execution_id",
            unique=True,
            sqlite_where=text("status = 'succeeded'"),
        ),
        Index(
            "ix_transformation_executions_mat_created",
            "materialization_id",
            "created_at_utc",
        ),
        Index(
            "ix_transformation_executions_dataset_created",
            "dataset_id",
            "created_at_utc",
        ),
        CheckConstraint(
            "status IN ('running', 'succeeded', 'failed')",
            name="ck_tx_status_valid",
        ),
        CheckConstraint(
            "length(input_artifact_sha256) = 64 AND length(input_schema_fingerprint) = 64 "
            "AND length(configuration_fingerprint) = 64 "
            "AND length(logical_execution_id) = 64",
            name="ck_tx_sha256_lengths",
        ),
        CheckConstraint(
            "output_byte_size >= 0 AND lineage_byte_size >= 0",
            name="ck_tx_byte_sizes_nonneg",
        ),
        CheckConstraint(
            "status != 'succeeded' OR ("
            "output_artifact_id IS NOT NULL "
            "AND output_artifact_sha256 IS NOT NULL AND length(output_artifact_sha256) = 64 "
            "AND output_schema_fingerprint IS NOT NULL AND length(output_schema_fingerprint) = 64 "
            "AND output_representation_version = 'transformed_tabular_v1' "
            "AND output_schema_json IS NOT NULL "
            "AND lineage_strategy IS NOT NULL "
            "AND input_row_count IS NOT NULL AND output_row_count IS NOT NULL "
            "AND retained_row_count IS NOT NULL AND removed_row_count IS NOT NULL "
            "AND quarantined_row_count = 0 "
            "AND retained_row_count >= 0 AND removed_row_count >= 0 "
            "AND retained_row_count + removed_row_count = input_row_count "
            "AND output_row_count = retained_row_count "
            "AND completed_at_utc IS NOT NULL)",
            name="ck_tx_succeeded_complete",
        ),
        CheckConstraint(
            "status != 'failed' OR ("
            "output_artifact_id IS NULL AND lineage_artifact_id IS NULL "
            "AND completed_at_utc IS NOT NULL)",
            name="ck_tx_failed_no_outputs",
        ),
        CheckConstraint(
            "lineage_artifact_id IS NULL OR ("
            "lineage_artifact_sha256 IS NOT NULL AND length(lineage_artifact_sha256) = 64 "
            "AND lineage_strategy = 'bounded_sidecar_artifact')",
            name="ck_tx_sidecar_lineage_consistent",
        ),
    )

    id: Mapped[str] = mapped_column(String(64), primary_key=True)
    logical_execution_id: Mapped[str] = mapped_column(String(64), nullable=False)
    dataset_id: Mapped[str] = mapped_column(
        String(64),
        ForeignKey("datasets.id", ondelete="RESTRICT"),
        nullable=False,
    )
    source_snapshot_id: Mapped[str] = mapped_column(
        String(64),
        ForeignKey("source_snapshots.id", ondelete="RESTRICT"),
        nullable=False,
    )
    materialization_id: Mapped[str] = mapped_column(
        String(64),
        ForeignKey("connector_materializations.id", ondelete="RESTRICT"),
        nullable=False,
    )
    input_artifact_id: Mapped[str] = mapped_column(
        String(64),
        ForeignKey("artifacts.id", ondelete="RESTRICT"),
        nullable=False,
    )
    input_artifact_sha256: Mapped[str] = mapped_column(String(64), nullable=False)
    input_representation_version: Mapped[str] = mapped_column(String(32), nullable=False)
    input_schema_fingerprint: Mapped[str] = mapped_column(String(64), nullable=False)
    operation: Mapped[str] = mapped_column(String(64), nullable=False)
    operation_version: Mapped[str] = mapped_column(String(32), nullable=False)
    registry_version: Mapped[str] = mapped_column(String(64), nullable=False)
    algorithm_version: Mapped[str] = mapped_column(String(64), nullable=False)
    configuration_fingerprint: Mapped[str] = mapped_column(String(64), nullable=False)
    configuration_json: Mapped[str] = mapped_column(Text, nullable=False)
    evidence_trust_boundary: Mapped[str] = mapped_column(String(64), nullable=False)
    status: Mapped[str] = mapped_column(String(16), nullable=False)
    output_artifact_id: Mapped[str | None] = mapped_column(
        String(64),
        ForeignKey("artifacts.id", ondelete="RESTRICT"),
        nullable=True,
    )
    output_artifact_sha256: Mapped[str | None] = mapped_column(String(64), nullable=True)
    output_byte_size: Mapped[int] = mapped_column(Integer, nullable=False, default=0)
    output_representation_version: Mapped[str | None] = mapped_column(String(32), nullable=True)
    output_schema_fingerprint: Mapped[str | None] = mapped_column(String(64), nullable=True)
    output_schema_json: Mapped[str | None] = mapped_column(Text, nullable=True)
    lineage_artifact_id: Mapped[str | None] = mapped_column(
        String(64),
        ForeignKey("artifacts.id", ondelete="RESTRICT"),
        nullable=True,
    )
    lineage_artifact_sha256: Mapped[str | None] = mapped_column(String(64), nullable=True)
    lineage_byte_size: Mapped[int] = mapped_column(Integer, nullable=False, default=0)
    lineage_strategy: Mapped[str | None] = mapped_column(String(64), nullable=True)
    lineage_json: Mapped[str | None] = mapped_column(Text, nullable=True)
    input_row_count: Mapped[int | None] = mapped_column(Integer, nullable=True)
    output_row_count: Mapped[int | None] = mapped_column(Integer, nullable=True)
    retained_row_count: Mapped[int | None] = mapped_column(Integer, nullable=True)
    removed_row_count: Mapped[int | None] = mapped_column(Integer, nullable=True)
    quarantined_row_count: Mapped[int | None] = mapped_column(Integer, nullable=True)
    affected_row_count: Mapped[int | None] = mapped_column(Integer, nullable=True)
    changed_cell_count: Mapped[int | None] = mapped_column(Integer, nullable=True)
    changed_column_count: Mapped[int | None] = mapped_column(Integer, nullable=True)
    error_code: Mapped[str | None] = mapped_column(String(64), nullable=True)
    error_detail_json: Mapped[str | None] = mapped_column(Text, nullable=True)
    created_at_utc: Mapped[dt.datetime] = mapped_column(UtcDateTime(), nullable=False)
    completed_at_utc: Mapped[dt.datetime | None] = mapped_column(UtcDateTime(), nullable=True)


class TransformationAuthorizationConsumptionORM(Base):
    """Durable single-use consumption ledger preventing raw token storage or replay."""

    __tablename__ = "transformation_authorization_consumptions"
    __table_args__ = (
        UniqueConstraint("auth_token_sha256", name="uq_tx_auth_token_sha256"),
        Index("ix_tx_auth_execution", "execution_id"),
        Index("ix_tx_auth_dataset", "dataset_id"),
        CheckConstraint(
            "length(auth_nonce_sha256) = 64 AND length(auth_token_sha256) = 64 "
            "AND length(configuration_fingerprint) = 64 "
            "AND length(logical_execution_id) = 64",
            name="ck_tx_auth_sha256_lengths",
        ),
    )

    auth_nonce_sha256: Mapped[str] = mapped_column(String(64), primary_key=True)
    auth_token_sha256: Mapped[str] = mapped_column(String(64), nullable=False)
    dataset_id: Mapped[str] = mapped_column(
        String(64),
        ForeignKey("datasets.id", ondelete="RESTRICT"),
        nullable=False,
    )
    materialization_id: Mapped[str] = mapped_column(
        String(64),
        ForeignKey("connector_materializations.id", ondelete="RESTRICT"),
        nullable=False,
    )
    execution_id: Mapped[str] = mapped_column(
        String(64),
        ForeignKey("transformation_executions.id", ondelete="RESTRICT"),
        nullable=False,
    )
    configuration_fingerprint: Mapped[str] = mapped_column(String(64), nullable=False)
    logical_execution_id: Mapped[str] = mapped_column(String(64), nullable=False)
    consumed_at_utc: Mapped[dt.datetime] = mapped_column(UtcDateTime(), nullable=False)


class RecommendationSetRecordORM(Base):
    """Immutable persisted recommendation set bound to verified profile & optional assessment."""

    __tablename__ = "recommendation_sets"
    __table_args__ = (
        ForeignKeyConstraint(
            ["source_snapshot_id", "dataset_id"],
            ["source_snapshots.id", "source_snapshots.dataset_id"],
            ondelete="RESTRICT",
            name="fk_rec_snapshot_same_dataset",
        ),
        ForeignKeyConstraint(
            ["canonical_artifact_id", "dataset_id"],
            ["artifacts.id", "artifacts.dataset_id"],
            ondelete="RESTRICT",
            name="fk_rec_artifact_same_dataset",
        ),
        ForeignKeyConstraint(
            ["materialization_id", "dataset_id", "source_snapshot_id", "canonical_artifact_id"],
            [
                "connector_materializations.id",
                "connector_materializations.dataset_id",
                "connector_materializations.source_snapshot_id",
                "connector_materializations.derived_artifact_id",
            ],
            ondelete="RESTRICT",
            name="fk_rec_materialization_same_ownership",
        ),
        ForeignKeyConstraint(
            [
                "profile_id",
                "dataset_id",
                "source_snapshot_id",
                "materialization_id",
                "canonical_artifact_id",
                "profile_identity_fingerprint",
                "profile_result_sha256",
            ],
            [
                "profiling_records.id",
                "profiling_records.dataset_id",
                "profiling_records.source_snapshot_id",
                "profiling_records.materialization_id",
                "profiling_records.canonical_artifact_id",
                "profiling_records.profile_identity_fingerprint",
                "profiling_records.profile_result_sha256",
            ],
            ondelete="RESTRICT",
            name="fk_rec_profile_same_ownership",
        ),
        ForeignKeyConstraint(
            [
                "assessment_id",
                "dataset_id",
                "source_snapshot_id",
                "materialization_id",
                "canonical_artifact_id",
                "profile_id",
                "assessment_identity_fingerprint",
                "assessment_result_sha256",
            ],
            [
                "quality_assessment_records.id",
                "quality_assessment_records.dataset_id",
                "quality_assessment_records.source_snapshot_id",
                "quality_assessment_records.materialization_id",
                "quality_assessment_records.canonical_artifact_id",
                "quality_assessment_records.profile_id",
                "quality_assessment_records.assessment_identity_fingerprint",
                "quality_assessment_records.assessment_result_sha256",
            ],
            ondelete="RESTRICT",
            name="fk_rec_qa_same_ownership",
        ),
        UniqueConstraint("set_identity_fingerprint", name="uq_recommendation_sets_identity"),
        CheckConstraint(
            "length(canonical_artifact_sha256) = 64 AND length(canonical_schema_fingerprint) = 64 "
            "AND length(profile_identity_fingerprint) = 64 "
            "AND length(profile_result_sha256) = 64 "
            "AND length(profiling_configuration_fingerprint) = 64 "
            "AND length(configuration_fingerprint) = 64 "
            "AND length(set_identity_fingerprint) = 64 "
            "AND length(recommendation_result_sha256) = 64",
            name="ck_rec_sha256_lengths",
        ),
        CheckConstraint(
            "(assessment_id IS NULL AND assessment_identity_fingerprint IS NULL "
            "AND assessment_result_sha256 IS NULL) OR "
            "(assessment_id IS NOT NULL AND assessment_identity_fingerprint IS NOT NULL "
            "AND assessment_result_sha256 IS NOT NULL "
            "AND length(assessment_identity_fingerprint) = 64 "
            "AND length(assessment_result_sha256) = 64)",
            name="ck_rec_assessment_binding_consistency",
        ),
        CheckConstraint(
            "total_recommendations >= 0 AND executable_count >= 0 AND advisory_count >= 0 "
            "AND (executable_count + advisory_count) = total_recommendations "
            "AND safety_warning_count >= 0 AND prerequisite_required_count >= 0 "
            "AND insufficient_evidence_count >= 0 AND linked_failed_rule_count >= 0",
            name="ck_rec_summary_count_invariant",
        ),
        CheckConstraint(
            "recommendation_byte_size >= 0",
            name="ck_rec_byte_size_nonneg",
        ),
        CheckConstraint(
            "evidence_trust_boundary IN ("
            "'persisted_profile_and_ownership_verified', "
            "'full_storage_and_artifact_verified')",
            name="ck_rec_trust_boundary_valid",
        ),
        Index(
            "ix_recommendation_sets_materialization_created",
            "materialization_id",
            "created_at_utc",
        ),
        Index(
            "ix_recommendation_sets_profile_created",
            "profile_id",
            "created_at_utc",
        ),
        Index(
            "ix_recommendation_sets_dataset_created",
            "dataset_id",
            "created_at_utc",
        ),
    )

    id: Mapped[str] = mapped_column(String(64), primary_key=True)
    dataset_id: Mapped[str] = mapped_column(
        String(64),
        ForeignKey("datasets.id", ondelete="RESTRICT"),
        nullable=False,
    )
    source_snapshot_id: Mapped[str] = mapped_column(
        String(64),
        ForeignKey("source_snapshots.id", ondelete="RESTRICT"),
        nullable=False,
    )
    materialization_id: Mapped[str] = mapped_column(
        String(64),
        ForeignKey("connector_materializations.id", ondelete="RESTRICT"),
        nullable=False,
    )
    canonical_artifact_id: Mapped[str] = mapped_column(
        String(64),
        ForeignKey("artifacts.id", ondelete="RESTRICT"),
        nullable=False,
    )
    profile_id: Mapped[str] = mapped_column(
        String(64),
        ForeignKey("profiling_records.id", ondelete="RESTRICT"),
        nullable=False,
    )
    assessment_id: Mapped[str | None] = mapped_column(
        String(64),
        ForeignKey("quality_assessment_records.id", ondelete="RESTRICT"),
        nullable=True,
    )
    canonical_artifact_sha256: Mapped[str] = mapped_column(String(64), nullable=False)
    canonical_schema_fingerprint: Mapped[str] = mapped_column(String(64), nullable=False)
    profile_identity_fingerprint: Mapped[str] = mapped_column(String(64), nullable=False)
    profile_result_sha256: Mapped[str] = mapped_column(String(64), nullable=False)
    profiling_configuration_fingerprint: Mapped[str] = mapped_column(String(64), nullable=False)
    profiling_algorithm_version: Mapped[str] = mapped_column(String(64), nullable=False)
    profiling_result_schema_version: Mapped[str] = mapped_column(String(64), nullable=False)
    assessment_identity_fingerprint: Mapped[str | None] = mapped_column(String(64), nullable=True)
    assessment_result_sha256: Mapped[str | None] = mapped_column(String(64), nullable=True)
    config_version: Mapped[str] = mapped_column(String(64), nullable=False)
    configuration_fingerprint: Mapped[str] = mapped_column(String(64), nullable=False)
    configuration_json: Mapped[str] = mapped_column(Text, nullable=False)
    registry_version: Mapped[str] = mapped_column(String(64), nullable=False)
    engine_version: Mapped[str] = mapped_column(String(64), nullable=False)
    result_schema_version: Mapped[str] = mapped_column(String(64), nullable=False)
    evidence_trust_boundary: Mapped[str] = mapped_column(String(64), nullable=False)
    set_identity_fingerprint: Mapped[str] = mapped_column(String(64), nullable=False)
    total_recommendations: Mapped[int] = mapped_column(Integer, nullable=False)
    executable_count: Mapped[int] = mapped_column(Integer, nullable=False)
    advisory_count: Mapped[int] = mapped_column(Integer, nullable=False)
    safety_warning_count: Mapped[int] = mapped_column(Integer, nullable=False)
    prerequisite_required_count: Mapped[int] = mapped_column(Integer, nullable=False)
    insufficient_evidence_count: Mapped[int] = mapped_column(Integer, nullable=False)
    linked_failed_rule_count: Mapped[int] = mapped_column(Integer, nullable=False)
    truncated_by_limit: Mapped[bool] = mapped_column(Boolean, nullable=False)
    recommendation_json: Mapped[str] = mapped_column(Text, nullable=False)
    recommendation_result_sha256: Mapped[str] = mapped_column(String(64), nullable=False)
    recommendation_byte_size: Mapped[int] = mapped_column(Integer, nullable=False)
    created_at_utc: Mapped[dt.datetime] = mapped_column(UtcDateTime(), nullable=False)


class PipelineORM(Base):
    """Dataset-agnostic reusable logical pipeline definition (Part 4.3)."""

    __tablename__ = "pipelines"
    __table_args__ = (
        CheckConstraint("length(name) >= 1", name="ck_pipelines_name_nonempty"),
        CheckConstraint(
            "schema_version = 'pipeline_definition_v1'",
            name="ck_pipelines_schema_version",
        ),
        Index("ix_pipelines_created_id", "created_at_utc", "id"),
    )

    id: Mapped[str] = mapped_column(String(64), primary_key=True)
    name: Mapped[str] = mapped_column(String(256), nullable=False)
    description: Mapped[str] = mapped_column(Text, nullable=False, default="")
    schema_version: Mapped[str] = mapped_column(String(32), nullable=False)
    created_at_utc: Mapped[dt.datetime] = mapped_column(UtcDateTime(), nullable=False)
    updated_at_utc: Mapped[dt.datetime] = mapped_column(UtcDateTime(), nullable=False)


class PipelineVersionORM(Base):
    """Immutable versioned linear pipeline definition with explicit approval status (Part 4.3)."""

    __tablename__ = "pipeline_versions"
    __table_args__ = (
        UniqueConstraint("pipeline_id", "version_number", name="uq_pipeline_versions_pipe_ver_num"),
        UniqueConstraint(
            "id",
            "pipeline_id",
            "version_number",
            "definition_fingerprint",
            name="uq_pipeline_versions_identity",
        ),
        Index("ix_pipeline_versions_pipe_ver_desc", "pipeline_id", "version_number"),
        CheckConstraint("version_number >= 1", name="ck_pipeline_versions_num_pos"),
        CheckConstraint(
            "step_count >= 1 AND step_count <= 32",
            name="ck_pipeline_versions_step_count",
        ),
        CheckConstraint(
            "schema_version = 'pipeline_version_v1'",
            name="ck_pipeline_versions_schema_version",
        ),
        CheckConstraint(
            "approval_status IN ('draft', 'approved', 'rejected', 'retired')",
            name="ck_pipeline_versions_approval_status",
        ),
        CheckConstraint(
            "length(expected_input_schema_fingerprint) = 64 "
            "AND length(predicted_output_schema_fingerprint) = 64 "
            "AND length(definition_fingerprint) = 64",
            name="ck_pipeline_versions_sha256_lengths",
        ),
        CheckConstraint(
            "(approval_status != 'approved') OR ("
            "approved_at_utc IS NOT NULL AND approval_decision_id IS NOT NULL)",
            name="ck_pipeline_versions_approved_fields",
        ),
        CheckConstraint(
            "(approval_status != 'rejected') OR (rejected_at_utc IS NOT NULL)",
            name="ck_pipeline_versions_rejected_fields",
        ),
        CheckConstraint(
            "(approval_status != 'retired') OR (retired_at_utc IS NOT NULL)",
            name="ck_pipeline_versions_retired_fields",
        ),
    )

    id: Mapped[str] = mapped_column(String(64), primary_key=True)
    pipeline_id: Mapped[str] = mapped_column(
        String(64),
        ForeignKey("pipelines.id", ondelete="RESTRICT"),
        nullable=False,
    )
    version_number: Mapped[int] = mapped_column(Integer, nullable=False)
    schema_version: Mapped[str] = mapped_column(String(32), nullable=False)
    approval_status: Mapped[str] = mapped_column(String(16), nullable=False)
    step_count: Mapped[int] = mapped_column(Integer, nullable=False)
    expected_input_schema_fingerprint: Mapped[str] = mapped_column(String(64), nullable=False)
    expected_input_schema_json: Mapped[str] = mapped_column(Text, nullable=False)
    predicted_output_schema_fingerprint: Mapped[str] = mapped_column(String(64), nullable=False)
    predicted_output_schema_json: Mapped[str] = mapped_column(Text, nullable=False)
    steps_json: Mapped[str] = mapped_column(Text, nullable=False)
    definition_fingerprint: Mapped[str] = mapped_column(String(64), nullable=False)
    canonical_version_json: Mapped[str] = mapped_column(Text, nullable=False)
    notes: Mapped[str] = mapped_column(Text, nullable=False, default="")
    approval_decision_id: Mapped[str | None] = mapped_column(String(64), nullable=True)
    approved_at_utc: Mapped[dt.datetime | None] = mapped_column(UtcDateTime(), nullable=True)
    rejected_at_utc: Mapped[dt.datetime | None] = mapped_column(UtcDateTime(), nullable=True)
    retired_at_utc: Mapped[dt.datetime | None] = mapped_column(UtcDateTime(), nullable=True)
    created_at_utc: Mapped[dt.datetime] = mapped_column(UtcDateTime(), nullable=False)


class PipelineApprovalDecisionORM(Base):
    """Append-only governance decision audit record bound to exact pipeline version."""

    __tablename__ = "pipeline_approval_decisions"
    __table_args__ = (
        ForeignKeyConstraint(
            ["version_id", "pipeline_id", "version_number", "definition_fingerprint"],
            [
                "pipeline_versions.id",
                "pipeline_versions.pipeline_id",
                "pipeline_versions.version_number",
                "pipeline_versions.definition_fingerprint",
            ],
            ondelete="RESTRICT",
            name="fk_pad_version_identity",
        ),
        Index("ix_pad_version_decided", "version_id", "decided_at_utc"),
        CheckConstraint(
            "previous_status IN ('draft', 'approved', 'rejected', 'retired')",
            name="ck_pad_prev_status_valid",
        ),
        CheckConstraint(
            "new_status IN ('approved', 'rejected', 'retired')",
            name="ck_pad_new_status_valid",
        ),
        CheckConstraint("length(definition_fingerprint) = 64", name="ck_pad_fp_length"),
        CheckConstraint("explicit_confirmation = 1", name="ck_pad_explicit_confirmation"),
    )

    id: Mapped[str] = mapped_column(String(64), primary_key=True)
    pipeline_id: Mapped[str] = mapped_column(
        String(64),
        ForeignKey("pipelines.id", ondelete="RESTRICT"),
        nullable=False,
    )
    version_id: Mapped[str] = mapped_column(
        String(64),
        ForeignKey("pipeline_versions.id", ondelete="RESTRICT"),
        nullable=False,
    )
    version_number: Mapped[int] = mapped_column(Integer, nullable=False)
    definition_fingerprint: Mapped[str] = mapped_column(String(64), nullable=False)
    previous_status: Mapped[str] = mapped_column(String(16), nullable=False)
    new_status: Mapped[str] = mapped_column(String(16), nullable=False)
    explicit_confirmation: Mapped[bool] = mapped_column(Boolean, nullable=False)
    reason_code: Mapped[str] = mapped_column(String(64), nullable=False)
    decision_note: Mapped[str] = mapped_column(Text, nullable=False, default="")
    decided_by: Mapped[str] = mapped_column(String(64), nullable=False)
    decided_at_utc: Mapped[dt.datetime] = mapped_column(UtcDateTime(), nullable=False)


class PipelineAuthorizationConsumptionORM(Base):
    """Single-use consumption ledger for pipeline execution HMAC authorization tokens."""

    __tablename__ = "pipeline_authorization_consumptions"
    __table_args__ = (
        ForeignKeyConstraint(
            ["version_id", "pipeline_id", "version_number", "definition_fingerprint"],
            [
                "pipeline_versions.id",
                "pipeline_versions.pipeline_id",
                "pipeline_versions.version_number",
                "pipeline_versions.definition_fingerprint",
            ],
            ondelete="RESTRICT",
            name="fk_pip_auth_version_identity",
        ),
        ForeignKeyConstraint(
            ["materialization_id", "dataset_id", "source_snapshot_id", "input_artifact_id"],
            [
                "connector_materializations.id",
                "connector_materializations.dataset_id",
                "connector_materializations.source_snapshot_id",
                "connector_materializations.derived_artifact_id",
            ],
            ondelete="RESTRICT",
            name="fk_pip_auth_materialization_dataset",
        ),
        UniqueConstraint("auth_token_sha256", name="uq_pip_auth_token_sha256"),
        Index(
            "uq_pipeline_auth_evidence_owner",
            "auth_nonce_sha256",
            "execution_id",
            "dataset_id",
            unique=True,
        ),
        Index("ix_pip_auth_dataset", "dataset_id"),
        Index("ix_pip_auth_version", "version_id"),
        CheckConstraint(
            "length(auth_nonce_sha256) = 64 AND length(auth_token_sha256) = 64 "
            "AND length(definition_fingerprint) = 64 AND length(input_artifact_sha256) = 64 "
            "AND length(input_schema_fingerprint) = 64 AND length(output_schema_fingerprint) = 64",
            name="ck_pip_auth_sha256_lengths",
        ),
    )

    auth_nonce_sha256: Mapped[str] = mapped_column(String(64), primary_key=True)
    auth_token_sha256: Mapped[str] = mapped_column(String(64), nullable=False)
    pipeline_id: Mapped[str] = mapped_column(
        String(64),
        ForeignKey("pipelines.id", ondelete="RESTRICT"),
        nullable=False,
    )
    version_id: Mapped[str] = mapped_column(
        String(64),
        ForeignKey("pipeline_versions.id", ondelete="RESTRICT"),
        nullable=False,
    )
    version_number: Mapped[int] = mapped_column(Integer, nullable=False)
    definition_fingerprint: Mapped[str] = mapped_column(String(64), nullable=False)
    dataset_id: Mapped[str] = mapped_column(
        String(64),
        ForeignKey("datasets.id", ondelete="RESTRICT"),
        nullable=False,
    )
    source_snapshot_id: Mapped[str] = mapped_column(String(64), nullable=False)
    materialization_id: Mapped[str] = mapped_column(
        String(64),
        ForeignKey("connector_materializations.id", ondelete="RESTRICT"),
        nullable=False,
    )
    input_artifact_id: Mapped[str] = mapped_column(
        String(64),
        ForeignKey("artifacts.id", ondelete="RESTRICT"),
        nullable=False,
    )
    input_artifact_sha256: Mapped[str] = mapped_column(String(64), nullable=False)
    input_schema_fingerprint: Mapped[str] = mapped_column(String(64), nullable=False)
    output_schema_fingerprint: Mapped[str] = mapped_column(String(64), nullable=False)
    consumed_at_utc: Mapped[dt.datetime] = mapped_column(UtcDateTime(), nullable=False)
    execution_status: Mapped[str] = mapped_column(
        String(16),
        nullable=False,
        default="started",
    )
    execution_id: Mapped[str | None] = mapped_column(String(64), nullable=True)
    worker_pid: Mapped[int | None] = mapped_column(Integer, nullable=True)
    worker_started_at_utc: Mapped[dt.datetime | None] = mapped_column(
        UtcDateTime(),
        nullable=True,
    )
    execution_finished_at_utc: Mapped[dt.datetime | None] = mapped_column(
        UtcDateTime(),
        nullable=True,
    )
    execution_failure_code: Mapped[str | None] = mapped_column(String(64), nullable=True)
    execution_recovery_code: Mapped[str | None] = mapped_column(String(64), nullable=True)


class PipelineExecutionEvidenceORM(Base):
    """Immutable durable binding of execution-owned artifacts (Part 5.2)."""

    __tablename__ = "pipeline_execution_evidence"
    __table_args__ = (
        ForeignKeyConstraint(
            ["auth_nonce_sha256", "execution_id", "dataset_id"],
            [
                "pipeline_authorization_consumptions.auth_nonce_sha256",
                "pipeline_authorization_consumptions.execution_id",
                "pipeline_authorization_consumptions.dataset_id",
            ],
            ondelete="RESTRICT",
            name="fk_pip_ev_auth_owner",
        ),
        ForeignKeyConstraint(
            ["artifact_id", "dataset_id"],
            ["artifacts.id", "artifacts.dataset_id"],
            ondelete="RESTRICT",
            name="fk_pip_ev_artifact_owner",
        ),
        UniqueConstraint("artifact_id", name="uq_pip_ev_artifact_id"),
        UniqueConstraint("relative_path", name="uq_pip_ev_relative_path"),
        CheckConstraint(
            "evidence_role IN ('processed_output', 'quarantine', 'disposition_lineage', "
            "'duplicate_lineage')",
            name="ck_pip_ev_role",
        ),
        CheckConstraint(
            "evidence_status IN ('registered', 'ambiguous')",
            name="ck_pip_ev_status",
        ),
        CheckConstraint(
            "artifact_category IN ('processed_output', 'quarantine')",
            name="ck_pip_ev_category",
        ),
        CheckConstraint(
            "length(auth_nonce_sha256) = 64 AND length(sha256_hex) = 64",
            name="ck_pip_ev_sha256_lengths",
        ),
        CheckConstraint("byte_size >= 0", name="ck_pip_ev_byte_size_non_negative"),
        CheckConstraint(
            "(evidence_role = 'processed_output' AND artifact_category = 'processed_output') "
            "OR (evidence_role != 'processed_output' AND artifact_category = 'quarantine')",
            name="ck_pip_ev_role_category",
        ),
        Index("ix_pip_ev_execution", "execution_id"),
        Index("ix_pip_ev_dataset", "dataset_id"),
        Index("ix_pip_ev_auth_nonce", "auth_nonce_sha256"),
    )

    id: Mapped[str] = mapped_column(String(64), primary_key=True)
    auth_nonce_sha256: Mapped[str] = mapped_column(String(64), nullable=False)
    execution_id: Mapped[str] = mapped_column(String(64), nullable=False)
    dataset_id: Mapped[str] = mapped_column(String(64), nullable=False)
    artifact_id: Mapped[str] = mapped_column(String(64), nullable=False)
    evidence_role: Mapped[str] = mapped_column(String(32), nullable=False)
    evidence_status: Mapped[str] = mapped_column(String(16), nullable=False)
    artifact_category: Mapped[str] = mapped_column(String(32), nullable=False)
    relative_path: Mapped[str] = mapped_column(String(512), nullable=False)
    sha256_hex: Mapped[str] = mapped_column(String(64), nullable=False)
    byte_size: Mapped[int] = mapped_column(Integer, nullable=False)
    created_at_utc: Mapped[dt.datetime] = mapped_column(UtcDateTime(), nullable=False)


class PipelineRecoveryApprovalORM(Base):
    """Immutable human-approved schema-drift recovery decision and single-use ledger (Part 5.4)."""

    __tablename__ = "pipeline_recovery_approvals"
    __table_args__ = (
        ForeignKeyConstraint(
            ["version_id", "pipeline_id", "version_number", "definition_fingerprint"],
            [
                "pipeline_versions.id",
                "pipeline_versions.pipeline_id",
                "pipeline_versions.version_number",
                "pipeline_versions.definition_fingerprint",
            ],
            ondelete="RESTRICT",
            name="fk_pip_rec_version_identity",
        ),
        ForeignKeyConstraint(
            ["materialization_id", "dataset_id", "source_snapshot_id", "input_artifact_id"],
            [
                "connector_materializations.id",
                "connector_materializations.dataset_id",
                "connector_materializations.source_snapshot_id",
                "connector_materializations.derived_artifact_id",
            ],
            ondelete="RESTRICT",
            name="fk_pip_rec_materialization_owner",
        ),
        UniqueConstraint("token_nonce_sha256", name="uq_pip_rec_token_nonce_sha256"),
        CheckConstraint(
            "status IN ('approved', 'rejected', 'expired', 'consumed')",
            name="ck_pip_rec_status",
        ),
        CheckConstraint(
            "length(definition_fingerprint) = 64 AND length(input_artifact_sha256) = 64 "
            "AND length(expected_schema_fingerprint) = 64 "
            "AND length(actual_schema_fingerprint) = 64 "
            "AND length(mapping_fingerprint) = 64",
            name="ck_pip_rec_sha256_lengths",
        ),
        CheckConstraint("explicit_confirmation = 1", name="ck_pip_rec_explicit_confirmation"),
        Index("ix_pip_rec_dataset", "dataset_id"),
        Index("ix_pip_rec_version", "version_id"),
        Index("ix_pip_rec_materialization", "materialization_id"),
    )

    id: Mapped[str] = mapped_column(String(64), primary_key=True)
    pipeline_id: Mapped[str] = mapped_column(String(64), nullable=False)
    version_id: Mapped[str] = mapped_column(String(64), nullable=False)
    version_number: Mapped[int] = mapped_column(Integer, nullable=False)
    definition_fingerprint: Mapped[str] = mapped_column(String(64), nullable=False)
    dataset_id: Mapped[str] = mapped_column(String(64), nullable=False)
    source_snapshot_id: Mapped[str] = mapped_column(String(64), nullable=False)
    materialization_id: Mapped[str] = mapped_column(String(64), nullable=False)
    input_artifact_id: Mapped[str] = mapped_column(String(64), nullable=False)
    input_artifact_sha256: Mapped[str] = mapped_column(String(64), nullable=False)
    expected_schema_fingerprint: Mapped[str] = mapped_column(String(64), nullable=False)
    actual_schema_fingerprint: Mapped[str] = mapped_column(String(64), nullable=False)
    drift_status: Mapped[str] = mapped_column(String(32), nullable=False)
    proposed_mapping_json: Mapped[str] = mapped_column(Text, nullable=False)
    mapping_fingerprint: Mapped[str] = mapped_column(String(64), nullable=False)
    status: Mapped[str] = mapped_column(String(16), nullable=False)
    token_nonce_sha256: Mapped[str | None] = mapped_column(String(64), nullable=True)
    explicit_confirmation: Mapped[bool] = mapped_column(Boolean, nullable=False)
    decided_by: Mapped[str] = mapped_column(String(64), nullable=False)
    decision_note: Mapped[str] = mapped_column(Text, nullable=False, default="")
    decided_at_utc: Mapped[dt.datetime] = mapped_column(UtcDateTime(), nullable=False)
    expires_at_utc: Mapped[dt.datetime] = mapped_column(UtcDateTime(), nullable=False)
    consumed_at_utc: Mapped[dt.datetime | None] = mapped_column(UtcDateTime(), nullable=True)
    consumed_execution_id: Mapped[str | None] = mapped_column(String(64), nullable=True)
