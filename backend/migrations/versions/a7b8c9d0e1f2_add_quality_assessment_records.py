"""Add immutable quality_assessment_records table with strict composite ownership FKs.

Revision ID: a7b8c9d0e1f2
Revises: f1a2b3c4d5e6
Create Date: 2026-12-15 06:15:00.000000
"""

from __future__ import annotations

from collections.abc import Sequence

import sqlalchemy as sa
from alembic import op

revision: str = "a7b8c9d0e1f2"
down_revision: str | Sequence[str] | None = "f1a2b3c4d5e6"
branch_labels: str | Sequence[str] | None = None
depends_on: str | Sequence[str] | None = None


def upgrade() -> None:
    """Add parent profile ownership index and create quality_assessment_records."""
    op.create_index(
        "uq_profiling_records_ownership",
        "profiling_records",
        [
            "id",
            "dataset_id",
            "source_snapshot_id",
            "materialization_id",
            "canonical_artifact_id",
            "profile_identity_fingerprint",
            "profile_result_sha256",
        ],
        unique=True,
    )
    op.create_table(
        "quality_assessment_records",
        sa.Column("id", sa.String(length=64), primary_key=True),
        sa.Column(
            "dataset_id",
            sa.String(length=64),
            sa.ForeignKey("datasets.id", ondelete="RESTRICT"),
            nullable=False,
        ),
        sa.Column(
            "source_snapshot_id",
            sa.String(length=64),
            sa.ForeignKey("source_snapshots.id", ondelete="RESTRICT"),
            nullable=False,
        ),
        sa.Column(
            "materialization_id",
            sa.String(length=64),
            sa.ForeignKey("connector_materializations.id", ondelete="RESTRICT"),
            nullable=False,
        ),
        sa.Column(
            "canonical_artifact_id",
            sa.String(length=64),
            sa.ForeignKey("artifacts.id", ondelete="RESTRICT"),
            nullable=False,
        ),
        sa.Column(
            "profile_id",
            sa.String(length=64),
            sa.ForeignKey("profiling_records.id", ondelete="RESTRICT"),
            nullable=False,
        ),
        sa.Column("profile_identity_fingerprint", sa.String(length=64), nullable=False),
        sa.Column("profile_result_sha256", sa.String(length=64), nullable=False),
        sa.Column("canonical_artifact_sha256", sa.String(length=64), nullable=False),
        sa.Column("canonical_schema_fingerprint", sa.String(length=64), nullable=False),
        sa.Column("profiling_configuration_fingerprint", sa.String(length=64), nullable=False),
        sa.Column("assessment_config_version", sa.String(length=64), nullable=False),
        sa.Column("assessment_configuration_fingerprint", sa.String(length=64), nullable=False),
        sa.Column("metric_registry_version", sa.String(length=64), nullable=False),
        sa.Column("algorithm_version", sa.String(length=64), nullable=False),
        sa.Column("result_schema_version", sa.String(length=64), nullable=False),
        sa.Column("evidence_trust_boundary", sa.String(length=64), nullable=False),
        sa.Column("assessment_identity_fingerprint", sa.String(length=64), nullable=False),
        sa.Column("configuration_json", sa.Text(), nullable=False),
        sa.Column("overall_outcome", sa.String(length=64), nullable=False),
        sa.Column("is_observation_only", sa.Boolean(), nullable=False),
        sa.Column("total_configured_rules", sa.Integer(), nullable=False),
        sa.Column("passed_rules", sa.Integer(), nullable=False),
        sa.Column("failed_rules", sa.Integer(), nullable=False),
        sa.Column("unevaluated_rules", sa.Integer(), nullable=False),
        sa.Column("critical_failed_rules", sa.Integer(), nullable=False),
        sa.Column("critical_unevaluated_rules", sa.Integer(), nullable=False),
        sa.Column("observation_count", sa.Integer(), nullable=False),
        sa.Column("assessment_json", sa.Text(), nullable=False),
        sa.Column("assessment_result_sha256", sa.String(length=64), nullable=False),
        sa.Column("assessment_byte_size", sa.Integer(), nullable=False),
        sa.Column("created_at_utc", sa.DateTime(timezone=True), nullable=False),
        sa.ForeignKeyConstraint(
            ["source_snapshot_id", "dataset_id"],
            ["source_snapshots.id", "source_snapshots.dataset_id"],
            ondelete="RESTRICT",
            name="fk_qa_snapshot_same_dataset",
        ),
        sa.ForeignKeyConstraint(
            ["canonical_artifact_id", "dataset_id"],
            ["artifacts.id", "artifacts.dataset_id"],
            ondelete="RESTRICT",
            name="fk_qa_artifact_same_dataset",
        ),
        sa.ForeignKeyConstraint(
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
        ForeignKeyConstraint := sa.ForeignKeyConstraint(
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
        sa.UniqueConstraint(
            "assessment_identity_fingerprint",
            name="uq_quality_assessments_identity",
        ),
        sa.CheckConstraint(
            "length(profile_identity_fingerprint) = 64",
            name="ck_qa_profile_identity_length",
        ),
        sa.CheckConstraint(
            "length(profile_result_sha256) = 64",
            name="ck_qa_profile_sha256_length",
        ),
        sa.CheckConstraint(
            "length(canonical_artifact_sha256) = 64",
            name="ck_qa_artifact_sha256_length",
        ),
        sa.CheckConstraint(
            "length(canonical_schema_fingerprint) = 64",
            name="ck_qa_schema_fp_length",
        ),
        sa.CheckConstraint(
            "length(profiling_configuration_fingerprint) = 64",
            name="ck_qa_prof_config_fp_length",
        ),
        sa.CheckConstraint(
            "length(assessment_configuration_fingerprint) = 64",
            name="ck_qa_assess_config_fp_length",
        ),
        sa.CheckConstraint(
            "length(assessment_identity_fingerprint) = 64",
            name="ck_qa_assess_identity_length",
        ),
        sa.CheckConstraint(
            "length(assessment_result_sha256) = 64",
            name="ck_qa_assess_result_sha256_length",
        ),
        sa.CheckConstraint(
            "total_configured_rules >= 0 AND passed_rules >= 0 "
            "AND failed_rules >= 0 AND unevaluated_rules >= 0 "
            "AND (passed_rules + failed_rules + unevaluated_rules) = total_configured_rules",
            name="ck_qa_rule_count_invariant",
        ),
        sa.CheckConstraint(
            "critical_failed_rules >= 0 AND critical_failed_rules <= failed_rules "
            "AND critical_unevaluated_rules >= 0 "
            "AND critical_unevaluated_rules <= unevaluated_rules",
            name="ck_qa_critical_count_invariant",
        ),
        sa.CheckConstraint("observation_count >= 0", name="ck_qa_observation_count_nonneg"),
        sa.CheckConstraint("assessment_byte_size >= 0", name="ck_qa_byte_size_nonneg"),
        sa.CheckConstraint(
            "overall_outcome IN ('observation_only', 'critical_failed_and_incomplete', "
            "'critical_failed', 'failed_and_incomplete', 'failed', "
            "'incomplete_critical_evidence', 'incomplete', 'all_passed')",
            name="ck_qa_overall_outcome_valid",
        ),
        sa.CheckConstraint(
            "evidence_trust_boundary IN ("
            "'persisted_profile_and_ownership_verified', "
            "'full_storage_and_artifact_verified')",
            name="ck_qa_trust_boundary_valid",
        ),
    )
    del ForeignKeyConstraint
    op.create_index(
        "ix_quality_assessments_profile_created",
        "quality_assessment_records",
        ["profile_id", "created_at_utc"],
    )
    op.create_index(
        "ix_quality_assessments_dataset_created",
        "quality_assessment_records",
        ["dataset_id", "created_at_utc"],
    )
    op.create_index(
        "ix_quality_assessments_mat_created",
        "quality_assessment_records",
        ["materialization_id", "created_at_utc"],
    )


def downgrade() -> None:
    """Drop quality_assessment_records safely, refusing destructive downgrade on populated DBs."""
    bind = op.get_bind()
    row_count = int(
        bind.execute(sa.text("SELECT COUNT(*) FROM quality_assessment_records")).scalar() or 0
    )
    if row_count > 0:
        raise RuntimeError(
            "Refusing destructive Alembic downgrade while quality_assessment_records contains "
            "persisted records."
        )
    op.drop_index("ix_quality_assessments_mat_created", table_name="quality_assessment_records")
    op.drop_index("ix_quality_assessments_dataset_created", table_name="quality_assessment_records")
    op.drop_index("ix_quality_assessments_profile_created", table_name="quality_assessment_records")
    op.drop_table("quality_assessment_records")
    op.drop_index("uq_profiling_records_ownership", table_name="profiling_records")
