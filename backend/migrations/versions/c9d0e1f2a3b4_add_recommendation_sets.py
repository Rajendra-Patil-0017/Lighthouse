"""Add immutable recommendation_sets table with strict composite ownership FKs.

Revision ID: c9d0e1f2a3b4
Revises: b8c9d0e1f2a3
Create Date: 2026-12-18 10:45:00.000000
"""

from __future__ import annotations

from collections.abc import Sequence

import sqlalchemy as sa
from alembic import op

revision: str = "c9d0e1f2a3b4"
down_revision: str | Sequence[str] | None = "b8c9d0e1f2a3"
branch_labels: str | Sequence[str] | None = None
depends_on: str | Sequence[str] | None = None


def upgrade() -> None:
    """Add parent QA ownership index and create immutable recommendation_sets table."""
    op.create_index(
        "uq_qa_records_ownership",
        "quality_assessment_records",
        [
            "id",
            "dataset_id",
            "source_snapshot_id",
            "materialization_id",
            "canonical_artifact_id",
            "profile_id",
            "assessment_identity_fingerprint",
            "assessment_result_sha256",
        ],
        unique=True,
    )
    op.create_table(
        "recommendation_sets",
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
        sa.Column(
            "assessment_id",
            sa.String(length=64),
            sa.ForeignKey("quality_assessment_records.id", ondelete="RESTRICT"),
            nullable=True,
        ),
        sa.Column("canonical_artifact_sha256", sa.String(length=64), nullable=False),
        sa.Column("canonical_schema_fingerprint", sa.String(length=64), nullable=False),
        sa.Column("profile_identity_fingerprint", sa.String(length=64), nullable=False),
        sa.Column("profile_result_sha256", sa.String(length=64), nullable=False),
        sa.Column("profiling_configuration_fingerprint", sa.String(length=64), nullable=False),
        sa.Column("profiling_algorithm_version", sa.String(length=64), nullable=False),
        sa.Column("profiling_result_schema_version", sa.String(length=64), nullable=False),
        sa.Column("assessment_identity_fingerprint", sa.String(length=64), nullable=True),
        sa.Column("assessment_result_sha256", sa.String(length=64), nullable=True),
        sa.Column("config_version", sa.String(length=64), nullable=False),
        sa.Column("configuration_fingerprint", sa.String(length=64), nullable=False),
        sa.Column("configuration_json", sa.Text(), nullable=False),
        sa.Column("registry_version", sa.String(length=64), nullable=False),
        sa.Column("engine_version", sa.String(length=64), nullable=False),
        sa.Column("result_schema_version", sa.String(length=64), nullable=False),
        sa.Column("evidence_trust_boundary", sa.String(length=64), nullable=False),
        sa.Column("set_identity_fingerprint", sa.String(length=64), nullable=False),
        sa.Column("total_recommendations", sa.Integer(), nullable=False),
        sa.Column("executable_count", sa.Integer(), nullable=False),
        sa.Column("advisory_count", sa.Integer(), nullable=False),
        sa.Column("safety_warning_count", sa.Integer(), nullable=False),
        sa.Column("prerequisite_required_count", sa.Integer(), nullable=False),
        sa.Column("insufficient_evidence_count", sa.Integer(), nullable=False),
        sa.Column("linked_failed_rule_count", sa.Integer(), nullable=False),
        sa.Column("truncated_by_limit", sa.Boolean(), nullable=False),
        sa.Column("recommendation_json", sa.Text(), nullable=False),
        sa.Column("recommendation_result_sha256", sa.String(length=64), nullable=False),
        sa.Column("recommendation_byte_size", sa.Integer(), nullable=False),
        sa.Column("created_at_utc", sa.DateTime(timezone=True), nullable=False),
        sa.ForeignKeyConstraint(
            ["source_snapshot_id", "dataset_id"],
            ["source_snapshots.id", "source_snapshots.dataset_id"],
            ondelete="RESTRICT",
            name="fk_rec_snapshot_same_dataset",
        ),
        sa.ForeignKeyConstraint(
            ["canonical_artifact_id", "dataset_id"],
            ["artifacts.id", "artifacts.dataset_id"],
            ondelete="RESTRICT",
            name="fk_rec_artifact_same_dataset",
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
            name="fk_rec_materialization_same_ownership",
        ),
        sa.ForeignKeyConstraint(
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
        sa.ForeignKeyConstraint(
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
        sa.UniqueConstraint("set_identity_fingerprint", name="uq_recommendation_sets_identity"),
        sa.CheckConstraint(
            "length(canonical_artifact_sha256) = 64 AND length(canonical_schema_fingerprint) = 64 "
            "AND length(profile_identity_fingerprint) = 64 "
            "AND length(profile_result_sha256) = 64 "
            "AND length(profiling_configuration_fingerprint) = 64 "
            "AND length(configuration_fingerprint) = 64 "
            "AND length(set_identity_fingerprint) = 64 "
            "AND length(recommendation_result_sha256) = 64",
            name="ck_rec_sha256_lengths",
        ),
        sa.CheckConstraint(
            "(assessment_id IS NULL AND assessment_identity_fingerprint IS NULL "
            "AND assessment_result_sha256 IS NULL) OR "
            "(assessment_id IS NOT NULL AND assessment_identity_fingerprint IS NOT NULL "
            "AND assessment_result_sha256 IS NOT NULL "
            "AND length(assessment_identity_fingerprint) = 64 "
            "AND length(assessment_result_sha256) = 64)",
            name="ck_rec_assessment_binding_consistency",
        ),
        sa.CheckConstraint(
            "total_recommendations >= 0 AND executable_count >= 0 AND advisory_count >= 0 "
            "AND (executable_count + advisory_count) = total_recommendations "
            "AND safety_warning_count >= 0 AND prerequisite_required_count >= 0 "
            "AND insufficient_evidence_count >= 0 AND linked_failed_rule_count >= 0",
            name="ck_rec_summary_count_invariant",
        ),
        sa.CheckConstraint("recommendation_byte_size >= 0", name="ck_rec_byte_size_nonneg"),
        sa.CheckConstraint(
            "evidence_trust_boundary IN ("
            "'persisted_profile_and_ownership_verified', "
            "'full_storage_and_artifact_verified')",
            name="ck_rec_trust_boundary_valid",
        ),
    )
    op.create_index(
        "ix_recommendation_sets_materialization_created",
        "recommendation_sets",
        ["materialization_id", "created_at_utc"],
    )
    op.create_index(
        "ix_recommendation_sets_profile_created",
        "recommendation_sets",
        ["profile_id", "created_at_utc"],
    )
    op.create_index(
        "ix_recommendation_sets_dataset_created",
        "recommendation_sets",
        ["dataset_id", "created_at_utc"],
    )


def downgrade() -> None:
    """Drop recommendation_sets and parent ownership index; refuse destructive downgrade."""
    bind = op.get_bind()
    rec_count = int(bind.execute(sa.text("SELECT COUNT(*) FROM recommendation_sets")).scalar() or 0)
    if rec_count > 0:
        raise RuntimeError(
            "Refusing destructive Alembic downgrade while persisted recommendation sets exist."
        )
    op.drop_index("ix_recommendation_sets_dataset_created", table_name="recommendation_sets")
    op.drop_index("ix_recommendation_sets_profile_created", table_name="recommendation_sets")
    op.drop_index(
        "ix_recommendation_sets_materialization_created",
        table_name="recommendation_sets",
    )
    op.drop_table("recommendation_sets")
    op.drop_index("uq_qa_records_ownership", table_name="quality_assessment_records")
