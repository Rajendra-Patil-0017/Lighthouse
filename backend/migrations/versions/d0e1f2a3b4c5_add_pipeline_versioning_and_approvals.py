"""Add pipeline versioning, approval history, and single-use authorization tables.

Revision ID: d0e1f2a3b4c5
Revises: c9d0e1f2a3b4
Create Date: 2026-12-18 12:00:00.000000
"""

from __future__ import annotations

from collections.abc import Sequence

import sqlalchemy as sa
from alembic import op

revision: str = "d0e1f2a3b4c5"
down_revision: str | Sequence[str] | None = "c9d0e1f2a3b4"
branch_labels: str | Sequence[str] | None = None
depends_on: str | Sequence[str] | None = None


def upgrade() -> None:
    """Create immutable pipeline versioning, approval audit, and auth consumption tables."""
    op.create_table(
        "pipelines",
        sa.Column("id", sa.String(length=64), primary_key=True),
        sa.Column("name", sa.String(length=256), nullable=False),
        sa.Column("description", sa.Text(), nullable=False, server_default=""),
        sa.Column("schema_version", sa.String(length=32), nullable=False),
        sa.Column("created_at_utc", sa.DateTime(timezone=True), nullable=False),
        sa.Column("updated_at_utc", sa.DateTime(timezone=True), nullable=False),
        sa.CheckConstraint("length(name) >= 1", name="ck_pipelines_name_nonempty"),
        sa.CheckConstraint(
            "schema_version = 'pipeline_definition_v1'",
            name="ck_pipelines_schema_version",
        ),
    )
    op.create_index("ix_pipelines_created_id", "pipelines", ["created_at_utc", "id"])

    op.create_table(
        "pipeline_versions",
        sa.Column("id", sa.String(length=64), primary_key=True),
        sa.Column(
            "pipeline_id",
            sa.String(length=64),
            sa.ForeignKey("pipelines.id", ondelete="RESTRICT"),
            nullable=False,
        ),
        sa.Column("version_number", sa.Integer(), nullable=False),
        sa.Column("schema_version", sa.String(length=32), nullable=False),
        sa.Column("approval_status", sa.String(length=16), nullable=False),
        sa.Column("step_count", sa.Integer(), nullable=False),
        sa.Column("expected_input_schema_fingerprint", sa.String(length=64), nullable=False),
        sa.Column("expected_input_schema_json", sa.Text(), nullable=False),
        sa.Column("predicted_output_schema_fingerprint", sa.String(length=64), nullable=False),
        sa.Column("predicted_output_schema_json", sa.Text(), nullable=False),
        sa.Column("steps_json", sa.Text(), nullable=False),
        sa.Column("definition_fingerprint", sa.String(length=64), nullable=False),
        sa.Column("canonical_version_json", sa.Text(), nullable=False),
        sa.Column("notes", sa.Text(), nullable=False, server_default=""),
        sa.Column("approval_decision_id", sa.String(length=64), nullable=True),
        sa.Column("approved_at_utc", sa.DateTime(timezone=True), nullable=True),
        sa.Column("rejected_at_utc", sa.DateTime(timezone=True), nullable=True),
        sa.Column("retired_at_utc", sa.DateTime(timezone=True), nullable=True),
        sa.Column("created_at_utc", sa.DateTime(timezone=True), nullable=False),
        sa.UniqueConstraint(
            "pipeline_id", "version_number", name="uq_pipeline_versions_pipe_ver_num"
        ),
        sa.UniqueConstraint(
            "id",
            "pipeline_id",
            "version_number",
            "definition_fingerprint",
            name="uq_pipeline_versions_identity",
        ),
        sa.CheckConstraint("version_number >= 1", name="ck_pipeline_versions_num_pos"),
        sa.CheckConstraint(
            "step_count >= 1 AND step_count <= 32", name="ck_pipeline_versions_step_count"
        ),
        sa.CheckConstraint(
            "schema_version = 'pipeline_version_v1'",
            name="ck_pipeline_versions_schema_version",
        ),
        sa.CheckConstraint(
            "approval_status IN ('draft', 'approved', 'rejected', 'retired')",
            name="ck_pipeline_versions_approval_status",
        ),
        sa.CheckConstraint(
            "length(expected_input_schema_fingerprint) = 64 "
            "AND length(predicted_output_schema_fingerprint) = 64 "
            "AND length(definition_fingerprint) = 64",
            name="ck_pipeline_versions_sha256_lengths",
        ),
        sa.CheckConstraint(
            "(approval_status != 'approved') OR ("
            "approved_at_utc IS NOT NULL AND approval_decision_id IS NOT NULL)",
            name="ck_pipeline_versions_approved_fields",
        ),
        sa.CheckConstraint(
            "(approval_status != 'rejected') OR (rejected_at_utc IS NOT NULL)",
            name="ck_pipeline_versions_rejected_fields",
        ),
        sa.CheckConstraint(
            "(approval_status != 'retired') OR (retired_at_utc IS NOT NULL)",
            name="ck_pipeline_versions_retired_fields",
        ),
    )
    op.create_index(
        "ix_pipeline_versions_pipe_ver_desc",
        "pipeline_versions",
        ["pipeline_id", "version_number"],
    )

    op.create_table(
        "pipeline_approval_decisions",
        sa.Column("id", sa.String(length=64), primary_key=True),
        sa.Column(
            "pipeline_id",
            sa.String(length=64),
            sa.ForeignKey("pipelines.id", ondelete="RESTRICT"),
            nullable=False,
        ),
        sa.Column(
            "version_id",
            sa.String(length=64),
            sa.ForeignKey("pipeline_versions.id", ondelete="RESTRICT"),
            nullable=False,
        ),
        sa.Column("version_number", sa.Integer(), nullable=False),
        sa.Column("definition_fingerprint", sa.String(length=64), nullable=False),
        sa.Column("previous_status", sa.String(length=16), nullable=False),
        sa.Column("new_status", sa.String(length=16), nullable=False),
        sa.Column("explicit_confirmation", sa.Boolean(), nullable=False),
        sa.Column("reason_code", sa.String(length=64), nullable=False),
        sa.Column("decision_note", sa.Text(), nullable=False, server_default=""),
        sa.Column("decided_by", sa.String(length=64), nullable=False),
        sa.Column("decided_at_utc", sa.DateTime(timezone=True), nullable=False),
        sa.ForeignKeyConstraint(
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
        sa.CheckConstraint(
            "previous_status IN ('draft', 'approved', 'rejected', 'retired')",
            name="ck_pad_prev_status_valid",
        ),
        sa.CheckConstraint(
            "new_status IN ('approved', 'rejected', 'retired')",
            name="ck_pad_new_status_valid",
        ),
        sa.CheckConstraint("length(definition_fingerprint) = 64", name="ck_pad_fp_length"),
        sa.CheckConstraint("explicit_confirmation = 1", name="ck_pad_explicit_confirmation"),
    )
    op.create_index(
        "ix_pad_version_decided",
        "pipeline_approval_decisions",
        ["version_id", "decided_at_utc"],
    )

    op.create_table(
        "pipeline_authorization_consumptions",
        sa.Column("auth_nonce_sha256", sa.String(length=64), primary_key=True),
        sa.Column("auth_token_sha256", sa.String(length=64), nullable=False),
        sa.Column(
            "pipeline_id",
            sa.String(length=64),
            sa.ForeignKey("pipelines.id", ondelete="RESTRICT"),
            nullable=False,
        ),
        sa.Column(
            "version_id",
            sa.String(length=64),
            sa.ForeignKey("pipeline_versions.id", ondelete="RESTRICT"),
            nullable=False,
        ),
        sa.Column("version_number", sa.Integer(), nullable=False),
        sa.Column("definition_fingerprint", sa.String(length=64), nullable=False),
        sa.Column(
            "dataset_id",
            sa.String(length=64),
            sa.ForeignKey("datasets.id", ondelete="RESTRICT"),
            nullable=False,
        ),
        sa.Column("source_snapshot_id", sa.String(length=64), nullable=False),
        sa.Column(
            "materialization_id",
            sa.String(length=64),
            sa.ForeignKey("connector_materializations.id", ondelete="RESTRICT"),
            nullable=False,
        ),
        sa.Column(
            "input_artifact_id",
            sa.String(length=64),
            sa.ForeignKey("artifacts.id", ondelete="RESTRICT"),
            nullable=False,
        ),
        sa.Column("input_artifact_sha256", sa.String(length=64), nullable=False),
        sa.Column("input_schema_fingerprint", sa.String(length=64), nullable=False),
        sa.Column("output_schema_fingerprint", sa.String(length=64), nullable=False),
        sa.Column("consumed_at_utc", sa.DateTime(timezone=True), nullable=False),
        sa.ForeignKeyConstraint(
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
        sa.ForeignKeyConstraint(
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
        sa.UniqueConstraint("auth_token_sha256", name="uq_pip_auth_token_sha256"),
        sa.CheckConstraint(
            "length(auth_nonce_sha256) = 64 AND length(auth_token_sha256) = 64 "
            "AND length(definition_fingerprint) = 64 AND length(input_artifact_sha256) = 64 "
            "AND length(input_schema_fingerprint) = 64 AND length(output_schema_fingerprint) = 64",
            name="ck_pip_auth_sha256_lengths",
        ),
    )
    op.create_index("ix_pip_auth_dataset", "pipeline_authorization_consumptions", ["dataset_id"])
    op.create_index("ix_pip_auth_version", "pipeline_authorization_consumptions", ["version_id"])


def downgrade() -> None:
    """Drop pipeline governance tables; refuse destructive downgrade if persisted rows exist."""
    bind = op.get_bind()
    for table_name in (
        "pipeline_authorization_consumptions",
        "pipeline_approval_decisions",
        "pipeline_versions",
        "pipelines",
    ):
        cnt = int(bind.execute(sa.text(f"SELECT COUNT(*) FROM {table_name}")).scalar() or 0)
        if cnt > 0:
            raise RuntimeError(
                "Refusing destructive Alembic downgrade while persisted rows exist in "
                f"{table_name}."
            )

    op.drop_index("ix_pip_auth_version", table_name="pipeline_authorization_consumptions")
    op.drop_index("ix_pip_auth_dataset", table_name="pipeline_authorization_consumptions")
    op.drop_table("pipeline_authorization_consumptions")

    op.drop_index("ix_pad_version_decided", table_name="pipeline_approval_decisions")
    op.drop_table("pipeline_approval_decisions")

    op.drop_index("ix_pipeline_versions_pipe_ver_desc", table_name="pipeline_versions")
    op.drop_table("pipeline_versions")

    op.drop_index("ix_pipelines_created_id", table_name="pipelines")
    op.drop_table("pipelines")
