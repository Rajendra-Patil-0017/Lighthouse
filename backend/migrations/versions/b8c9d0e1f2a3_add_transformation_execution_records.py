"""Add transformation_executions and transformation_authorization_consumptions tables.

Revision ID: b8c9d0e1f2a3
Revises: a7b8c9d0e1f2
Create Date: 2026-12-16 13:15:00.000000
"""

from __future__ import annotations

from collections.abc import Sequence

import sqlalchemy as sa
from alembic import op

revision: str = "b8c9d0e1f2a3"
down_revision: str | Sequence[str] | None = "a7b8c9d0e1f2"
branch_labels: str | Sequence[str] | None = None
depends_on: str | Sequence[str] | None = None


def upgrade() -> None:
    """Create transformation execution and single-use authorization consumption tables."""
    op.create_table(
        "transformation_executions",
        sa.Column("id", sa.String(length=64), primary_key=True),
        sa.Column("logical_execution_id", sa.String(length=64), nullable=False),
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
            "input_artifact_id",
            sa.String(length=64),
            sa.ForeignKey("artifacts.id", ondelete="RESTRICT"),
            nullable=False,
        ),
        sa.Column("input_artifact_sha256", sa.String(length=64), nullable=False),
        sa.Column("input_representation_version", sa.String(length=32), nullable=False),
        sa.Column("input_schema_fingerprint", sa.String(length=64), nullable=False),
        sa.Column("operation", sa.String(length=64), nullable=False),
        sa.Column("operation_version", sa.String(length=32), nullable=False),
        sa.Column("registry_version", sa.String(length=64), nullable=False),
        sa.Column("algorithm_version", sa.String(length=64), nullable=False),
        sa.Column("configuration_fingerprint", sa.String(length=64), nullable=False),
        sa.Column("configuration_json", sa.Text(), nullable=False),
        sa.Column("evidence_trust_boundary", sa.String(length=64), nullable=False),
        sa.Column("status", sa.String(length=16), nullable=False),
        sa.Column(
            "output_artifact_id",
            sa.String(length=64),
            sa.ForeignKey("artifacts.id", ondelete="RESTRICT"),
            nullable=True,
        ),
        sa.Column("output_artifact_sha256", sa.String(length=64), nullable=True),
        sa.Column("output_byte_size", sa.Integer(), nullable=False, server_default="0"),
        sa.Column("output_representation_version", sa.String(length=32), nullable=True),
        sa.Column("output_schema_fingerprint", sa.String(length=64), nullable=True),
        sa.Column("output_schema_json", sa.Text(), nullable=True),
        sa.Column(
            "lineage_artifact_id",
            sa.String(length=64),
            sa.ForeignKey("artifacts.id", ondelete="RESTRICT"),
            nullable=True,
        ),
        sa.Column("lineage_artifact_sha256", sa.String(length=64), nullable=True),
        sa.Column("lineage_byte_size", sa.Integer(), nullable=False, server_default="0"),
        sa.Column("lineage_strategy", sa.String(length=64), nullable=True),
        sa.Column("lineage_json", sa.Text(), nullable=True),
        sa.Column("input_row_count", sa.Integer(), nullable=True),
        sa.Column("output_row_count", sa.Integer(), nullable=True),
        sa.Column("retained_row_count", sa.Integer(), nullable=True),
        sa.Column("removed_row_count", sa.Integer(), nullable=True),
        sa.Column("quarantined_row_count", sa.Integer(), nullable=True),
        sa.Column("affected_row_count", sa.Integer(), nullable=True),
        sa.Column("changed_cell_count", sa.Integer(), nullable=True),
        sa.Column("changed_column_count", sa.Integer(), nullable=True),
        sa.Column("error_code", sa.String(length=64), nullable=True),
        sa.Column("error_detail_json", sa.Text(), nullable=True),
        sa.Column("created_at_utc", sa.DateTime(timezone=True), nullable=False),
        sa.Column("completed_at_utc", sa.DateTime(timezone=True), nullable=True),
        sa.ForeignKeyConstraint(
            ["source_snapshot_id", "dataset_id"],
            ["source_snapshots.id", "source_snapshots.dataset_id"],
            ondelete="RESTRICT",
            name="fk_tx_snapshot_same_dataset",
        ),
        sa.ForeignKeyConstraint(
            ["input_artifact_id", "dataset_id"],
            ["artifacts.id", "artifacts.dataset_id"],
            ondelete="RESTRICT",
            name="fk_tx_input_artifact_same_dataset",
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
            name="fk_tx_materialization_same_ownership",
        ),
        sa.ForeignKeyConstraint(
            ["output_artifact_id", "dataset_id"],
            ["artifacts.id", "artifacts.dataset_id"],
            ondelete="RESTRICT",
            name="fk_tx_output_artifact_same_dataset",
        ),
        sa.ForeignKeyConstraint(
            ["lineage_artifact_id", "dataset_id"],
            ["artifacts.id", "artifacts.dataset_id"],
            ondelete="RESTRICT",
            name="fk_tx_lineage_artifact_same_dataset",
        ),
        sa.CheckConstraint(
            "status IN ('running', 'succeeded', 'failed')",
            name="ck_tx_status_valid",
        ),
        sa.CheckConstraint(
            "length(input_artifact_sha256) = 64 AND length(input_schema_fingerprint) = 64 "
            "AND length(configuration_fingerprint) = 64 AND length(logical_execution_id) = 64",
            name="ck_tx_sha256_lengths",
        ),
        sa.CheckConstraint(
            "output_byte_size >= 0 AND lineage_byte_size >= 0",
            name="ck_tx_byte_sizes_nonneg",
        ),
        sa.CheckConstraint(
            "status != 'succeeded' OR ("
            "output_artifact_id IS NOT NULL "
            "AND output_artifact_sha256 IS NOT NULL AND length(output_artifact_sha256) = 64 "
            "AND output_schema_fingerprint IS NOT NULL AND length(output_schema_fingerprint) = 64 "
            "AND output_representation_version = 'transformed_tabular_v1' "
            "AND output_schema_json IS NOT NULL AND lineage_strategy IS NOT NULL "
            "AND input_row_count IS NOT NULL AND output_row_count IS NOT NULL "
            "AND retained_row_count IS NOT NULL AND removed_row_count IS NOT NULL "
            "AND quarantined_row_count = 0 "
            "AND retained_row_count >= 0 AND removed_row_count >= 0 "
            "AND retained_row_count + removed_row_count = input_row_count "
            "AND output_row_count = retained_row_count AND completed_at_utc IS NOT NULL)",
            name="ck_tx_succeeded_complete",
        ),
        sa.CheckConstraint(
            "status != 'failed' OR ("
            "output_artifact_id IS NULL AND lineage_artifact_id IS NULL "
            "AND completed_at_utc IS NOT NULL)",
            name="ck_tx_failed_no_outputs",
        ),
        sa.CheckConstraint(
            "lineage_artifact_id IS NULL OR ("
            "lineage_artifact_sha256 IS NOT NULL AND length(lineage_artifact_sha256) = 64 "
            "AND lineage_strategy = 'bounded_sidecar_artifact')",
            name="ck_tx_sidecar_lineage_consistent",
        ),
    )
    op.create_index(
        "uq_transformation_executions_succeeded_logical",
        "transformation_executions",
        ["logical_execution_id"],
        unique=True,
        sqlite_where=sa.text("status = 'succeeded'"),
    )
    op.create_index(
        "ix_transformation_executions_mat_created",
        "transformation_executions",
        ["materialization_id", "created_at_utc"],
    )
    op.create_index(
        "ix_transformation_executions_dataset_created",
        "transformation_executions",
        ["dataset_id", "created_at_utc"],
    )

    op.create_table(
        "transformation_authorization_consumptions",
        sa.Column("auth_nonce_sha256", sa.String(length=64), primary_key=True),
        sa.Column("auth_token_sha256", sa.String(length=64), nullable=False),
        sa.Column(
            "dataset_id",
            sa.String(length=64),
            sa.ForeignKey("datasets.id", ondelete="RESTRICT"),
            nullable=False,
        ),
        sa.Column(
            "materialization_id",
            sa.String(length=64),
            sa.ForeignKey("connector_materializations.id", ondelete="RESTRICT"),
            nullable=False,
        ),
        sa.Column(
            "execution_id",
            sa.String(length=64),
            sa.ForeignKey("transformation_executions.id", ondelete="RESTRICT"),
            nullable=False,
        ),
        sa.Column("configuration_fingerprint", sa.String(length=64), nullable=False),
        sa.Column("logical_execution_id", sa.String(length=64), nullable=False),
        sa.Column("consumed_at_utc", sa.DateTime(timezone=True), nullable=False),
        sa.UniqueConstraint("auth_token_sha256", name="uq_tx_auth_token_sha256"),
        sa.CheckConstraint(
            "length(auth_nonce_sha256) = 64 AND length(auth_token_sha256) = 64 "
            "AND length(configuration_fingerprint) = 64 AND length(logical_execution_id) = 64",
            name="ck_tx_auth_sha256_lengths",
        ),
    )
    op.create_index(
        "ix_tx_auth_execution",
        "transformation_authorization_consumptions",
        ["execution_id"],
    )
    op.create_index(
        "ix_tx_auth_dataset",
        "transformation_authorization_consumptions",
        ["dataset_id"],
    )


def downgrade() -> None:
    """Drop transformation tables, refusing destructive downgrade on populated DBs."""
    bind = op.get_bind()
    tx_count = int(
        bind.execute(sa.text("SELECT COUNT(*) FROM transformation_executions")).scalar() or 0
    )
    auth_count = int(
        bind.execute(
            sa.text("SELECT COUNT(*) FROM transformation_authorization_consumptions")
        ).scalar()
        or 0
    )
    if tx_count > 0 or auth_count > 0:
        raise RuntimeError(
            "Refusing destructive Alembic downgrade while transformation execution or "
            "authorization records exist."
        )
    op.drop_index("ix_tx_auth_dataset", table_name="transformation_authorization_consumptions")
    op.drop_index("ix_tx_auth_execution", table_name="transformation_authorization_consumptions")
    op.drop_table("transformation_authorization_consumptions")
    op.drop_index(
        "ix_transformation_executions_dataset_created",
        table_name="transformation_executions",
    )
    op.drop_index(
        "ix_transformation_executions_mat_created",
        table_name="transformation_executions",
    )
    op.drop_index(
        "uq_transformation_executions_succeeded_logical",
        table_name="transformation_executions",
    )
    op.drop_table("transformation_executions")
