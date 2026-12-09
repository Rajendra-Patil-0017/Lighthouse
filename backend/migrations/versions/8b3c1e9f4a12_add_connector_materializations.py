"""add_connector_materializations

Revision ID: 8b3c1e9f4a12
Revises: 2a4f9d7c1b08
Create Date: 2026-12-09 15:10:00.000000
"""

from __future__ import annotations

from collections.abc import Sequence

import sqlalchemy as sa
from alembic import op

revision: str = "8b3c1e9f4a12"
down_revision: str | Sequence[str] | None = "2a4f9d7c1b08"
branch_labels: str | Sequence[str] | None = None
depends_on: str | Sequence[str] | None = None


def upgrade() -> None:
    """Apply canonical_dataset category support and connector_materializations table."""
    with op.batch_alter_table("artifacts", schema=None) as batch_op:
        batch_op.drop_constraint("ck_artifacts_category_valid", type_="check")
        batch_op.create_check_constraint(
            "ck_artifacts_category_valid",
            "category IN ('source_snapshot', 'canonical_dataset', 'processed_output', "
            "'quarantine', 'staging', 'orphan', 'preview')",
        )

    op.create_table(
        "connector_materializations",
        sa.Column("id", sa.String(length=64), nullable=False),
        sa.Column("dataset_id", sa.String(length=64), nullable=False),
        sa.Column("source_snapshot_id", sa.String(length=64), nullable=False),
        sa.Column("source_artifact_id", sa.String(length=64), nullable=False),
        sa.Column("source_sha256_hex", sa.String(length=64), nullable=False),
        sa.Column("derived_artifact_id", sa.String(length=64), nullable=True),
        sa.Column("derived_sha256_hex", sa.String(length=64), nullable=True),
        sa.Column("derived_byte_size", sa.Integer(), nullable=False),
        sa.Column("connector_version", sa.String(length=32), nullable=False),
        sa.Column("canonical_version", sa.String(length=32), nullable=False),
        sa.Column("source_format", sa.String(length=16), nullable=False),
        sa.Column("config_fingerprint", sa.String(length=64), nullable=False),
        sa.Column("config_json", sa.Text(), nullable=False),
        sa.Column("schema_fingerprint", sa.String(length=64), nullable=True),
        sa.Column("schema_json", sa.Text(), nullable=True),
        sa.Column("provenance_json", sa.Text(), nullable=True),
        sa.Column("diagnostics_json", sa.Text(), nullable=False),
        sa.Column("row_count", sa.Integer(), nullable=False),
        sa.Column("column_count", sa.Integer(), nullable=False),
        sa.Column("status", sa.String(length=16), nullable=False),
        sa.Column("error_code", sa.String(length=64), nullable=True),
        sa.Column("created_at_utc", sa.String(length=64), nullable=False),
        sa.Column("completed_at_utc", sa.String(length=64), nullable=False),
        sa.CheckConstraint(
            "source_format IN ('csv', 'xlsx')",
            name="ck_materializations_source_format",
        ),
        sa.CheckConstraint(
            "status IN ('succeeded', 'failed')",
            name="ck_materializations_status",
        ),
        sa.CheckConstraint(
            "row_count >= 0 AND column_count >= 0 AND derived_byte_size >= 0",
            name="ck_materializations_counts_non_negative",
        ),
        sa.ForeignKeyConstraint(["dataset_id"], ["datasets.id"], ondelete="RESTRICT"),
        sa.ForeignKeyConstraint(["source_artifact_id"], ["artifacts.id"], ondelete="RESTRICT"),
        sa.ForeignKeyConstraint(
            ["source_snapshot_id"], ["source_snapshots.id"], ondelete="RESTRICT"
        ),
        sa.ForeignKeyConstraint(
            ["derived_artifact_id", "dataset_id"],
            ["artifacts.id", "artifacts.dataset_id"],
            name="fk_materializations_derived_artifact_same_dataset",
            ondelete="RESTRICT",
        ),
        sa.PrimaryKeyConstraint("id"),
        sa.UniqueConstraint("derived_artifact_id", name="uq_materializations_derived_artifact"),
    )
    op.create_index(
        "ix_materializations_snapshot_created",
        "connector_materializations",
        ["source_snapshot_id", "created_at_utc"],
        unique=False,
    )
    op.create_index(
        "uq_materializations_succeeded_identity",
        "connector_materializations",
        [
            "source_snapshot_id",
            "source_sha256_hex",
            "config_fingerprint",
            "connector_version",
            "canonical_version",
        ],
        unique=True,
        sqlite_where=sa.text("status = 'succeeded'"),
    )


def downgrade() -> None:
    """Revert connector_materializations table and restore previous artifacts check constraint."""
    op.drop_index("uq_materializations_succeeded_identity", table_name="connector_materializations")
    op.drop_index("ix_materializations_snapshot_created", table_name="connector_materializations")
    op.drop_table("connector_materializations")
    with op.batch_alter_table("artifacts", schema=None) as batch_op:
        batch_op.drop_constraint("ck_artifacts_category_valid", type_="check")
        batch_op.create_check_constraint(
            "ck_artifacts_category_valid",
            "category IN ('source_snapshot', 'processed_output', 'quarantine', "
            "'staging', 'orphan', 'preview')",
        )
