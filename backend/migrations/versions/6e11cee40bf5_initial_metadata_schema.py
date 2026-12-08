"""initial_metadata_schema

Revision ID: 6e11cee40bf5
Revises:
Create Date: 2026-12-07 13:29:03.085539
"""

from __future__ import annotations

from collections.abc import Sequence

import sqlalchemy as sa
from alembic import op

revision: str = "6e11cee40bf5"
down_revision: str | Sequence[str] | None = None
branch_labels: str | Sequence[str] | None = None
depends_on: str | Sequence[str] | None = None


def upgrade() -> None:
    """Apply schema upgrade."""
    op.create_table(
        "datasets",
        sa.Column("id", sa.String(length=64), nullable=False),
        sa.Column("name", sa.String(length=255), nullable=False),
        sa.Column("created_at_utc", sa.String(length=64), nullable=False),
        sa.Column("updated_at_utc", sa.String(length=64), nullable=False),
        sa.PrimaryKeyConstraint("id"),
    )
    op.create_table(
        "artifacts",
        sa.Column("id", sa.String(length=64), nullable=False),
        sa.Column("dataset_id", sa.String(length=64), nullable=False),
        sa.Column("category", sa.String(length=32), nullable=False),
        sa.Column("relative_path", sa.String(length=512), nullable=False),
        sa.Column("sha256_hex", sa.String(length=64), nullable=False),
        sa.Column("byte_size", sa.Integer(), nullable=False),
        sa.Column("created_at_utc", sa.String(length=64), nullable=False),
        sa.CheckConstraint(
            "category IN ('source_snapshot', 'processed_output', 'quarantine', "
            "'staging', 'orphan', 'preview')",
            name="ck_artifacts_category_valid",
        ),
        sa.CheckConstraint("byte_size >= 0", name="ck_artifacts_byte_size_non_negative"),
        sa.ForeignKeyConstraint(["dataset_id"], ["datasets.id"], ondelete="RESTRICT"),
        sa.PrimaryKeyConstraint("id"),
        sa.UniqueConstraint("id", "dataset_id", name="uq_artifacts_id_dataset"),
        sa.UniqueConstraint("relative_path"),
    )
    with op.batch_alter_table("artifacts", schema=None) as batch_op:
        batch_op.create_index("ix_artifacts_dataset_category", ["dataset_id", "category"])

    op.create_table(
        "source_snapshots",
        sa.Column("id", sa.String(length=64), nullable=False),
        sa.Column("dataset_id", sa.String(length=64), nullable=False),
        sa.Column("source_artifact_id", sa.String(length=64), nullable=False),
        sa.Column("original_filename", sa.String(length=255), nullable=False),
        sa.Column("source_format", sa.String(length=16), nullable=False),
        sa.Column("sha256_hex", sa.String(length=64), nullable=False),
        sa.Column("byte_size", sa.Integer(), nullable=False),
        sa.Column("created_at_utc", sa.String(length=64), nullable=False),
        sa.CheckConstraint(
            "source_format IN ('csv', 'xlsx')",
            name="ck_snapshots_source_format_valid",
        ),
        sa.CheckConstraint("byte_size >= 0", name="ck_snapshots_byte_size_non_negative"),
        sa.ForeignKeyConstraint(["dataset_id"], ["datasets.id"], ondelete="RESTRICT"),
        sa.ForeignKeyConstraint(
            ["source_artifact_id", "dataset_id"],
            ["artifacts.id", "artifacts.dataset_id"],
            name="fk_snapshots_artifact_same_dataset",
            ondelete="RESTRICT",
        ),
        sa.PrimaryKeyConstraint("id"),
        sa.UniqueConstraint("source_artifact_id"),
    )
    with op.batch_alter_table("source_snapshots", schema=None) as batch_op:
        batch_op.create_index(
            "ix_source_snapshots_dataset_created", ["dataset_id", "created_at_utc"]
        )


def downgrade() -> None:
    """Revert schema upgrade."""
    with op.batch_alter_table("source_snapshots", schema=None) as batch_op:
        batch_op.drop_index("ix_source_snapshots_dataset_created")

    op.drop_table("source_snapshots")
    with op.batch_alter_table("artifacts", schema=None) as batch_op:
        batch_op.drop_index("ix_artifacts_dataset_category")

    op.drop_table("artifacts")
    op.drop_table("datasets")
