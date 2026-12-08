"""add_ingestion_records

Revision ID: 2a4f9d7c1b08
Revises: 6e11cee40bf5
Create Date: 2026-12-08 15:40:00.000000
"""

from __future__ import annotations

from collections.abc import Sequence

import sqlalchemy as sa
from alembic import op

revision: str = "2a4f9d7c1b08"
down_revision: str | Sequence[str] | None = "6e11cee40bf5"
branch_labels: str | Sequence[str] | None = None
depends_on: str | Sequence[str] | None = None


def upgrade() -> None:
    """Apply schema upgrade."""
    op.create_table(
        "ingestion_records",
        sa.Column("id", sa.String(length=64), nullable=False),
        sa.Column("idempotency_key", sa.String(length=128), nullable=False),
        sa.Column("request_fingerprint", sa.String(length=64), nullable=False),
        sa.Column("operation_scope", sa.String(length=32), nullable=False),
        sa.Column("dataset_id", sa.String(length=64), nullable=False),
        sa.Column("snapshot_id", sa.String(length=64), nullable=False),
        sa.Column("artifact_id", sa.String(length=64), nullable=False),
        sa.Column("dataset_name", sa.String(length=255), nullable=False),
        sa.Column("original_filename", sa.String(length=255), nullable=False),
        sa.Column("source_format", sa.String(length=16), nullable=False),
        sa.Column("sha256_hex", sa.String(length=64), nullable=False),
        sa.Column("byte_size", sa.Integer(), nullable=False),
        sa.Column("created_at_utc", sa.String(length=64), nullable=False),
        sa.CheckConstraint("byte_size > 0", name="ck_ingestion_byte_size_positive"),
        sa.CheckConstraint(
            "source_format IN ('csv', 'xlsx')",
            name="ck_ingestion_source_format_valid",
        ),
        sa.CheckConstraint(
            "operation_scope IN ('create_dataset', 'add_snapshot')",
            name="ck_ingestion_scope_valid",
        ),
        sa.ForeignKeyConstraint(["dataset_id"], ["datasets.id"], ondelete="RESTRICT"),
        sa.ForeignKeyConstraint(["snapshot_id"], ["source_snapshots.id"], ondelete="RESTRICT"),
        sa.ForeignKeyConstraint(
            ["artifact_id", "dataset_id"],
            ["artifacts.id", "artifacts.dataset_id"],
            name="fk_ingestion_artifact_same_dataset",
            ondelete="RESTRICT",
        ),
        sa.PrimaryKeyConstraint("id"),
        sa.UniqueConstraint("idempotency_key", name="uq_ingestion_records_idempotency_key"),
        sa.UniqueConstraint("snapshot_id", name="uq_ingestion_records_snapshot_id"),
        sa.UniqueConstraint("artifact_id", name="uq_ingestion_records_artifact_id"),
        sa.UniqueConstraint("snapshot_id", "dataset_id", name="uq_ingestion_snapshot_dataset"),
    )


def downgrade() -> None:
    """Revert schema upgrade."""
    op.drop_table("ingestion_records")
