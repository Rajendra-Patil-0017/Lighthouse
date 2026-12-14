"""Harden profiling_records with composite same-dataset/ownership foreign keys.

Revision ID: f1a2b3c4d5e6
Revises: e4a1b2c3d4e5
Create Date: 2026-12-14 08:20:00.000000
"""

from __future__ import annotations

from collections.abc import Sequence

from alembic import op

revision: str = "f1a2b3c4d5e6"
down_revision: str | Sequence[str] | None = "e4a1b2c3d4e5"
branch_labels: str | Sequence[str] | None = None
depends_on: str | Sequence[str] | None = None


def upgrade() -> None:
    """Add parent composite unique indexes and enforce composite FKs on profiling_records."""
    op.create_index(
        "uq_snapshots_id_dataset",
        "source_snapshots",
        ["id", "dataset_id"],
        unique=True,
    )
    op.create_index(
        "uq_materializations_ownership",
        "connector_materializations",
        ["id", "dataset_id", "source_snapshot_id", "derived_artifact_id"],
        unique=True,
    )
    with op.batch_alter_table("profiling_records") as batch_op:
        batch_op.create_foreign_key(
            "fk_profiling_artifact_same_dataset",
            "artifacts",
            ["canonical_artifact_id", "dataset_id"],
            ["id", "dataset_id"],
            ondelete="RESTRICT",
        )
        batch_op.create_foreign_key(
            "fk_profiling_snapshot_same_dataset",
            "source_snapshots",
            ["source_snapshot_id", "dataset_id"],
            ["id", "dataset_id"],
            ondelete="RESTRICT",
        )
        batch_op.create_foreign_key(
            "fk_profiling_materialization_same_ownership",
            "connector_materializations",
            ["materialization_id", "dataset_id", "source_snapshot_id", "canonical_artifact_id"],
            ["id", "dataset_id", "source_snapshot_id", "derived_artifact_id"],
            ondelete="RESTRICT",
        )


def downgrade() -> None:
    """Revert composite ownership foreign keys back to single-column FKs."""
    with op.batch_alter_table("profiling_records") as batch_op:
        batch_op.drop_constraint("fk_profiling_materialization_same_ownership", type_="foreignkey")
        batch_op.drop_constraint("fk_profiling_snapshot_same_dataset", type_="foreignkey")
        batch_op.drop_constraint("fk_profiling_artifact_same_dataset", type_="foreignkey")
    op.drop_index("uq_materializations_ownership", table_name="connector_materializations")
    op.drop_index("uq_snapshots_id_dataset", table_name="source_snapshots")
