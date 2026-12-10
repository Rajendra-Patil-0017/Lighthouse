"""add_deletion_journal

Revision ID: c4e9a1f2b803
Revises: 8b3c1e9f4a12
Create Date: 2026-12-10 13:20:00.000000
"""

from __future__ import annotations

from collections.abc import Sequence

import sqlalchemy as sa
from alembic import op

revision: str = "c4e9a1f2b803"
down_revision: str | Sequence[str] | None = "8b3c1e9f4a12"
branch_labels: str | Sequence[str] | None = None
depends_on: str | Sequence[str] | None = None


def upgrade() -> None:
    """Create durable deletion_operations and deletion_operation_artifacts tables."""
    op.create_table(
        "deletion_operations",
        sa.Column("id", sa.String(length=64), nullable=False),
        sa.Column("dataset_id", sa.String(length=64), nullable=False),
        sa.Column("operation_version", sa.Integer(), nullable=False),
        sa.Column("plan_fingerprint", sa.String(length=64), nullable=False),
        sa.Column("auth_nonce_sha256", sa.String(length=64), nullable=False),
        sa.Column("status", sa.String(length=32), nullable=False),
        sa.Column("eligibility", sa.String(length=32), nullable=False),
        sa.Column("staging_relpath", sa.String(length=512), nullable=True),
        sa.Column("expected_snapshot_count", sa.Integer(), nullable=False),
        sa.Column("expected_ingestion_count", sa.Integer(), nullable=False),
        sa.Column("expected_materialization_count", sa.Integer(), nullable=False),
        sa.Column("expected_artifact_count", sa.Integer(), nullable=False),
        sa.Column("deleted_snapshot_count", sa.Integer(), nullable=False),
        sa.Column("deleted_ingestion_count", sa.Integer(), nullable=False),
        sa.Column("deleted_materialization_count", sa.Integer(), nullable=False),
        sa.Column("deleted_artifact_count", sa.Integer(), nullable=False),
        sa.Column("purged_file_count", sa.Integer(), nullable=False),
        sa.Column("missing_file_count", sa.Integer(), nullable=False),
        sa.Column("restored_file_count", sa.Integer(), nullable=False),
        sa.Column("metadata_committed", sa.Boolean(), nullable=False),
        sa.Column("error_code", sa.String(length=64), nullable=True),
        sa.Column("created_at_utc", sa.String(length=64), nullable=False),
        sa.Column("updated_at_utc", sa.String(length=64), nullable=False),
        sa.Column("completed_at_utc", sa.String(length=64), nullable=True),
        sa.CheckConstraint(
            "status IN ('authorized', 'staging', 'staged', 'metadata_committed', "
            "'purging', 'completed', 'rollback_pending', 'rolled_back', 'recovery_blocked')",
            name="ck_deletion_operations_status_valid",
        ),
        sa.CheckConstraint(
            "eligibility IN ('eligible', 'eligible_with_warnings')",
            name="ck_deletion_operations_eligibility_valid",
        ),
        sa.CheckConstraint(
            "operation_version >= 1 "
            "AND expected_snapshot_count >= 0 AND expected_ingestion_count >= 0 "
            "AND expected_materialization_count >= 0 AND expected_artifact_count >= 0 "
            "AND deleted_snapshot_count >= 0 AND deleted_ingestion_count >= 0 "
            "AND deleted_materialization_count >= 0 AND deleted_artifact_count >= 0 "
            "AND purged_file_count >= 0 AND missing_file_count >= 0 AND restored_file_count >= 0",
            name="ck_deletion_operations_counts_non_negative",
        ),
        sa.PrimaryKeyConstraint("id"),
        sa.UniqueConstraint("auth_nonce_sha256", name="uq_deletion_operations_auth_nonce"),
    )
    op.create_index(
        "uq_deletion_operations_active_dataset",
        "deletion_operations",
        ["dataset_id"],
        unique=True,
        sqlite_where=sa.text("status NOT IN ('completed', 'rolled_back')"),
    )
    op.create_index(
        "ix_deletion_operations_status_created",
        "deletion_operations",
        ["status", "created_at_utc"],
        unique=False,
    )

    op.create_table(
        "deletion_operation_artifacts",
        sa.Column("id", sa.String(length=64), nullable=False),
        sa.Column("operation_id", sa.String(length=64), nullable=False),
        sa.Column("artifact_id", sa.String(length=64), nullable=False),
        sa.Column("dataset_id", sa.String(length=64), nullable=False),
        sa.Column("category", sa.String(length=32), nullable=False),
        sa.Column("original_relpath", sa.String(length=512), nullable=False),
        sa.Column("staging_relpath", sa.String(length=512), nullable=False),
        sa.Column("expected_byte_size", sa.Integer(), nullable=False),
        sa.Column("initial_safety_status", sa.String(length=32), nullable=False),
        sa.Column("file_device_id", sa.String(length=64), nullable=True),
        sa.Column("file_inode", sa.String(length=64), nullable=True),
        sa.Column("transfer_state", sa.String(length=32), nullable=False),
        sa.CheckConstraint("expected_byte_size >= 0", name="ck_deletion_op_artifacts_size_nonneg"),
        sa.CheckConstraint(
            "initial_safety_status IN ('present', 'missing', 'size_mismatch')",
            name="ck_deletion_op_artifacts_safety_valid",
        ),
        sa.CheckConstraint(
            "transfer_state IN ('pending', 'missing_at_plan', 'staging_initiated', 'staged', "
            "'restored', 'purged', 'missing_at_purge', 'blocked')",
            name="ck_deletion_op_artifacts_state_valid",
        ),
        sa.ForeignKeyConstraint(
            ["operation_id"],
            ["deletion_operations.id"],
            ondelete="RESTRICT",
        ),
        sa.PrimaryKeyConstraint("id"),
        sa.UniqueConstraint("operation_id", "artifact_id", name="uq_deletion_op_artifacts_op_art"),
    )
    op.create_index(
        "ix_deletion_op_artifacts_operation",
        "deletion_operation_artifacts",
        ["operation_id"],
        unique=False,
    )


def downgrade() -> None:
    """Reject downgrade if active or recovery-blocked deletion operations exist."""
    bind = op.get_bind()
    active_count = bind.execute(
        sa.text(
            "SELECT COUNT(*) FROM deletion_operations "
            "WHERE status NOT IN ('completed', 'rolled_back')"
        )
    ).scalar_one()
    if int(active_count) > 0:
        raise RuntimeError(
            "Refusing to downgrade deletion journal while incomplete or "
            "recovery_blocked deletion operations exist."
        )

    op.drop_index("ix_deletion_op_artifacts_operation", table_name="deletion_operation_artifacts")
    op.drop_table("deletion_operation_artifacts")
    op.drop_index("ix_deletion_operations_status_created", table_name="deletion_operations")
    op.drop_index("uq_deletion_operations_active_dataset", table_name="deletion_operations")
    op.drop_table("deletion_operations")
