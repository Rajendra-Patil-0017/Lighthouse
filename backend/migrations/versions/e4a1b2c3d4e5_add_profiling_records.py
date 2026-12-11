"""add_profiling_records

Revision ID: e4a1b2c3d4e5
Revises: d7f1a2b3c4d5
Create Date: 2026-12-11 12:47:00.000000
"""

from __future__ import annotations

from collections.abc import Sequence

import sqlalchemy as sa
from alembic import op

revision: str = "e4a1b2c3d4e5"
down_revision: str | Sequence[str] | None = "d7f1a2b3c4d5"
branch_labels: str | Sequence[str] | None = None
depends_on: str | Sequence[str] | None = None


def upgrade() -> None:
    op.create_table(
        "profiling_records",
        sa.Column("id", sa.String(length=64), nullable=False),
        sa.Column("dataset_id", sa.String(length=64), nullable=False),
        sa.Column("source_snapshot_id", sa.String(length=64), nullable=False),
        sa.Column("materialization_id", sa.String(length=64), nullable=False),
        sa.Column("canonical_artifact_id", sa.String(length=64), nullable=False),
        sa.Column("canonical_artifact_sha256", sa.String(length=64), nullable=False),
        sa.Column("canonical_schema_fingerprint", sa.String(length=64), nullable=False),
        sa.Column("configuration_fingerprint", sa.String(length=64), nullable=False),
        sa.Column("algorithm_version", sa.String(length=64), nullable=False),
        sa.Column("result_schema_version", sa.String(length=64), nullable=False),
        sa.Column("profile_identity_fingerprint", sa.String(length=64), nullable=False),
        sa.Column("profile_json", sa.Text(), nullable=False),
        sa.Column("profile_result_sha256", sa.String(length=64), nullable=False),
        sa.Column("profile_byte_size", sa.Integer(), nullable=False),
        sa.Column("created_at_utc", sa.String(length=64), nullable=False),
        sa.ForeignKeyConstraint(["dataset_id"], ["datasets.id"], ondelete="RESTRICT"),
        sa.ForeignKeyConstraint(
            ["source_snapshot_id"],
            ["source_snapshots.id"],
            ondelete="RESTRICT",
        ),
        sa.ForeignKeyConstraint(
            ["materialization_id"],
            ["connector_materializations.id"],
            ondelete="RESTRICT",
        ),
        sa.ForeignKeyConstraint(
            ["canonical_artifact_id"],
            ["artifacts.id"],
            ondelete="RESTRICT",
        ),
        sa.CheckConstraint(
            "length(canonical_artifact_sha256) = 64",
            name="ck_profiling_artifact_sha256_length",
        ),
        sa.CheckConstraint(
            "length(canonical_schema_fingerprint) = 64",
            name="ck_profiling_schema_fingerprint_length",
        ),
        sa.CheckConstraint(
            "length(configuration_fingerprint) = 64",
            name="ck_profiling_config_fingerprint_length",
        ),
        sa.CheckConstraint(
            "length(profile_identity_fingerprint) = 64",
            name="ck_profiling_identity_fingerprint_length",
        ),
        sa.CheckConstraint(
            "length(profile_result_sha256) = 64",
            name="ck_profiling_result_sha256_length",
        ),
        sa.CheckConstraint(
            "profile_byte_size >= 0",
            name="ck_profiling_byte_size_non_negative",
        ),
        sa.PrimaryKeyConstraint("id"),
        sa.UniqueConstraint(
            "profile_identity_fingerprint",
            name="uq_profiling_records_identity",
        ),
    )
    op.create_index(
        "ix_profiling_records_materialization_created",
        "profiling_records",
        ["materialization_id", "created_at_utc"],
        unique=False,
    )
    op.create_index(
        "ix_profiling_records_dataset_created",
        "profiling_records",
        ["dataset_id", "created_at_utc"],
        unique=False,
    )


def downgrade() -> None:
    bind = op.get_bind()
    profile_count = bind.execute(sa.text("SELECT COUNT(*) FROM profiling_records")).scalar_one()
    if int(profile_count) > 0:
        raise RuntimeError(
            "Refusing to downgrade profiling persistence while profile records exist."
        )
    op.drop_index(
        "ix_profiling_records_dataset_created",
        table_name="profiling_records",
    )
    op.drop_index(
        "ix_profiling_records_materialization_created",
        table_name="profiling_records",
    )
    op.drop_table("profiling_records")
