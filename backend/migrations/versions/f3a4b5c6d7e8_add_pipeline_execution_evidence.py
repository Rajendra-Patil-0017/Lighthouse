"""Add durable execution-evidence bindings for Part 5.2 quarantine and lineage.

Revision ID: f3a4b5c6d7e8
Revises: e2f3a4b5c6d7
Create Date: 2026-12-22 10:45:00.000000
"""

from __future__ import annotations

from collections.abc import Sequence

import sqlalchemy as sa
from alembic import op

revision: str = "f3a4b5c6d7e8"
down_revision: str | Sequence[str] | None = "e2f3a4b5c6d7"
branch_labels: str | Sequence[str] | None = None
depends_on: str | Sequence[str] | None = None


def upgrade() -> None:
    op.create_index(
        "uq_pipeline_auth_evidence_owner",
        "pipeline_authorization_consumptions",
        ["auth_nonce_sha256", "execution_id", "dataset_id"],
        unique=True,
    )
    op.create_table(
        "pipeline_execution_evidence",
        sa.Column("id", sa.String(length=64), primary_key=True),
        sa.Column("auth_nonce_sha256", sa.String(length=64), nullable=False),
        sa.Column("execution_id", sa.String(length=64), nullable=False),
        sa.Column("dataset_id", sa.String(length=64), nullable=False),
        sa.Column("artifact_id", sa.String(length=64), nullable=False),
        sa.Column("evidence_role", sa.String(length=32), nullable=False),
        sa.Column("evidence_status", sa.String(length=16), nullable=False),
        sa.Column("artifact_category", sa.String(length=32), nullable=False),
        sa.Column("relative_path", sa.String(length=512), nullable=False),
        sa.Column("sha256_hex", sa.String(length=64), nullable=False),
        sa.Column("byte_size", sa.Integer(), nullable=False),
        sa.Column("created_at_utc", sa.DateTime(timezone=True), nullable=False),
        sa.ForeignKeyConstraint(
            ["auth_nonce_sha256", "execution_id", "dataset_id"],
            [
                "pipeline_authorization_consumptions.auth_nonce_sha256",
                "pipeline_authorization_consumptions.execution_id",
                "pipeline_authorization_consumptions.dataset_id",
            ],
            ondelete="RESTRICT",
            name="fk_pip_ev_auth_owner",
        ),
        sa.ForeignKeyConstraint(
            ["artifact_id", "dataset_id"],
            ["artifacts.id", "artifacts.dataset_id"],
            ondelete="RESTRICT",
            name="fk_pip_ev_artifact_owner",
        ),
        sa.UniqueConstraint("artifact_id", name="uq_pip_ev_artifact_id"),
        sa.UniqueConstraint("relative_path", name="uq_pip_ev_relative_path"),
        sa.CheckConstraint(
            "evidence_role IN ('processed_output', 'quarantine', 'disposition_lineage', "
            "'duplicate_lineage')",
            name="ck_pip_ev_role",
        ),
        sa.CheckConstraint(
            "evidence_status IN ('registered', 'ambiguous')",
            name="ck_pip_ev_status",
        ),
        sa.CheckConstraint(
            "artifact_category IN ('processed_output', 'quarantine')",
            name="ck_pip_ev_category",
        ),
        sa.CheckConstraint(
            "length(auth_nonce_sha256) = 64 AND length(sha256_hex) = 64",
            name="ck_pip_ev_sha256_lengths",
        ),
        sa.CheckConstraint(
            "byte_size >= 0",
            name="ck_pip_ev_byte_size_non_negative",
        ),
        sa.CheckConstraint(
            "(evidence_role = 'processed_output' AND artifact_category = 'processed_output') "
            "OR (evidence_role != 'processed_output' AND artifact_category = 'quarantine')",
            name="ck_pip_ev_role_category",
        ),
    )
    op.create_index(
        "ix_pip_ev_execution",
        "pipeline_execution_evidence",
        ["execution_id"],
    )
    op.create_index(
        "ix_pip_ev_dataset",
        "pipeline_execution_evidence",
        ["dataset_id"],
    )
    op.create_index(
        "ix_pip_ev_auth_nonce",
        "pipeline_execution_evidence",
        ["auth_nonce_sha256"],
    )
    op.execute(
        """
        CREATE TRIGGER trg_pipeline_exec_evidence_artifact_match
        BEFORE INSERT ON pipeline_execution_evidence
        WHEN NOT EXISTS (
            SELECT 1 FROM artifacts a
            WHERE a.id = NEW.artifact_id
              AND a.dataset_id = NEW.dataset_id
              AND a.category = NEW.artifact_category
              AND a.relative_path = NEW.relative_path
              AND a.sha256_hex = NEW.sha256_hex
              AND a.byte_size = NEW.byte_size
        )
        BEGIN
            SELECT RAISE(ABORT, 'pipeline execution evidence disagrees with artifact metadata');
        END
        """
    )
    op.execute(
        """
        CREATE TRIGGER trg_pipeline_exec_evidence_immutable
        BEFORE UPDATE ON pipeline_execution_evidence
        BEGIN
            SELECT RAISE(ABORT, 'pipeline execution evidence records are immutable');
        END
        """
    )


def downgrade() -> None:
    conn = op.get_bind()
    count = conn.execute(sa.text("SELECT COUNT(*) FROM pipeline_execution_evidence")).scalar_one()
    if count and int(count) > 0:
        raise RuntimeError(
            "Refusing to downgrade f3a4b5c6d7e8 while pipeline_execution_evidence rows exist."
        )
    op.execute("DROP TRIGGER IF EXISTS trg_pipeline_exec_evidence_immutable")
    op.execute("DROP TRIGGER IF EXISTS trg_pipeline_exec_evidence_artifact_match")
    op.drop_index("ix_pip_ev_auth_nonce", table_name="pipeline_execution_evidence")
    op.drop_index("ix_pip_ev_dataset", table_name="pipeline_execution_evidence")
    op.drop_index("ix_pip_ev_execution", table_name="pipeline_execution_evidence")
    op.drop_table("pipeline_execution_evidence")
    op.drop_index(
        "uq_pipeline_auth_evidence_owner",
        table_name="pipeline_authorization_consumptions",
    )
