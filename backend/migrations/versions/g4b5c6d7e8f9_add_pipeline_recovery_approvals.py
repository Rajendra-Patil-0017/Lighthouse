"""Add immutable human-approved schema-drift recovery approvals (Part 5.4).

Revision ID: g4b5c6d7e8f9
Revises: f3a4b5c6d7e8
Create Date: 2026-12-22 12:08:00.000000
"""

from __future__ import annotations

from collections.abc import Sequence

import sqlalchemy as sa
from alembic import op

revision: str = "g4b5c6d7e8f9"
down_revision: str | Sequence[str] | None = "f3a4b5c6d7e8"
branch_labels: str | Sequence[str] | None = None
depends_on: str | Sequence[str] | None = None


def upgrade() -> None:
    op.create_table(
        "pipeline_recovery_approvals",
        sa.Column("id", sa.String(length=64), primary_key=True),
        sa.Column("pipeline_id", sa.String(length=64), nullable=False),
        sa.Column("version_id", sa.String(length=64), nullable=False),
        sa.Column("version_number", sa.Integer(), nullable=False),
        sa.Column("definition_fingerprint", sa.String(length=64), nullable=False),
        sa.Column("dataset_id", sa.String(length=64), nullable=False),
        sa.Column("source_snapshot_id", sa.String(length=64), nullable=False),
        sa.Column("materialization_id", sa.String(length=64), nullable=False),
        sa.Column("input_artifact_id", sa.String(length=64), nullable=False),
        sa.Column("input_artifact_sha256", sa.String(length=64), nullable=False),
        sa.Column("expected_schema_fingerprint", sa.String(length=64), nullable=False),
        sa.Column("actual_schema_fingerprint", sa.String(length=64), nullable=False),
        sa.Column("drift_status", sa.String(length=32), nullable=False),
        sa.Column("proposed_mapping_json", sa.Text(), nullable=False),
        sa.Column("mapping_fingerprint", sa.String(length=64), nullable=False),
        sa.Column("status", sa.String(length=16), nullable=False),
        sa.Column("token_nonce_sha256", sa.String(length=64), nullable=True),
        sa.Column("explicit_confirmation", sa.Boolean(), nullable=False),
        sa.Column("decided_by", sa.String(length=64), nullable=False),
        sa.Column("decision_note", sa.Text(), nullable=False, server_default=""),
        sa.Column("decided_at_utc", sa.DateTime(timezone=True), nullable=False),
        sa.Column("expires_at_utc", sa.DateTime(timezone=True), nullable=False),
        sa.Column("consumed_at_utc", sa.DateTime(timezone=True), nullable=True),
        sa.Column("consumed_execution_id", sa.String(length=64), nullable=True),
        sa.ForeignKeyConstraint(
            ["version_id", "pipeline_id", "version_number", "definition_fingerprint"],
            [
                "pipeline_versions.id",
                "pipeline_versions.pipeline_id",
                "pipeline_versions.version_number",
                "pipeline_versions.definition_fingerprint",
            ],
            ondelete="RESTRICT",
            name="fk_pip_rec_version_identity",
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
            name="fk_pip_rec_materialization_owner",
        ),
        sa.UniqueConstraint("token_nonce_sha256", name="uq_pip_rec_token_nonce_sha256"),
        sa.CheckConstraint(
            "status IN ('approved', 'rejected', 'expired', 'consumed')",
            name="ck_pip_rec_status",
        ),
        sa.CheckConstraint(
            "length(definition_fingerprint) = 64 AND length(input_artifact_sha256) = 64 "
            "AND length(expected_schema_fingerprint) = 64 "
            "AND length(actual_schema_fingerprint) = 64 "
            "AND length(mapping_fingerprint) = 64",
            name="ck_pip_rec_sha256_lengths",
        ),
        sa.CheckConstraint(
            "explicit_confirmation = 1",
            name="ck_pip_rec_explicit_confirmation",
        ),
    )
    op.create_index("ix_pip_rec_dataset", "pipeline_recovery_approvals", ["dataset_id"])
    op.create_index("ix_pip_rec_version", "pipeline_recovery_approvals", ["version_id"])
    op.create_index(
        "ix_pip_rec_materialization",
        "pipeline_recovery_approvals",
        ["materialization_id"],
    )
    op.execute(
        """
        CREATE TRIGGER trg_pip_rec_identity_immutable
        BEFORE UPDATE OF id, pipeline_id, version_id, version_number, definition_fingerprint,
            dataset_id, source_snapshot_id, materialization_id, input_artifact_id,
            input_artifact_sha256, expected_schema_fingerprint, actual_schema_fingerprint,
            drift_status, proposed_mapping_json, mapping_fingerprint, token_nonce_sha256,
            explicit_confirmation, decided_by, decision_note, decided_at_utc, expires_at_utc
        ON pipeline_recovery_approvals
        BEGIN
            SELECT RAISE(ABORT, 'pipeline recovery approval identity is immutable');
        END
        """
    )
    op.execute(
        """
        CREATE TRIGGER trg_pip_rec_transition_valid
        BEFORE UPDATE OF status, consumed_at_utc, consumed_execution_id
        ON pipeline_recovery_approvals
        WHEN NOT (
            OLD.status = 'approved'
            AND NEW.status IN ('consumed', 'expired')
        )
        OR (
            NEW.status = 'consumed'
            AND (NEW.consumed_at_utc IS NULL OR NEW.consumed_execution_id IS NULL)
        )
        BEGIN
            SELECT RAISE(ABORT, 'invalid pipeline recovery approval transition');
        END
        """
    )


def downgrade() -> None:
    conn = op.get_bind()
    count = conn.execute(sa.text("SELECT COUNT(*) FROM pipeline_recovery_approvals")).scalar_one()
    if count and int(count) > 0:
        raise RuntimeError(
            "Refusing to downgrade g4b5c6d7e8f9 while pipeline_recovery_approvals rows exist."
        )
    op.execute("DROP TRIGGER IF EXISTS trg_pip_rec_transition_valid")
    op.execute("DROP TRIGGER IF EXISTS trg_pip_rec_identity_immutable")
    op.drop_index("ix_pip_rec_materialization", table_name="pipeline_recovery_approvals")
    op.drop_index("ix_pip_rec_version", table_name="pipeline_recovery_approvals")
    op.drop_index("ix_pip_rec_dataset", table_name="pipeline_recovery_approvals")
    op.drop_table("pipeline_recovery_approvals")
