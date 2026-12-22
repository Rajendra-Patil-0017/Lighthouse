"""Persist pipeline worker lifecycle and crash-recovery outcomes.

Revision ID: e2f3a4b5c6d7
Revises: d1e2f3a4b5c6
Create Date: 2026-12-20 09:00:00.000000
"""

from __future__ import annotations

from collections.abc import Sequence

import sqlalchemy as sa
from alembic import op

revision: str = "e2f3a4b5c6d7"
down_revision: str | Sequence[str] | None = "d1e2f3a4b5c6"
branch_labels: str | Sequence[str] | None = None
depends_on: str | Sequence[str] | None = None


_REPLACED_TRIGGERS = (
    "trg_pipeline_auth_identity_immutable",
    "trg_pipeline_auth_outcome_once",
)


def _create_v2_triggers() -> None:
    op.execute(
        """
        CREATE TRIGGER trg_pipeline_auth_identity_immutable
        BEFORE UPDATE OF auth_nonce_sha256, auth_token_sha256, pipeline_id, version_id,
            version_number, definition_fingerprint, dataset_id, source_snapshot_id,
            materialization_id, input_artifact_id, input_artifact_sha256,
            input_schema_fingerprint, output_schema_fingerprint, consumed_at_utc,
            execution_id
        ON pipeline_authorization_consumptions
        BEGIN
            SELECT RAISE(ABORT, 'pipeline authorization identity is immutable');
        END
        """
    )
    op.execute(
        """
        CREATE TRIGGER trg_pipeline_auth_outcome_once
        BEFORE UPDATE OF execution_status, worker_pid, worker_started_at_utc,
            execution_finished_at_utc, execution_failure_code, execution_recovery_code
        ON pipeline_authorization_consumptions
        WHEN NOT (
            (OLD.execution_status = 'started'
                AND NEW.execution_status IN ('running', 'succeeded', 'failed', 'indeterminate'))
            OR (OLD.execution_status = 'running'
                AND NEW.execution_status IN ('succeeded', 'failed', 'indeterminate'))
        )
        OR (
            NEW.execution_status = 'running'
            AND (
                NEW.execution_id IS NULL
                OR NEW.worker_pid IS NULL
                OR NEW.worker_pid <= 0
                OR NEW.worker_started_at_utc IS NULL
                OR NEW.execution_finished_at_utc IS NOT NULL
                OR NEW.execution_failure_code IS NOT NULL
            )
        )
        OR (
            NEW.execution_status IN ('succeeded', 'failed', 'indeterminate')
            AND NEW.execution_finished_at_utc IS NULL
        )
        OR (
            NEW.execution_status = 'succeeded'
            AND (
                NEW.execution_failure_code IS NOT NULL
                OR NEW.execution_recovery_code IS NOT NULL
                OR NEW.execution_id IS NULL
                OR NEW.worker_pid IS NULL
                OR NEW.worker_started_at_utc IS NULL
            )
        )
        OR (
            NEW.execution_status = 'failed'
            AND (
                NEW.execution_failure_code IS NULL
                OR length(NEW.execution_failure_code) = 0
            )
        )
        OR (
            NEW.execution_status = 'indeterminate'
            AND (
                NEW.execution_failure_code IS NULL
                OR length(NEW.execution_failure_code) = 0
                OR NEW.execution_recovery_code IS NULL
                OR length(NEW.execution_recovery_code) = 0
            )
        )
        BEGIN
            SELECT RAISE(ABORT, 'invalid pipeline execution lifecycle transition');
        END
        """
    )
    op.execute(
        """
        CREATE TRIGGER trg_pipeline_auth_lifecycle_insert
        BEFORE INSERT ON pipeline_authorization_consumptions
        WHEN NEW.execution_id IS NULL
          OR NEW.execution_status != 'started'
          OR NEW.execution_finished_at_utc IS NOT NULL
          OR NEW.execution_failure_code IS NOT NULL
          OR NEW.execution_recovery_code IS NOT NULL
          OR NEW.worker_pid IS NOT NULL
          OR NEW.worker_started_at_utc IS NOT NULL
        BEGIN
            SELECT RAISE(ABORT, 'pipeline authorization must begin in started state');
        END
        """
    )


def _create_d1_outcome_trigger() -> None:
    op.execute(
        """
        CREATE TRIGGER trg_pipeline_auth_outcome_once
        BEFORE UPDATE OF execution_status, execution_finished_at_utc,
            execution_failure_code
        ON pipeline_authorization_consumptions
        WHEN OLD.execution_status != 'started'
          OR NEW.execution_status NOT IN ('succeeded', 'failed')
          OR NEW.execution_finished_at_utc IS NULL
          OR (
                NEW.execution_status = 'succeeded'
                AND NEW.execution_failure_code IS NOT NULL
          )
          OR (
                NEW.execution_status = 'failed'
                AND (
                    NEW.execution_failure_code IS NULL
                    OR length(NEW.execution_failure_code) = 0
                )
          )
        BEGIN
            SELECT RAISE(ABORT, 'pipeline execution outcome must be finalized once');
        END
        """
    )


def _create_d1_identity_trigger() -> None:
    op.execute(
        """
        CREATE TRIGGER trg_pipeline_auth_identity_immutable
        BEFORE UPDATE OF auth_nonce_sha256, auth_token_sha256, pipeline_id, version_id,
            version_number, definition_fingerprint, dataset_id, source_snapshot_id,
            materialization_id, input_artifact_id, input_artifact_sha256,
            input_schema_fingerprint, output_schema_fingerprint, consumed_at_utc
        ON pipeline_authorization_consumptions
        BEGIN
            SELECT RAISE(ABORT, 'pipeline authorization consumption identity is immutable');
        END
        """
    )


def upgrade() -> None:
    """Add worker identity and terminal reconciliation metadata, preserving existing rows."""
    op.add_column(
        "pipeline_authorization_consumptions",
        sa.Column("execution_id", sa.String(length=64), nullable=True),
    )
    op.add_column(
        "pipeline_authorization_consumptions",
        sa.Column("worker_pid", sa.Integer(), nullable=True),
    )
    op.add_column(
        "pipeline_authorization_consumptions",
        sa.Column("worker_started_at_utc", sa.DateTime(timezone=True), nullable=True),
    )
    op.add_column(
        "pipeline_authorization_consumptions",
        sa.Column("execution_recovery_code", sa.String(length=64), nullable=True),
    )
    op.create_index(
        "uq_pipeline_authorization_execution_id",
        "pipeline_authorization_consumptions",
        ["execution_id"],
        unique=True,
        sqlite_where=sa.text("execution_id IS NOT NULL"),
    )
    for trigger in _REPLACED_TRIGGERS:
        op.execute(f"DROP TRIGGER IF EXISTS {trigger}")
    _create_v2_triggers()


def downgrade() -> None:
    """Refuse to discard lifecycle evidence after it has been recorded."""
    bind = op.get_bind()
    lifecycle_rows = int(
        bind.execute(
            sa.text(
                "SELECT COUNT(*) FROM pipeline_authorization_consumptions "
                "WHERE execution_id IS NOT NULL OR worker_pid IS NOT NULL "
                "OR worker_started_at_utc IS NOT NULL OR execution_recovery_code IS NOT NULL "
                "OR execution_status = 'indeterminate'"
            )
        ).scalar()
        or 0
    )
    if lifecycle_rows:
        raise RuntimeError(
            "Refusing to remove pipeline execution lifecycle evidence while lifecycle rows exist."
        )

    for trigger in (
        "trg_pipeline_auth_identity_immutable",
        "trg_pipeline_auth_outcome_once",
        "trg_pipeline_auth_lifecycle_insert",
    ):
        op.execute(f"DROP TRIGGER IF EXISTS {trigger}")
    _create_d1_identity_trigger()
    _create_d1_outcome_trigger()
    op.drop_index(
        "uq_pipeline_authorization_execution_id",
        table_name="pipeline_authorization_consumptions",
    )
    op.drop_column("pipeline_authorization_consumptions", "execution_recovery_code")
    op.drop_column("pipeline_authorization_consumptions", "worker_started_at_utc")
    op.drop_column("pipeline_authorization_consumptions", "worker_pid")
    op.drop_column("pipeline_authorization_consumptions", "execution_id")
