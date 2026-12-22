"""Harden pipeline governance history and authorization outcomes.

Revision ID: d1e2f3a4b5c6
Revises: d0e1f2a3b4c5
Create Date: 2026-12-19 13:15:00.000000
"""

from __future__ import annotations

from collections.abc import Sequence

import sqlalchemy as sa
from alembic import op

revision: str = "d1e2f3a4b5c6"
down_revision: str | Sequence[str] | None = "d0e1f2a3b4c5"
branch_labels: str | Sequence[str] | None = None
depends_on: str | Sequence[str] | None = None


_TRIGGERS = (
    "trg_pipeline_versions_immutable_update",
    "trg_pipeline_versions_immutable_delete",
    "trg_pipeline_versions_insert_as_draft",
    "trg_pipeline_approval_decisions_immutable_update",
    "trg_pipeline_approval_decisions_immutable_delete",
    "trg_pipeline_decision_insert_matches_current_state",
    "trg_pipeline_status_update_requires_decision",
    "trg_pipeline_approval_pointer_matches_decision",
    "trg_pipeline_lifecycle_timestamps_match_history",
    "trg_pipeline_auth_identity_immutable",
    "trg_pipeline_auth_outcome_once",
)


def upgrade() -> None:
    """Add append-only governance enforcement and terminal auth outcomes."""
    op.add_column(
        "pipeline_authorization_consumptions",
        sa.Column(
            "execution_status",
            sa.String(length=16),
            nullable=False,
            server_default="started",
        ),
    )
    op.add_column(
        "pipeline_authorization_consumptions",
        sa.Column("execution_finished_at_utc", sa.DateTime(timezone=True), nullable=True),
    )
    op.add_column(
        "pipeline_authorization_consumptions",
        sa.Column("execution_failure_code", sa.String(length=64), nullable=True),
    )

    op.execute(
        """
        CREATE TRIGGER trg_pipeline_versions_immutable_update
        BEFORE UPDATE OF id, pipeline_id, version_number, schema_version, step_count,
            expected_input_schema_fingerprint, expected_input_schema_json,
            predicted_output_schema_fingerprint, predicted_output_schema_json, steps_json,
            definition_fingerprint, canonical_version_json, notes, created_at_utc
        ON pipeline_versions
        BEGIN
            SELECT RAISE(ABORT, 'pipeline version definitions are immutable');
        END
        """
    )
    op.execute(
        """
        CREATE TRIGGER trg_pipeline_versions_immutable_delete
        BEFORE DELETE ON pipeline_versions
        BEGIN
            SELECT RAISE(ABORT, 'pipeline versions are immutable');
        END
        """
    )
    op.execute(
        """
        CREATE TRIGGER trg_pipeline_versions_insert_as_draft
        BEFORE INSERT ON pipeline_versions
        WHEN NEW.approval_status != 'draft'
          OR NEW.approval_decision_id IS NOT NULL
          OR NEW.approved_at_utc IS NOT NULL
          OR NEW.rejected_at_utc IS NOT NULL
          OR NEW.retired_at_utc IS NOT NULL
        BEGIN
            SELECT RAISE(ABORT, 'pipeline versions must be created as drafts');
        END
        """
    )
    op.execute(
        """
        CREATE TRIGGER trg_pipeline_approval_decisions_immutable_update
        BEFORE UPDATE ON pipeline_approval_decisions
        BEGIN
            SELECT RAISE(ABORT, 'pipeline approval decisions are immutable');
        END
        """
    )
    op.execute(
        """
        CREATE TRIGGER trg_pipeline_approval_decisions_immutable_delete
        BEFORE DELETE ON pipeline_approval_decisions
        BEGIN
            SELECT RAISE(ABORT, 'pipeline approval decisions are append-only');
        END
        """
    )
    op.execute(
        """
        CREATE TRIGGER trg_pipeline_decision_insert_matches_current_state
        BEFORE INSERT ON pipeline_approval_decisions
        WHEN NOT EXISTS (
            SELECT 1
            FROM pipeline_versions AS v
            WHERE v.id = NEW.version_id
              AND v.pipeline_id = NEW.pipeline_id
              AND v.version_number = NEW.version_number
              AND v.definition_fingerprint = NEW.definition_fingerprint
              AND v.approval_status = NEW.previous_status
              AND NEW.explicit_confirmation = 1
              AND (
                    (NEW.previous_status = 'draft'
                        AND NEW.new_status IN ('approved', 'rejected', 'retired'))
                 OR (NEW.previous_status IN ('approved', 'rejected')
                        AND NEW.new_status = 'retired')
              )
        )
        BEGIN
            SELECT RAISE(ABORT, 'pipeline approval decision does not match current state');
        END
        """
    )
    op.execute(
        """
        CREATE TRIGGER trg_pipeline_status_update_requires_decision
        BEFORE UPDATE OF approval_status ON pipeline_versions
        WHEN NEW.approval_status != OLD.approval_status
          AND NOT EXISTS (
            SELECT 1
            FROM pipeline_approval_decisions AS d
            WHERE d.version_id = OLD.id
              AND d.pipeline_id = OLD.pipeline_id
              AND d.version_number = OLD.version_number
              AND d.definition_fingerprint = OLD.definition_fingerprint
              AND d.previous_status = OLD.approval_status
              AND d.new_status = NEW.approval_status
              AND d.explicit_confirmation = 1
              AND (
                    (NEW.approval_status = 'approved'
                        AND d.decided_at_utc = NEW.approved_at_utc)
                 OR (NEW.approval_status = 'rejected'
                        AND d.decided_at_utc = NEW.rejected_at_utc)
                 OR (NEW.approval_status = 'retired'
                        AND d.decided_at_utc = NEW.retired_at_utc)
              )
          )
        BEGIN
            SELECT RAISE(ABORT, 'pipeline status update requires matching decision');
        END
        """
    )
    op.execute(
        """
        CREATE TRIGGER trg_pipeline_approval_pointer_matches_decision
        BEFORE UPDATE OF approval_decision_id, approved_at_utc ON pipeline_versions
        WHEN NEW.approval_decision_id IS NOT NULL
          AND NOT EXISTS (
            SELECT 1
            FROM pipeline_approval_decisions AS d
            WHERE d.id = NEW.approval_decision_id
              AND d.version_id = NEW.id
              AND d.pipeline_id = NEW.pipeline_id
              AND d.version_number = NEW.version_number
              AND d.definition_fingerprint = NEW.definition_fingerprint
              AND d.new_status = 'approved'
              AND d.decided_at_utc = NEW.approved_at_utc
              AND d.explicit_confirmation = 1
          )
        BEGIN
            SELECT RAISE(ABORT, 'pipeline approval pointer does not match decision');
        END
        """
    )
    op.execute(
        """
        CREATE TRIGGER trg_pipeline_lifecycle_timestamps_match_history
        BEFORE UPDATE OF approved_at_utc, rejected_at_utc, retired_at_utc
        ON pipeline_versions
        WHEN
            (NEW.approved_at_utc IS NOT NULL AND NOT EXISTS (
                SELECT 1 FROM pipeline_approval_decisions AS d
                WHERE d.id = NEW.approval_decision_id
                  AND d.version_id = NEW.id
                  AND d.pipeline_id = NEW.pipeline_id
                  AND d.version_number = NEW.version_number
                  AND d.definition_fingerprint = NEW.definition_fingerprint
                  AND d.new_status = 'approved'
                  AND d.decided_at_utc = NEW.approved_at_utc
            ))
            OR (NEW.rejected_at_utc IS NOT NULL AND NOT EXISTS (
                SELECT 1 FROM pipeline_approval_decisions AS d
                WHERE d.version_id = NEW.id
                  AND d.pipeline_id = NEW.pipeline_id
                  AND d.version_number = NEW.version_number
                  AND d.definition_fingerprint = NEW.definition_fingerprint
                  AND d.new_status = 'rejected'
                  AND d.decided_at_utc = NEW.rejected_at_utc
            ))
            OR (NEW.retired_at_utc IS NOT NULL AND NOT EXISTS (
                SELECT 1 FROM pipeline_approval_decisions AS d
                WHERE d.version_id = NEW.id
                  AND d.pipeline_id = NEW.pipeline_id
                  AND d.version_number = NEW.version_number
                  AND d.definition_fingerprint = NEW.definition_fingerprint
                  AND d.new_status = 'retired'
                  AND d.decided_at_utc = NEW.retired_at_utc
            ))
        BEGIN
            SELECT RAISE(ABORT, 'pipeline lifecycle timestamps must match decision history');
        END
        """
    )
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


def downgrade() -> None:
    """Refuse to drop governance/audit safeguards while pipeline state exists."""
    bind = op.get_bind()
    for table_name in (
        "pipeline_authorization_consumptions",
        "pipeline_approval_decisions",
        "pipeline_versions",
        "pipelines",
    ):
        count = int(bind.execute(sa.text(f"SELECT COUNT(*) FROM {table_name}")).scalar() or 0)
        if count:
            raise RuntimeError(
                "Refusing destructive Alembic downgrade while pipeline governance rows exist "
                f"in {table_name}."
            )

    for trigger in _TRIGGERS:
        op.execute(f"DROP TRIGGER IF EXISTS {trigger}")
    op.drop_column("pipeline_authorization_consumptions", "execution_failure_code")
    op.drop_column("pipeline_authorization_consumptions", "execution_finished_at_utc")
    op.drop_column("pipeline_authorization_consumptions", "execution_status")
