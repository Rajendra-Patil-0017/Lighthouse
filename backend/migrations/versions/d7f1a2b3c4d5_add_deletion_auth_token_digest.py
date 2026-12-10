"""add_deletion_auth_token_digest

Revision ID: d7f1a2b3c4d5
Revises: c4e9a1f2b803
Create Date: 2026-12-10 15:45:00.000000
"""

from __future__ import annotations

from collections.abc import Sequence

import sqlalchemy as sa
from alembic import op

revision: str = "d7f1a2b3c4d5"
down_revision: str | Sequence[str] | None = "c4e9a1f2b803"
branch_labels: str | Sequence[str] | None = None
depends_on: str | Sequence[str] | None = None


def upgrade() -> None:
    """Add a nullable complete-token digest for exact restart-safe replay recognition."""
    op.add_column(
        "deletion_operations",
        sa.Column("auth_token_sha256", sa.String(length=64), nullable=True),
    )
    op.create_index(
        "uq_deletion_operations_auth_token",
        "deletion_operations",
        ["auth_token_sha256"],
        unique=True,
        sqlite_where=sa.text("auth_token_sha256 IS NOT NULL"),
    )


def downgrade() -> None:
    """Reject downgrade only if newly authenticated exact-token replay evidence exists."""
    bind = op.get_bind()
    populated_count = bind.execute(
        sa.text("SELECT COUNT(*) FROM deletion_operations WHERE auth_token_sha256 IS NOT NULL")
    ).scalar_one()
    if int(populated_count) > 0:
        raise RuntimeError(
            "Refusing to downgrade deletion journal while exact-token replay evidence exists."
        )
    op.drop_index(
        "uq_deletion_operations_auth_token",
        table_name="deletion_operations",
    )
    op.drop_column("deletion_operations", "auth_token_sha256")
