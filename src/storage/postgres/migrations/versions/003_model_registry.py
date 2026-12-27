"""Model registry with a single production slot.

`model_predictions.model_version` already records which model scored a row, so
promotions need an auditable record of *what artifact digest* was serving when.
A partial unique index guarantees at most one row with status='production'; the
promotion CLI archives the incumbent and inserts the new row in one transaction.

Revision ID: 003_model_registry
Revises: 002_voice_session_max_turns
Create Date: 2026-12-26
"""

from __future__ import annotations

import sqlalchemy as sa
from alembic import op
from sqlalchemy.dialects import postgresql

revision = "003_model_registry"
down_revision = "002_voice_session_max_turns"
branch_labels = None
depends_on = None


def upgrade() -> None:
    op.create_table(
        "model_registry",
        sa.Column("id", sa.BigInteger, primary_key=True, autoincrement=True),
        sa.Column("model_version", sa.String(64), nullable=False),
        sa.Column("artifact_digest", sa.String(64), nullable=False),
        sa.Column(
            "status",
            sa.String(16),
            nullable=False,
            server_default=sa.text("'candidate'"),
        ),
        sa.Column(
            "metrics",
            postgresql.JSONB,
            nullable=False,
            server_default=sa.text("'{}'::jsonb"),
        ),
        sa.Column("promoted_by", sa.String(255)),
        sa.Column("promoted_at", sa.DateTime(timezone=True)),
        sa.Column("notes", sa.Text),
        sa.Column(
            "created_at",
            sa.DateTime(timezone=True),
            nullable=False,
            server_default=sa.text("now()"),
        ),
        sa.CheckConstraint(
            "status IN ('candidate', 'production', 'archived')",
            name="ck_model_registry_status",
        ),
        sa.UniqueConstraint(
            "model_version", "artifact_digest", name="uq_model_registry_version_digest"
        ),
    )
    op.create_index(
        "ix_model_registry_status", "model_registry", ["status"]
    )
    # At most one production model at any time.
    op.create_index(
        "uq_model_registry_single_production",
        "model_registry",
        [sa.text("(1)")],
        unique=True,
        postgresql_where=sa.text("status = 'production'"),
    )


def downgrade() -> None:
    op.drop_index("uq_model_registry_single_production", table_name="model_registry")
    op.drop_index("ix_model_registry_status", table_name="model_registry")
    op.drop_table("model_registry")
