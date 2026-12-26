"""Persist the per-session voice turn budget.

The API accepts ``max_turns`` on ``POST /api/voice/sessions`` and reports it to
the WebSocket client in ``session_ready``; storing it on the row makes the
requested budget survive process restarts and multi-pod hand-offs.

Revision ID: 002_voice_session_max_turns
Revises: 001_initial_schema
Create Date: 2026-12-26
"""

from __future__ import annotations

import sqlalchemy as sa
from alembic import op

revision = "002_voice_session_max_turns"
down_revision = "001_initial_schema"
branch_labels = None
depends_on = None


def upgrade() -> None:
    op.add_column(
        "voice_sessions",
        sa.Column(
            "max_turns",
            sa.Integer,
            nullable=False,
            server_default=sa.text("6"),
        ),
    )
    op.create_check_constraint(
        "ck_voice_sessions_max_turns",
        "voice_sessions",
        "max_turns >= 1 AND max_turns <= 20",
    )


def downgrade() -> None:
    op.drop_constraint("ck_voice_sessions_max_turns", "voice_sessions", type_="check")
    op.drop_column("voice_sessions", "max_turns")
