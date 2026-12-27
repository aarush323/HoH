"""Read-path indexes: trigram search, trend/geo/voice/audit covering indexes.

All statements are ``IF [NOT] EXISTS`` so re-running the migration on a database
that already has some of the objects is a no-op. The trigram indexes are guarded
behind a PostgreSQL dialect check: they need the ``pg_trgm`` extension, which
only exists on Postgres. Any other dialect falls back to plain btree indexes so
an offline/emulated migration does not explode.

Revision ID: 004_perf_indexes
Revises: 003_model_registry
Create Date: 2026-12-26
"""

from __future__ import annotations

from alembic import op

revision = "004_perf_indexes"
down_revision = "003_model_registry"
branch_labels = None
depends_on = None


# Trigram (GIN) indexes power the watchlist ``ILIKE '%term%'`` search on
# full_name / email / customer_id.
_TRGM_INDEXES = (
    ("ix_customers_full_name_trgm", "customers", "full_name"),
    ("ix_customers_email_trgm", "customers", "email"),
    ("ix_customers_customer_id_trgm", "customers", "customer_id"),
)

# Composite indexes for the dashboard trend, shock matrix, voice history and
# audit lookup paths.
_PLAIN_INDEXES = (
    (
        "ix_predictions_week_model",
        "CREATE INDEX IF NOT EXISTS ix_predictions_week_model "
        "ON model_predictions (observation_week DESC, model_version)",
    ),
    (
        "ix_customers_geo_shock",
        "CREATE INDEX IF NOT EXISTS ix_customers_geo_shock "
        "ON customers (geography_zone, latest_shock_type)",
    ),
    (
        "ix_voice_active",
        "CREATE INDEX IF NOT EXISTS ix_voice_active "
        "ON voice_sessions (intervention_id, status, started_at DESC)",
    ),
    (
        "ix_voice_cust_started",
        "CREATE INDEX IF NOT EXISTS ix_voice_cust_started "
        "ON voice_sessions (customer_id, started_at DESC)",
    ),
    (
        "ix_voice_status_started",
        "CREATE INDEX IF NOT EXISTS ix_voice_status_started "
        "ON voice_sessions (status, started_at DESC)",
    ),
    (
        "ix_audit_entity_id",
        "CREATE INDEX IF NOT EXISTS ix_audit_entity_id "
        "ON audit_events (entity_type, entity_id, id DESC)",
    ),
)


def _is_postgres() -> bool:
    bind = op.get_bind()
    return bind.dialect.name == "postgresql"


def upgrade() -> None:
    if _is_postgres():
        # Trigram matching for the three watchlist search columns.
        op.execute("CREATE EXTENSION IF NOT EXISTS pg_trgm")
        for name, table, column in _TRGM_INDEXES:
            op.execute(
                f"CREATE INDEX IF NOT EXISTS {name} "
                f"ON {table} USING gin ({column} gin_trgm_ops)"
            )
    else:
        # Dialect-safe fallback: plain btree so the column is still indexed.
        for name, table, column in _TRGM_INDEXES:
            op.execute(
                f"CREATE INDEX IF NOT EXISTS {name} ON {table} ({column})"
            )

    for _name, ddl in _PLAIN_INDEXES:
        op.execute(ddl)


def downgrade() -> None:
    for name, _table, _column in _TRGM_INDEXES:
        op.execute(f"DROP INDEX IF EXISTS {name}")
    for name, _ddl in _PLAIN_INDEXES:
        op.execute(f"DROP INDEX IF EXISTS {name}")
