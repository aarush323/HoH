"""Initial Early Signal OLTP schema (LLD §4.1).

Tables: users, customers, model_predictions, interventions, voice_sessions,
audit_events — plus the composite/partial indexes and CHECK constraints
required by the atomic intervention state machine.

Revision ID: 001_initial_schema
Revises: -
Create Date: 2026-01-01
"""

from __future__ import annotations

import sqlalchemy as sa
from alembic import op
from sqlalchemy.dialects.postgresql import JSONB, UUID

PG_UUID = UUID(as_uuid=True)

revision = "001_initial_schema"
down_revision = None
branch_labels = None
depends_on = None


def _create_users() -> None:
    op.create_table(
        "users",
        sa.Column("id", PG_UUID, primary_key=True, server_default=sa.text("gen_random_uuid()")),
        sa.Column("email", sa.String(255), nullable=False, unique=True),
        sa.Column("password_hash", sa.String(255), nullable=False),
        sa.Column("full_name", sa.String(255)),
        sa.Column("role", sa.String(20), nullable=False),
        sa.Column("is_active", sa.Boolean, nullable=False, server_default=sa.text("TRUE")),
        sa.Column("created_at", sa.DateTime(timezone=True), nullable=False, server_default=sa.text("now()")),
        sa.CheckConstraint("role IN ('ANALYST','APPROVER','ADMIN')", name="ck_users_role"),
    )
    op.create_index("ix_users_email", "users", ["email"], unique=True)


def _create_customers() -> None:
    op.create_table(
        "customers",
        sa.Column("customer_id", sa.String(32), primary_key=True),
        sa.Column("full_name", sa.String(255)),
        sa.Column("phone_e164", sa.String(16)),
        sa.Column("email", sa.String(255)),
        sa.Column("age", sa.Integer),
        sa.Column("customer_segment", sa.String(32)),
        sa.Column("geography_zone", sa.String(64)),
        sa.Column("product_type", sa.String(32)),
        sa.Column("account_vintage_months", sa.Integer),
        sa.Column("monthly_income_inr", sa.Numeric(14, 2)),
        sa.Column("emi_amount_inr", sa.Numeric(14, 2)),
        sa.Column("loan_amount_inr", sa.Numeric(14, 2)),
        sa.Column("emi_to_income_ratio", sa.Double),
        # --- real compliance hard-stop flags (PolicyEngine reads these) ---
        sa.Column("fraud_flag", sa.Boolean, nullable=False, server_default=sa.text("FALSE")),
        sa.Column("legal_npa_flag", sa.Boolean, nullable=False, server_default=sa.text("FALSE")),
        sa.Column("existing_restructuring", sa.Boolean, nullable=False, server_default=sa.text("FALSE")),
        sa.Column("kyc_lapsed", sa.Boolean, nullable=False, server_default=sa.text("FALSE")),
        # --- denormalized latest risk (avoids correlated subqueries) ---
        sa.Column("latest_week", sa.Date),
        sa.Column("latest_risk_score", sa.Double),
        sa.Column("latest_risk_tier", sa.String(16)),
        sa.Column("latest_shock_type", sa.String(64)),
        sa.Column("updated_at", sa.DateTime(timezone=True), nullable=False, server_default=sa.text("now()")),
    )
    op.create_index("ix_customers_tier_score", "customers", ["latest_risk_tier", "latest_risk_score"])
    op.create_index("ix_customers_shock_type", "customers", ["latest_shock_type"])
    op.create_index("ix_customers_geography_zone", "customers", ["geography_zone"])


def _create_model_predictions() -> None:
    op.create_table(
        "model_predictions",
        sa.Column("id", sa.BigInteger, primary_key=True, autoincrement=True),
        sa.Column("customer_id", sa.String(32),
                  sa.ForeignKey("customers.customer_id", ondelete="CASCADE"), nullable=False),
        sa.Column("observation_week", sa.Date, nullable=False),
        sa.Column("week_idx", sa.Integer),
        sa.Column("model_version", sa.String(64), nullable=False),
        sa.Column("risk_score", sa.Double, nullable=False),
        sa.Column("risk_tier", sa.String(16), nullable=False),
        sa.Column("lgb_prob", sa.Double),
        sa.Column("gru_prob", sa.Double),
        sa.Column("meta_raw_prob", sa.Double),
        sa.Column("fired_rules", JSONB),
        sa.Column("top_factors", JSONB),
        sa.Column("attention_weights", JSONB),
        sa.Column("predicted_at", sa.DateTime(timezone=True), nullable=False, server_default=sa.text("now()")),
        sa.UniqueConstraint("customer_id", "observation_week", "model_version",
                            name="uq_predictions_customer_week_version"),
        sa.CheckConstraint("risk_tier IN ('High','Medium','Low')", name="ck_predictions_tier"),
    )
    op.create_index("ix_predictions_customer_week", "model_predictions",
                    ["customer_id", sa.text("observation_week DESC"), sa.text("predicted_at DESC")])
    op.create_index("ix_predictions_tier_time", "model_predictions",
                    ["risk_tier", sa.text("predicted_at DESC")])


def _create_interventions() -> None:
    op.create_table(
        "interventions",
        sa.Column("id", sa.BigInteger, primary_key=True, autoincrement=True),
        sa.Column("customer_id", sa.String(32),
                  sa.ForeignKey("customers.customer_id", ondelete="CASCADE"), nullable=False),
        sa.Column("observation_week", sa.Date, nullable=False),
        sa.Column("prediction_id", sa.BigInteger,
                  sa.ForeignKey("model_predictions.id", ondelete="SET NULL")),
        sa.Column("graph_thread_id", sa.String(128)),
        sa.Column("status", sa.String(24), nullable=False, server_default=sa.text("'PENDING_APPROVAL'")),
        sa.Column("stress_type", sa.String(32)),
        sa.Column("severity", sa.String(16)),
        sa.Column("stress_narrative", sa.Text),
        sa.Column("recommended_method", sa.String(32)),
        sa.Column("eligible_methods", JSONB),
        sa.Column("channel", sa.String(16)),
        sa.Column("outreach_message", sa.Text),
        sa.Column("message_tone", sa.String(32)),
        sa.Column("counterfactual_risk_before", sa.Double),
        sa.Column("counterfactual_risk_after", sa.Double),
        sa.Column("counterfactual_summary", sa.Text),
        sa.Column("hard_stop_reason", sa.Text),
        sa.Column("idempotency_key", sa.String(128), unique=True),
        sa.Column("provider_message_id", sa.String(128)),
        sa.Column("last_error", sa.Text),
        sa.Column("approved_by", PG_UUID, sa.ForeignKey("users.id")),
        sa.Column("approved_at", sa.DateTime(timezone=True)),
        sa.Column("rejected_by", PG_UUID, sa.ForeignKey("users.id")),
        sa.Column("rejected_at", sa.DateTime(timezone=True)),
        sa.Column("rejection_reason", sa.Text),
        sa.Column("executed_at", sa.DateTime(timezone=True)),
        sa.Column("created_at", sa.DateTime(timezone=True), nullable=False, server_default=sa.text("now()")),
        sa.Column("updated_at", sa.DateTime(timezone=True), nullable=False, server_default=sa.text("now()")),
        # ONE case per customer per week: the upsert guard (repos/interventions.py)
        # only ever refreshes rows whose status is still PENDING_APPROVAL, so
        # re-scoring NEVER resurrects APPROVED/EXECUTED/REJECTED cases.
        sa.UniqueConstraint("customer_id", "observation_week", name="uq_interventions_customer_week"),
        sa.CheckConstraint(
            "status IN ('PENDING_APPROVAL','APPROVED','IN_PROGRESS','EXECUTED',"
            "'FAILED','REJECTED','HARD_STOPPED')",
            name="ck_interventions_status",
        ),
    )
    op.create_index("ix_interventions_status_created", "interventions",
                    ["status", sa.text("created_at DESC")])
    op.create_index("ix_interventions_customer", "interventions", ["customer_id"])
    op.create_index("ix_interventions_graph_thread", "interventions", ["graph_thread_id"])
    op.create_index("ix_interventions_channel", "interventions", ["channel"])


def _create_voice_sessions() -> None:
    op.create_table(
        "voice_sessions",
        sa.Column("session_id", PG_UUID, primary_key=True, server_default=sa.text("gen_random_uuid()")),
        sa.Column("intervention_id", sa.BigInteger, sa.ForeignKey("interventions.id", ondelete="CASCADE")),
        sa.Column("customer_id", sa.String(32),
                  sa.ForeignKey("customers.customer_id", ondelete="CASCADE"), nullable=False),
        sa.Column("status", sa.String(24), nullable=False, server_default=sa.text("'ACTIVE'")),
        sa.Column("outcome", sa.String(32)),
        sa.Column("escalate", sa.Boolean, nullable=False, server_default=sa.text("FALSE")),
        sa.Column("turns_taken", sa.Integer, nullable=False, server_default=sa.text("0")),
        sa.Column("duration_sec", sa.Double),
        sa.Column("avg_asr_ms", sa.Double),
        sa.Column("avg_llm_ms", sa.Double),
        sa.Column("avg_tts_ms", sa.Double),
        sa.Column("transcript", JSONB),
        sa.Column("started_at", sa.DateTime(timezone=True), nullable=False, server_default=sa.text("now()")),
        sa.Column("ended_at", sa.DateTime(timezone=True)),
        sa.CheckConstraint("status IN ('ACTIVE','COMPLETED','FAILED','CANCELLED')",
                           name="ck_voice_sessions_status"),
    )
    op.create_index("ix_voice_sessions_customer", "voice_sessions", ["customer_id"])
    op.create_index("ix_voice_sessions_intervention", "voice_sessions", ["intervention_id"])


def _create_audit_events() -> None:
    op.create_table(
        "audit_events",
        sa.Column("id", sa.BigInteger, primary_key=True, autoincrement=True),
        sa.Column("correlation_id", PG_UUID),
        sa.Column("entity_type", sa.String(64), nullable=False),
        sa.Column("entity_id", sa.String(128), nullable=False),
        sa.Column("action", sa.String(64), nullable=False),
        sa.Column("actor_id", PG_UUID, sa.ForeignKey("users.id")),
        sa.Column("actor_role", sa.String(20)),
        sa.Column("payload", JSONB),
        sa.Column("created_at", sa.DateTime(timezone=True), nullable=False, server_default=sa.text("now()")),
    )
    op.create_index("ix_audit_events_entity", "audit_events", ["entity_type", "entity_id"])
    op.create_index("ix_audit_events_created", "audit_events", [sa.text("created_at DESC")])
    op.create_index("ix_audit_events_actor", "audit_events", ["actor_id"])


def upgrade() -> None:
    # gen_random_uuid() is built-in on PG16; pgcrypto keeps it explicit.
    op.execute('CREATE EXTENSION IF NOT EXISTS "pgcrypto"')
    _create_users()
    _create_customers()
    _create_model_predictions()
    _create_interventions()
    _create_voice_sessions()
    _create_audit_events()


def downgrade() -> None:
    op.drop_table("audit_events")
    op.drop_table("voice_sessions")
    op.drop_table("interventions")
    op.drop_table("model_predictions")
    op.drop_table("customers")
    op.drop_table("users")
