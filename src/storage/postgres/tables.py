"""SQLAlchemy Core table definitions — mirror of migrations/versions/001_initial_schema.py.

Alembic owns the DDL; these Core tables are for typed queries in the repos.
They intentionally match LLD §4.1 exactly (names, types, constraints).
"""

from __future__ import annotations

from sqlalchemy import (
    BigInteger,
    Boolean,
    CheckConstraint,
    Column,
    Date,
    DateTime,
    Double,
    ForeignKey,
    Integer,
    MetaData,
    Numeric,
    String,
    Table,
    Text,
    UniqueConstraint,
)
from sqlalchemy.dialects.postgresql import JSONB, UUID

metadata = MetaData()

users = Table(
    "users",
    metadata,
    Column("id", UUID(as_uuid=True), primary_key=True),
    Column("email", String(255), nullable=False, unique=True),
    Column("password_hash", String(255), nullable=False),
    Column("full_name", String(255)),
    Column("role", String(20), nullable=False),
    Column("is_active", Boolean, nullable=False),
    Column("created_at", DateTime(timezone=True), nullable=False),
)

customers = Table(
    "customers",
    metadata,
    Column("customer_id", String(32), primary_key=True),
    Column("full_name", String(255)),
    Column("phone_e164", String(16)),
    Column("email", String(255)),
    Column("age", Integer),
    Column("customer_segment", String(32)),
    Column("geography_zone", String(64)),
    Column("product_type", String(32)),
    Column("account_vintage_months", Integer),
    Column("monthly_income_inr", Numeric(14, 2)),
    Column("emi_amount_inr", Numeric(14, 2)),
    Column("loan_amount_inr", Numeric(14, 2)),
    Column("emi_to_income_ratio", Double),
    Column("fraud_flag", Boolean, nullable=False),
    Column("legal_npa_flag", Boolean, nullable=False),
    Column("existing_restructuring", Boolean, nullable=False),
    Column("kyc_lapsed", Boolean, nullable=False),
    Column("latest_week", Date),
    Column("latest_risk_score", Double),
    Column("latest_risk_tier", String(16)),
    Column("latest_shock_type", String(64)),
    Column("updated_at", DateTime(timezone=True), nullable=False),
)

model_predictions = Table(
    "model_predictions",
    metadata,
    Column("id", BigInteger, primary_key=True, autoincrement=True),
    Column("customer_id", String(32), ForeignKey("customers.customer_id", ondelete="CASCADE"), nullable=False),
    Column("observation_week", Date, nullable=False),
    Column("week_idx", Integer),
    Column("model_version", String(64), nullable=False),
    Column("risk_score", Double, nullable=False),
    Column("risk_tier", String(16), nullable=False),
    Column("lgb_prob", Double),
    Column("gru_prob", Double),
    Column("meta_raw_prob", Double),
    Column("fired_rules", JSONB),
    Column("top_factors", JSONB),
    Column("attention_weights", JSONB),
    Column("predicted_at", DateTime(timezone=True), nullable=False),
)

interventions = Table(
    "interventions",
    metadata,
    Column("id", BigInteger, primary_key=True, autoincrement=True),
    Column("customer_id", String(32), ForeignKey("customers.customer_id", ondelete="CASCADE"), nullable=False),
    Column("observation_week", Date, nullable=False),
    Column("prediction_id", BigInteger, ForeignKey("model_predictions.id", ondelete="SET NULL")),
    Column("graph_thread_id", String(128)),
    Column("status", String(24), nullable=False),
    Column("stress_type", String(32)),
    Column("severity", String(16)),
    Column("stress_narrative", Text),
    Column("recommended_method", String(32)),
    Column("eligible_methods", JSONB),
    Column("channel", String(16)),
    Column("outreach_message", Text),
    Column("message_tone", String(32)),
    Column("counterfactual_risk_before", Double),
    Column("counterfactual_risk_after", Double),
    Column("counterfactual_summary", Text),
    Column("hard_stop_reason", Text),
    Column("idempotency_key", String(128), unique=True),
    Column("provider_message_id", String(128)),
    Column("last_error", Text),
    Column("approved_by", UUID(as_uuid=True), ForeignKey("users.id")),
    Column("approved_at", DateTime(timezone=True)),
    Column("rejected_by", UUID(as_uuid=True), ForeignKey("users.id")),
    Column("rejected_at", DateTime(timezone=True)),
    Column("rejection_reason", Text),
    Column("executed_at", DateTime(timezone=True)),
    Column("created_at", DateTime(timezone=True), nullable=False),
    Column("updated_at", DateTime(timezone=True), nullable=False),
    UniqueConstraint("customer_id", "observation_week", name="uq_interventions_customer_week"),
)

voice_sessions = Table(
    "voice_sessions",
    metadata,
    Column("session_id", UUID(as_uuid=True), primary_key=True),
    Column("intervention_id", BigInteger, ForeignKey("interventions.id", ondelete="CASCADE")),
    Column("customer_id", String(32), ForeignKey("customers.customer_id", ondelete="CASCADE"), nullable=False),
    Column("status", String(24), nullable=False),
    Column("outcome", String(32)),
    Column("escalate", Boolean, nullable=False),
    Column("turns_taken", Integer, nullable=False),
    Column("max_turns", Integer, nullable=False),
    Column("duration_sec", Double),
    Column("avg_asr_ms", Double),
    Column("avg_llm_ms", Double),
    Column("avg_tts_ms", Double),
    Column("transcript", JSONB),
    Column("started_at", DateTime(timezone=True), nullable=False),
    Column("ended_at", DateTime(timezone=True)),
)

audit_events = Table(
    "audit_events",
    metadata,
    Column("id", BigInteger, primary_key=True, autoincrement=True),
    Column("correlation_id", UUID(as_uuid=True)),
    Column("entity_type", String(64), nullable=False),
    Column("entity_id", String(128), nullable=False),
    Column("action", String(64), nullable=False),
    Column("actor_id", UUID(as_uuid=True), ForeignKey("users.id")),
    Column("actor_role", String(20)),
    Column("payload", JSONB),
    Column("created_at", DateTime(timezone=True), nullable=False),
)


# NOTE: server_default values are owned by the Alembic migration; the Core
# definitions above omit them (`server_default=...` placeholders are only for
# readability and are never executed). All INSERTs in repos provide values
# explicitly or rely on DB defaults created by the migration.
