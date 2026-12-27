-- Early Signal (HoH v2) — Cassandra time-series feature store DDL (LLD §3.1)
-- Applied idempotently by scripts/migrate.py ONLY (zero DDL at runtime).

CREATE KEYSPACE IF NOT EXISTS predelinquency
WITH replication = {'class': 'SimpleStrategy', 'replication_factor': 1};
-- Bootstrap value only. scripts/migrate.py immediately runs an idempotent
-- ALTER KEYSPACE from CASSANDRA_REPLICATION_STRATEGY/_FACTOR/_DATACENTER, so
-- HA deployments get NetworkTopologyStrategy RF=3 without editing this file.

CREATE TABLE IF NOT EXISTS predelinquency.weekly_feature_snapshots (
    customer_id text,
    observation_week date,
    week_idx int,
    -- Static / contract snapshot
    age int,
    customer_segment text,
    geography_zone text,
    product_type text,
    account_vintage_months int,
    emi_to_income_ratio double,
    monthly_income_inr double,
    emi_amount_inr double,
    -- 34 behavioural telemetry columns (exact 1:1 match with delinquency-ews config.BEHAVIOURAL)
    salary_delay_days double,
    salary_drop_pct double,
    avg_daily_balance_inr double,
    balance_trend_pct double,
    net_cashflow_ratio double,
    savings_drawdown_pct double,
    savings_withdrawal_count int,
    utility_payment_delay_days double,
    num_bills_paid_late_last_4w int,
    discretionary_spend_inr double,
    discretionary_vs_4w_avg_pct double,
    gambling_lottery_spend_inr double,
    gambling_4w_change_pct double,
    upi_to_lending_apps_count int,
    upi_to_lending_apps_amount_inr double,
    atm_vs_4w_avg_pct double,
    auto_debit_failures int,
    credit_card_utilization_pct double,
    credit_inquiries_last_30d int,
    paying_minimum_only_flag int,
    mobile_app_logins int,
    financial_stress_queries int,
    customer_service_calls int,
    emi_due_this_week int,
    available_funds_inr double,
    emi_paid_flag int,
    emi_bounced_flag int,
    missed_emi_count_rolling int,
    balance_velocity double,
    salary_delay_delta double,
    discretionary_velocity double,
    upi_lending_delta double,
    savings_drawdown_velocity double,
    external_shock_flag int,
    shock_type text,
    ingested_at timestamp,
    PRIMARY KEY ((customer_id), observation_week)
) WITH CLUSTERING ORDER BY (observation_week DESC);

CREATE TABLE IF NOT EXISTS predelinquency.score_traces_by_customer (
    customer_id text,
    observation_week date,
    scored_at timestamp,
    model_version text,
    total_ms double,
    stages_json text,
    attention_weights_json text,
    PRIMARY KEY ((customer_id), observation_week, scored_at)
) WITH CLUSTERING ORDER BY (observation_week DESC, scored_at DESC)
  AND default_time_to_live = 7776000; -- 90 days

CREATE TABLE IF NOT EXISTS predelinquency.raw_transactions_by_customer (
    customer_id text,
    txn_timestamp timestamp,
    txn_id text,
    merchant text,
    mcc text,
    amount_inr double,
    category text,
    classification_source text,
    confidence double,
    PRIMARY KEY ((customer_id), txn_timestamp, txn_id)
) WITH CLUSTERING ORDER BY (txn_timestamp DESC, txn_id ASC)
  AND default_time_to_live = 7776000; -- 90 days
