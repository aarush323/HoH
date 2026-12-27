# Early Signal (HoH v2) — Enterprise Low-Level Design (LLD)

> **Purpose:** Exact module layout, database schemas (PostgreSQL + Cassandra), Kafka event envelopes, ML transplant contracts, LangGraph state/tools/interrupt contracts, WebSocket voice protocol, REST API spec, and React UI/UX component architecture. Every DeepSeek swarm worker implements strictly against the contracts defined in this document.

---

## 1. Repository Structure & Deep-Module Boundaries

The tree below is the final migrated layout. It is the target for parallel agents: each module owns one responsibility and exposes a narrow contract; `docs/governance/ARCHITECTURE_BASELINE.md` and `tests/unit/test_architecture.py` enforce layer direction and anti-regression rules.

### Canonical Directory Tree
```text
HoH/
├── docker-compose.yml                 # KRaft Kafka, Cassandra 4.1, Postgres 16, Redis 7.2 (AOF/noeviction), migrator, api, 3 workers, frontend; loopback-only internal ports; resource limits + log rotation; no fixed container_name
├── Dockerfile.backend                 # Multi-stage deps->runtime, non-root appuser, no compilers in runtime, no CSV baked in
├── Dockerfile.frontend                # Multi-stage Node 22 build -> nginx-unprivileged:1.27-alpine (UID/GID 101, internal port 8080)
├── nginx/
│   ├── default.conf                   # Static SPA + /api (SSE buffering off, keepalive) + /ws upgrade + /metrics 404; listens on 8080
│   └── security-headers.inc           # Shared CSP/security headers included by locations that set add_header
├── pyproject.toml / requirements.txt  # Pinned versions (incl. optional twilio, langgraph-checkpoint-postgres, silero-vad)
├── .env.example                       # Complete documented env vars (zero hardcoded secrets)
├── scripts/
│   ├── train_ews.py                   # Ported from delinquency-ews: reproducible train/eval/calibration/figures
│   ├── migrate.py                     # One-shot entrypoint: Alembic PG + Cassandra CQL + Kafka KRaft topics + seed RBAC users
│   └── replay_producer.py             # Configurable Kafka replay producer (env broker, atomic SADD dedup, rate control)
├── artifacts/                         # Versioned EWS bundle (bundle.joblib, lgb_model.txt, seq_model.pt)
├── reports/
│   └── metrics.json                   # Holdout AUC-ROC, AUC-PR, Brier, ECE, reliability bins, ablations
├── src/
│   ├── core/
│   │   ├── config.py                  # Sole Pydantic Settings/env reader (PG, Cassandra, Kafka, Redis, JWT, LLM, CORS, DEMO_MODE, hardening knobs)
│   │   ├── resilience.py              # Shared thread-safe circuit breaker, bounded backoff, retryable-status helper
│   │   ├── logging.py                 # structlog JSON + correlation_id contextvar
│   │   ├── metrics.py                 # Prometheus counters/histograms (circuit breakers, workflow nodes, inference serving)
│   │   ├── passwords.py               # Canonical PBKDF2-SHA256 hashing + legacy bcrypt/passlib/argon2 verification
│   │   └── utils.py                   # Pure shared coercers/json/time helpers used by adapters and tests
│   ├── domain/
│   │   ├── enums.py                   # RiskTier, Channel, InterventionStatus, StressType, InterventionMethod, Role
│   │   ├── schemas.py                 # Canonical 46-col TelemetryRecord, ScoreResult, Attribution, CaseBrief, VoiceSummary
│   │   ├── events.py                  # Kafka envelopes: TelemetryEvent, RiskScoredEvent, InterventionEvent, DLQEnvelope
│   │   └── policy.py                  # Deterministic PolicyEngine (compliance hard-stops, eligibility, ranking, channel routing)
│   ├── storage/
│   │   ├── postgres/
│   │   │   ├── engine.py              # Async SQLAlchemy pool + sync tooling/migration pool (pool_pre_ping, pool_recycle, timeouts)
│   │   │   ├── tables.py              # SQLAlchemy Core table metadata for repos
│   │   │   ├── migrations/            # Alembic env + 001_initial_schema.py, 002_voice_session_max_turns.py
│   │   │   └── repos/
│   │   │       ├── users.py           # RBAC users using canonical core password helpers (offloaded)
│   │   │       ├── customers.py       # Customers + compliance flags + window-total paginated watchlist
│   │   │       ├── predictions.py     # Model predictions + SHAP explanations (upsert by customer_id, observation_week)
│   │   │       ├── interventions.py   # Unified atomic state machine + audit_events
│   │   │       ├── voice.py           # Voice sessions + turn metrics + transcripts
│   │   │       └── dashboard.py       # Shared metric SQL fragments + one-statement full_snapshot (zero fake constants)
│   │   ├── cassandra/
│   │   │   ├── migrations/001_init.cql # DESC-clustered time-series schema
│   │   │   └── store.py               # Process-wide singleton session + prepared statements; atomic connect/prepare cleanup (zero DDL at runtime)
│   │   └── redis/
│   │       └── client.py              # Async redis client (Pub/Sub SSE, versioned cache, atomic SADD/locks, socket timeouts)
│   ├── ml/
│   │   ├── ews/                       # Transplanted from prathameshk421/delinquency-ews/src/ews/
│   │   │   ├── _compat.py             # Unpickling aliases for reference-repo bundle artifacts
│   │   │   ├── config.py
│   │   │   ├── data.py
│   │   │   ├── features.py
│   │   │   ├── tabular.py
│   │   │   ├── sequence.py
│   │   │   ├── stacking.py
│   │   │   ├── prefilter.py
│   │   │   ├── explain.py
│   │   │   ├── metrics.py
│   │   │   └── inference.py
│   │   ├── service.py                 # ScorerService: CassandraHistoryAdapter + What-If + startup assertions + bounded/metrics-instrumented inference
│   │   └── txn_intelligence/
│   │       ├── classifier.py          # Fixed keywords (longest-match), LRU/Redis cache, batched async LLM
│   │       ├── aggregator.py          # Fixed weekly-average velocity math -> canonical EWS behavioral feature keys
│   │       ├── profiles.py            # Loads sample_profiles.json fixtures
│   │       └── sample_profiles.json   # Extracted fixture data (no 524-line Python literal)
│   ├── agentic/
│   │   ├── llm_gateway.py             # Structured output (Pydantic), retries, timeouts, per-provider circuit breaker, Groq -> Cerebras -> Template fallback
│   │   ├── tools.py                   # Stateless read-only tools: get_customer_history, get_score_explanation, simulate_relief_what_if
│   │   ├── state.py                   # Typed CaseState (consistent snake_case)
│   │   ├── graph.py                   # LangGraph + AsyncPostgresSaver checkpointer + native interrupt() HITL resume + run deadline/node metrics
│   │   └── executors/
│   │       ├── base.py                # ChannelExecutor protocol + idempotency key
│   │       ├── whatsapp.py            # Twilio WhatsApp adapter (timeout, bounded retries, circuit breaker, delivery SID persistence)
│   │       └── email.py               # SMTP/Resend adapter (timeout, bounded retries, Idempotency-Key, circuit breaker) or explicit SIMULATED status
│   ├── voice/
│   │   ├── protocol.py                # Pydantic WebSocket client/server frame schemas
│   │   ├── vad.py                     # Silero/WebRTC VAD with adaptive noise floor + max-silence timeout
│   │   ├── asr.py                     # In-memory BytesIO Groq whisper-large-v3-turbo + fixed quality_check + shared breaker
│   │   ├── tts.py                     # Sentence-chunked streaming TTS (Edge-TTS / Cartesia / Deepgram)
│   │   ├── state_machine.py           # Unified dialogue stages, full (agent+user) history, fixed escalate/turn count
│   │   ├── guardrails.py              # Injection isolation, allowlisted facts, single-regen on violation
│   │   ├── session.py                 # Per-call VoiceSession (zero globals, barge-in cancellation, latency telemetry)
│   │   └── twilio_adapter.py          # Clean TwilioMediaStreamsAdapter sharing VoiceSession
│   ├── streaming/
│   │   ├── kafka_base.py              # Idempotent producer, manual-commit consumer base, retry/DLQ, poll-failure backoff + reconnect, health/ready server
│   │   ├── ports.py                   # Narrow dependency protocols + contract normalisation for workers
│   │   ├── wiring.py                  # Production adapters/composition root (no reflection probing)
│   │   ├── scoring_worker.py          # telemetry.weekly.raw -> Cassandra + EWS + PG -> risk.scored + Redis PubSub
│   │   ├── agent_worker.py            # risk.scored -> PolicyEngine + LangGraph interrupt() -> interventions.events
│   │   └── dispatch_worker.py         # interventions.events (APPROVED) -> ChannelExecutor -> PG + Redis PubSub
│   └── api/
│       ├── main.py                    # FastAPI app + Lifespan + CORS + Prometheus + error handlers
│       ├── auth.py                    # JWT HS256/RS256 + RBAC dependency (require_role(Role.APPROVER))
│       ├── deps.py                    # Explicit DI resolution (app.state -> adapters -> canonical providers -> 503)
│       ├── adapters.py                # Async repo/scorer/Cassandra adapters with owned session boundaries
│       ├── scoring.py                 # Canonical EWS/Cassandra collaborator adapters + offload helpers
│       ├── errors.py                  # Stable error envelope + HTTP exception mapping
│       ├── events.py                  # Canonical domain event builders for API emissions
│       ├── rate_limit.py              # Redis atomic window + strictly bounded local fallback
│       ├── replay.py                  # Kafka replay control plane (single active replay task)
│       ├── schemas.py                 # API request/response Pydantic contracts
│       ├── sse.py                     # Async Redis Pub/Sub SSE hub (bounded clients, heartbeat, 0 DB queries per tick)
│       └── routes/
│           ├── health.py              # /api/health, /api/ready, /metrics
│           ├── auth.py                # /api/auth/login, /api/auth/refresh, /api/auth/me
│           ├── ingest.py              # /api/ingest, /api/stream/replay, /api/stream (SSE)
│           ├── dashboard.py           # /api/dashboard/stats, /shocks, /trends, /models/report
│           ├── customers.py           # /api/customers, /api/customers/{id}, /journey, /score/what-if, /transactions/analyze
│           ├── approvals.py           # /api/approvals, /approve (resumes LangGraph), /reject, /retry, /audit
│           └── voice.py               # POST /api/voice/sessions, POST /end, WS /ws/voice/{session_id}
├── frontend/
│   ├── src/
│   │   ├── api/                       # Typed fetch client, endpoints, React Query hooks; canonical normalize.ts + domain.ts
│   │   ├── auth/                      # AuthContext + RBAC route guard + Login modal/page
│   │   ├── realtime/                  # LiveStreamContext (split status/events) + useVoiceSocket + canonical voiceToken.ts
│   │   ├── styles/tokens.css          # Enterprise fintech light/dark tokens, tabular-nums, reduced-motion
│   │   ├── components/                # AppShell, TopNav, MobileDrawer, RiskBadge, ShapWaterfall, AttentionHeatmap, ConfirmDialog
│   │   └── pages/
│   │       ├── LiveOps.tsx            # / — Live Kafka->EWS->Agent stream + 11-stage trace + real shock alerts
│   │       ├── Watchlist.tsx          # /watchlist — Real KPIs + paginated/sortable risk table + geo/shock filters
│   │       ├── Customer360.tsx        # /customers/:id — Risk & Explainability | What-If | Agentic Case & Journey | Txn Intel
│   │       ├── Approvals.tsx          # /approvals — HITL Queue (all statuses) + editable copy + Outreach Audit tab
│   │       ├── VoiceStudio.tsx        # /voice/:sessionId — Browser mic/AudioWorklet + waveform + barge-in + text fallback
│   │       └── ModelReport.tsx        # /models — ROC/PR, Reliability/ECE, AUC-by-week, Prefilter vs Cascade ablations
└── tests/
    ├── support.py                     # Canonical test settings/app/worker composition fixtures
    ├── unit/                          # Architecture guards, policy, EWS alignment, txn_intelligence, voice, hardening, query latency
    └── integration/                   # API contracts, atomic approval race, Kafka DLQ, LangGraph interrupt/resume, WS voice
```

### Deep-Module Ownership & Enforceable Invariants
| Boundary | Owns | Stable contract / invariant |
|---|---|---|
| `src/core` | Configuration, structured logging, Prometheus metrics, pure shared utilities | Sole env reader; logging/metrics correlation path; no domain/storage dependencies |
| `src/domain` | Enums, schemas, Kafka events, deterministic `PolicyEngine` | Pure Python; canonical vocabulary and hard-stop policy |
| `src/storage` | Repos, query shapes, pool/session ownership, Cassandra/Redis clients | Repos accept injected sessions; dashboard snapshot is one statement; watchlist uses window total |
| `src/ml` | EWS artifact loading/scoring, explanations, What-If, txn intelligence | `ScorerService` is authoritative; fast serving paths stay parity-tested with batch scoring |
| `src/agentic` | LangGraph state/tools, LLM gateway, channel executors | Deterministic policy precedes bounded LLM reasoning; durable HITL checkpoints |
| `src/streaming` | Kafka base, narrow ports, production wiring/adapters, worker entrypoints | Workers depend on ports; wiring is the only composition root; no worker<->wiring cycle |
| `src/voice` | Per-call session, protocol, VAD/ASR/TTS, guardrails | Per-connection state only; browser-native audio; no global mutable session state |
| `src/api` | Composition/lifespan, auth/rate limit/SSE, adapters/DI, thin route handlers | Routes call explicit deps; adapters own sessions; failures fail closed with stable envelope |
| `frontend/src` | Canonical API helpers/domain labels, auth, split stream context, voice socket, views | Single title/color/method/token sources; no duplicate normalizers or per-page token keys |
| `tests` | Canonical fixtures (`support.py`), contract/latency/hardening tests, AST architecture guards | New modules consume canonical fixtures; architecture rules fail CI on regression |

### Deleted Legacy Trees (Architecture-Guarded)
The legacy prototype trees below have been removed and are forbidden by `tests/unit/test_architecture.py`:
- `temp_user_audio.wav`
- `pipeline/postgre_schema.sql`, `pipeline/cassandra_schema.cql`, `pipeline/consumer.py`, `pipeline/producer.py`
- `db/queries.py`, `db/postgres.py`, `db/cassandra_component.py`, `db/redis_client.py`
- `app/api.py`, `app/main.py`, `app/ml_engine.py`, `app/executor.py`, `app/llm.py`
- `graph/nodes.py`, `graph/state.py`, `graph/channel_dispatch.py`, `graph/__init__.py`
- `voice_agent/` (old `sounddevice`/`pygame` package)
- `txn_intelligence/engine.py`
- `frontend/src/pages/` legacy 12 pages & `frontend/src/components/PipelineBox.tsx`

---

## 2. Shared Domain Contracts (`src/domain/`)

### 2.1 Canonical Enums (`src/domain/enums.py`)
```python
class RiskTier(str, Enum):
    HIGH = "High"
    MEDIUM = "Medium"
    LOW = "Low"

class Channel(str, Enum):
    VOICE = "voice"
    WHATSAPP = "whatsapp"
    EMAIL = "email"
    NONE = "none"

class InterventionStatus(str, Enum):
    PENDING_APPROVAL = "PENDING_APPROVAL"
    APPROVED = "APPROVED"
    IN_PROGRESS = "IN_PROGRESS"
    EXECUTED = "EXECUTED"
    FAILED = "FAILED"
    REJECTED = "REJECTED"
    HARD_STOPPED = "HARD_STOPPED"

class StressType(str, Enum):
    INCOME_SHOCK = "income_shock"
    OVERSPENDING = "overspending"
    STRUCTURAL = "structural"
    DEBT_OVERLOAD = "debt_overload"

class InterventionMethod(str, Enum):
    PAYMENT_HOLIDAY = "payment_holiday"
    RESTRUCTURING = "restructuring"
    FINANCIAL_COUNSELING = "financial_counseling"
    RM_CALL = "rm_call"
    MONITOR_ONLY = "monitor_only"

class Role(str, Enum):
    ANALYST = "ANALYST"
    APPROVER = "APPROVER"
    ADMIN = "ADMIN"
```

### 2.2 Kafka Event Envelopes (`src/domain/events.py`)
All Kafka messages are UTF-8 JSON with headers `correlation_id`, `schema_version`, `event_type`, and partition key `customer_id.encode()`.

| Topic | Partition Key | Schema (`Pydantic v2`) | Retention / Partitions |
|---|---|---|---|
| `telemetry.weekly.raw` | `customer_id` | `TelemetryEvent(event_id, correlation_id, ingested_at, record: TelemetryRecord46)` | 6 partitions, 7d retention |
| `risk.scored` | `customer_id` | `RiskScoredEvent(event_id, correlation_id, scored_at, prediction_id, customer_id, observation_week, week_idx, risk_score, risk_tier, lgb_prob, gru_prob, model_version, top_factors, fired_rules)` | 6 partitions, 7d retention |
| `interventions.events` | `customer_id` | `InterventionEvent(event_id, correlation_id, occurred_at, intervention_id, customer_id, observation_week, status, channel, method, actor_id, idempotency_key)` | 6 partitions, 30d retention |
| `predelinquency.dlq` | `customer_id` | `DLQEnvelope(event_id, correlation_id, failed_at, source_topic, partition, offset, retry_count, error_type, error_message, raw_payload)` | 3 partitions, 30d retention |

---

## 3. Cassandra Time-Series Feature Store LLD (`src/storage/cassandra/`)

### 3.1 Migration DDL (`migrations/001_init.cql`)
- **Critical Fix:** `CLUSTERING ORDER BY (observation_week DESC)` so `SELECT ... WHERE customer_id = ? LIMIT 12` executes an **O(1) single-partition seek** returning the **12 most recent weeks**, never the oldest!
- **Type Parity:** All floating columns use `double` (100% compatible with Python `float`, no `DECIMAL` serialization mismatch).

```cql
CREATE KEYSPACE IF NOT EXISTS predelinquency
WITH replication = {'class': 'SimpleStrategy', 'replication_factor': 1};
-- Production override via env/Helm: NetworkTopologyStrategy, RF=3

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
) WITH CLUSTERING ORDER BY (txn_timestamp DESC, txn_id ASC);
```

### 3.2 `CassandraStore` Singleton (`src/storage/cassandra/store.py`)
- Initialized **once** in process lifespan (`Cluster(contact_points, port=settings.cassandra_port, load_balancing_policy=DCAwareRoundRobinPolicy())`).
- **Zero DDL at runtime** (migrations only run in `scripts/migrate.py`).
- All queries use **prepared statements** (`session.prepare(...)`) with bound parameters — **zero f-string CQL**.
- `fetch_latest_window(customer_id: str, up_to_week: date | None = None, limit: int = 12) -> pd.DataFrame`:
  - Uses `WHERE customer_id = ? AND observation_week <= ? LIMIT ?` (causal: strictly `<= target_week`!) and reverses the resulting rows into chronological `ASC` order before handing to `ews.features`.

---

## 4. PostgreSQL OLTP Schema & Atomic State Machine (`src/storage/postgres/`)

### 4.1 Core Tables (`migrations/versions/001_initial_schema.py`)
- **`users`**: `id UUID PK`, `email UNIQUE`, `password_hash`, `full_name`, `role VARCHAR(20) CHECK (role IN ('ANALYST','APPROVER','ADMIN'))`, `is_active BOOL`, `created_at TIMESTAMPTZ`.
- **`customers`**: `customer_id VARCHAR(32) PK`, `full_name`, `phone_e164`, `email`, `age`, `customer_segment`, `geography_zone`, `product_type`, `account_vintage_months`, `monthly_income_inr NUMERIC(14,2)`, `emi_amount_inr NUMERIC(14,2)`, `loan_amount_inr NUMERIC(14,2)`, `emi_to_income_ratio DOUBLE PRECISION`, **real compliance columns** (`fraud_flag BOOL NOT NULL DEFAULT FALSE`, `legal_npa_flag BOOL NOT NULL DEFAULT FALSE`, `existing_restructuring BOOL NOT NULL DEFAULT FALSE`, `kyc_lapsed BOOL NOT NULL DEFAULT FALSE`), `latest_week DATE`, `latest_risk_score DOUBLE PRECISION`, `latest_risk_tier VARCHAR(16)`, `latest_shock_type VARCHAR(64)`, `updated_at TIMESTAMPTZ`.
  - *Denormalized latest-risk columns* updated atomically inside the `scoring_worker` transaction eliminate expensive correlated subqueries on Watchlist/Dashboard reads!
- **`model_predictions`**: `id BIGSERIAL PK`, `customer_id FK`, `observation_week DATE`, `week_idx INT`, `model_version VARCHAR(64)`, `risk_score DOUBLE PRECISION`, `risk_tier VARCHAR(16)`, `lgb_prob DOUBLE PRECISION`, `gru_prob DOUBLE PRECISION`, `meta_raw_prob DOUBLE PRECISION`, `fired_rules JSONB`, `top_factors JSONB`, `attention_weights JSONB`, `predicted_at TIMESTAMPTZ`.
  - `UNIQUE (customer_id, observation_week, model_version)` → idempotent `ON CONFLICT DO UPDATE`.
  - Index: `(customer_id, observation_week DESC, predicted_at DESC)` and `(risk_tier, predicted_at DESC)`.
- **`interventions`** *(Unified single table — replaces split `interventions` + `pending_interventions`)*:
  - `id BIGSERIAL PK`, `customer_id FK`, `observation_week DATE`, `prediction_id BIGINT FK`, `graph_thread_id VARCHAR(128)`, `status VARCHAR(24) CHECK (...)`, `stress_type VARCHAR(32)`, `severity VARCHAR(16)`, `stress_narrative TEXT`, `recommended_method VARCHAR(32)`, `eligible_methods JSONB`, `channel VARCHAR(16)`, `outreach_message TEXT`, `message_tone VARCHAR(32)`, `counterfactual_risk_before DOUBLE PRECISION`, `counterfactual_risk_after DOUBLE PRECISION`, `counterfactual_summary TEXT`, `hard_stop_reason TEXT`, `idempotency_key VARCHAR(128) UNIQUE`, `provider_message_id VARCHAR(128)`, `last_error TEXT`, `approved_by UUID FK users(id)`, `approved_at TIMESTAMPTZ`, `rejected_by UUID FK users(id)`, `rejected_at TIMESTAMPTZ`, `rejection_reason TEXT`, `executed_at TIMESTAMPTZ`, `created_at TIMESTAMPTZ`, `updated_at TIMESTAMPTZ`.
  - `UNIQUE (customer_id, observation_week)`: Upsert guard **`WHERE interventions.status IN ('PENDING_APPROVAL')`** so re-scoring NEVER resurrects `APPROVED`, `IN_PROGRESS`, `EXECUTED`, or `REJECTED` cases!
- **`voice_sessions`**: `session_id UUID PK`, `intervention_id BIGINT FK`, `customer_id FK`, `status VARCHAR(24)` (`ACTIVE`, `COMPLETED`, `FAILED`, `CANCELLED`), `outcome VARCHAR(32)`, `escalate BOOL`, `turns_taken INT`, `max_turns INT NOT NULL DEFAULT 6` (CHECK 1..20, persisted from `POST /api/voice/sessions`), `duration_sec DOUBLE PRECISION`, `avg_asr_ms DOUBLE PRECISION`, `avg_llm_ms DOUBLE PRECISION`, `avg_tts_ms DOUBLE PRECISION`, `transcript JSONB`, `started_at TIMESTAMPTZ`, `ended_at TIMESTAMPTZ`.
- **`audit_events`**: Append-only immutable audit log (`id BIGSERIAL PK`, `correlation_id UUID`, `entity_type`, `entity_id`, `action`, `actor_id UUID`, `actor_role`, `payload JSONB`, `created_at TIMESTAMPTZ`).
- **LangGraph Checkpointer Tables:** Created via `AsyncPostgresSaver.setup()` in `scripts/migrate.py`.

### 4.2 Atomic State Transitions (`src/storage/postgres/repos/interventions.py`)
Every transition uses conditional `UPDATE ... WHERE id = :id AND status = ANY(:allowed) RETURNING *` + inserts an `audit_events` row in the **same transaction**:
- `PENDING_APPROVAL → APPROVED` (by `APPROVER`/`ADMIN`; allows optional edited `outreach_message`/`recommended_method`)
- `PENDING_APPROVAL → REJECTED` (by `APPROVER`/`ADMIN`; requires `rejection_reason`)
- `APPROVED → IN_PROGRESS` (when Dispatch Worker claims non-voice OR `POST /api/voice/sessions` starts voice)
- `IN_PROGRESS → EXECUTED` (ONLY when adapter returns `executed=True` or voice call completes normally)
- `IN_PROGRESS → FAILED` (on provider error, timeout, or WS crash; stores `last_error`)
- `FAILED → APPROVED` (explicit operator Retry endpoint)

---

## 5. ML Engine Transplant LLD (`src/ml/`)

### 5.1 Direct Port from `prathameshk421/delinquency-ews`
Port `src/ews/{config,data,features,tabular,sequence,stacking,prefilter,explain,metrics,inference}.py` into `src/ml/ews/` and `scripts/train.py` into `scripts/train_ews.py`:
- **Environment Guards:** Set `OMP_NUM_THREADS=1` before importing `lightgbm`/`torch` to prevent OpenMP thread deadlock.
- **Startup Integrity Assertions (`ScorerService.__init__`):**
  1. Verify `bundle.joblib`, `lgb_model.txt`, `seq_model.pt` exist (raise hard 503 if missing unless `DEMO_MODE=true`).
  2. Assert `list(bundle["scaler"].cols) == ews.config.SEQ_COLS` and `set(bundle["tab_cols"])` matches `booster.feature_name()`.
  3. Cache `booster`, `AttnGRU` (strictly `.eval()` forever), `scaler`, `codec`, `meta_model`, `calibrator`, and cost-based thresholds (`medium_thr`, `high_thr`) as process singletons.
- **Live Cassandra Adapter (`ScorerService.score_customer_week`):**
  - Input: `customer_id`, `observation_week`, optional `overrides: dict[str, float]`, `explain_seq: bool = True`.
  - Reads causal history (`<= observation_week`, max 12 weeks) from `CassandraStore.fetch_latest_window(...)`.
  - Runs the exact `ews.features.add_trend_features` → `codec.transform` → `prefilter` audit → LightGBM (`pred_contrib=True` TreeSHAP) → `build_windows` → `AttnGRU` (+ `integrated_gradients` when `explain_seq=True`) → history-aware `meta_features` + `meta_model` → `calibrator.predict` → cost-based tier assignment (`Low` / `Medium` / `High`).
  - Returns `ScoreResult` containing calibrated probability, tier, `lgb_prob`, `gru_prob`, additive merged log-odds drivers, per-week attention weights, fired RBI rules, and the timed 11-stage trace.
- **Counterfactual What-If API (`ScorerService.simulate_relief`):**
  - Deterministic relief-to-feature mapping for the Agentic What-If Tool:
    - `payment_holiday`: `emi_due_this_week=0`, `emi_amount_inr=0`, `net_cashflow_ratio += emi_to_income_ratio`, `available_funds_inr += emi_amount_inr`.
    - `restructuring` (e.g., 30% EMI cut): `emi_amount_inr *= 0.70`, `emi_to_income_ratio *= 0.70`, `net_cashflow_ratio += 0.30 * emi_to_income_ratio`.
    - `financial_counseling`: `discretionary_spend_inr *= 0.75`, `upi_to_lending_apps_count = 0`, `gambling_lottery_spend_inr = 0`.
  - Calls `score_customer_week(..., overrides=delta, explain_seq=False)` in `<30ms` and returns `(risk_before, risk_after, risk_delta_pct, new_tier)`.
- **Bounded, observable serving (`ScorerService.score_raw` / `simulate_relief`):**
  - A process-local `threading.BoundedSemaphore` (`EWS_INFERENCE_MAX_CONCURRENCY`, default `8`) guards the CPU-bound scoring pipeline; waiting callers time out after `EWS_INFERENCE_ACQUIRE_TIMEOUT_SECONDS` (default `5`) and raise `InferenceOverloadedError`, which API routes map to `503`.
  - Each score records `early_signal_inference_requests_total{operation,outcome}`, `early_signal_inference_duration_seconds{operation}`, the in-flight gauge, and per-stage durations for all 11 pipeline stages via `early_signal_inference_stage_duration_seconds{stage}`. `simulate_relief` records its own operation outcome while reusing instrumented scoring.
  - Warmup, cached booster/AttnGRU, single-pass TreeSHAP, and `explain_seq=False` fast paths remain unchanged; stage/request instrumentation is additive.
- **Micro-batched serving (`ScorerService.score_raw_batch`, API `_MicroBatcher`):**
  - Concurrent scoring requests coalesce per event loop (idle `INFERENCE_MICROBATCH_IDLE_MS=2`, window `INFERENCE_MICROBATCH_WINDOW_MS=15`, cap `INFERENCE_MICROBATCH_MAX_SIZE=32`) and run as one pipeline pass: vectorised per-item causal prep (training-time groupby/scaler/codec paths), then one TreeSHAP call, one batched AttnGRU forward with attention, one meta + calibration pass.
  - Contract: batched outputs are numerically identical to sequential `score_raw` payloads (risk/tier/probabilities/factors/11-stage traces); batch size 1 falls back to the tuned per-item path; malformed items fail alone via pre-concat validation while the rest of the batch completes; a batch holds a single inference slot.
  - Settings kill-switch: `INFERENCE_MICROBATCH_ENABLED=false` restores the per-request executor path.

### 5.2 Refactored Transaction Intelligence (`src/ml/txn_intelligence/`)
- Move the 524-line `SAMPLE_PROFILES` out of code into `sample_profiles.json`.
- **Classifier (`classifier.py`):**
  - Normalize all keyword rules to lowercase, sort patterns by length descending (`"swiggy instamart"` always matches before `"swiggy"`), fix typos (`"chanel"`, `"dunzo"`, `"nintendo"`).
  - Redis/LRU cache `merchant_norm -> (category, confidence)`.
  - Batch all unknown merchants in a payload into **1 async LLM call** (timeout 10s, Pydantic enum allowlist validation; fallback source labeled `"rule_fallback"`, never `"AI Classification Layer"`).
  - Eliminate double classification in routes (classify once, pass categorized transactions to aggregator).
- **Aggregator (`aggregator.py`):**
  - Fix velocity formula: compare **mean weekly spend (last 4 weeks)** vs **mean weekly spend (prior 8 weeks)** (`(avg_4w - avg_8w) / max(avg_8w, 1.0)` with explicit `is_new_spend` flag when baseline is 0).
  - Emit exact canonical `ews` behavioral column names (`discretionary_spend_inr`, `discretionary_vs_4w_avg_pct`, `gambling_lottery_spend_inr`, `upi_to_lending_apps_count`, `upi_to_lending_apps_amount_inr`, `savings_drawdown_pct`, etc.) so `/api/customers/{id}/transactions/analyze` feeds straight into `ScorerService.score_customer_week(..., overrides=derived)`!

---

## 6. Agentic Engine & Policy LLD (`src/domain/policy.py` + `src/agentic/`)

### 6.1 Deterministic Policy Engine (`src/domain/policy.py`)
Pure Python, 100% unit-tested, **zero LLM calls**:
1. **Compliance Hard-Stops** (read from real Postgres `customers` columns):
   - `fraud_flag` → `HARD_STOPPED ("Confirmed fraud flag")`
   - `legal_npa_flag` → `HARD_STOPPED ("Account under legal/NPA proceedings")`
   - `existing_restructuring` → `HARD_STOPPED ("Active restructuring plan in place")`
   - `kyc_lapsed` → `HARD_STOPPED ("KYC expired — regulatory outreach hold")`
2. **Eligibility Matrix**: Maps `(risk_tier, product_type, account_vintage_months, missed_emi_count_rolling)` → ordered `list[InterventionMethod]`.
3. **Deterministic Channel Policy**:
   - `RiskTier.HIGH` (calibrated prob ≥ `high_thr`) or (`RiskTier.MEDIUM` + `recommended_method in {RESTRUCTURING, RM_CALL}`) → `Channel.VOICE`
   - `RiskTier.MEDIUM` → `Channel.WHATSAPP`
   - `RiskTier.LOW` with fired early-warning rules → `Channel.EMAIL`
   - Otherwise → `Channel.NONE` (`MONITOR_ONLY`)

### 6.2 LLM Gateway (`src/agentic/llm_gateway.py`)
- Singleton async clients (`langchain-groq`, `langchain-cerebras`), `timeout=12s`, `max_retries=2` with jittered backoff.
- Enforces `.with_structured_output(SchemaModel)` (Pydantic v2) — **zero `clean_json` string-splitting anywhere in the repo**.
- Automatic failover chain: `Groq (llama-3.3-70b-versatile)` → `Cerebras (llama3.1-70b)` → deterministic Jinja/Python template generator (tagging `llm_provider="template_fallback"`).
- **Per-provider circuit breaker:** each provider owns a `CircuitBreaker(f"llm:{provider}")` configured from `CIRCUIT_BREAKER_FAILURE_THRESHOLD`, `CIRCUIT_BREAKER_RECOVERY_TIMEOUT_SECONDS`, and `CIRCUIT_BREAKER_HALF_OPEN_MAX_CALLS`. Breakers are checked before every attempt; once a provider trips open, `_invoke_provider` raises `CircuitOpenError` immediately (no remaining retry sleep) and `structured()` records `llm_fallbacks_total{provider,reason="circuit_open"}` before moving to the next provider or template fallback. A half-open probe closes the breaker on success and reopens it on failure.

### 6.3 LangGraph Workflow (`src/agentic/graph.py`)
Uses **`AsyncPostgresSaver`** checkpointer and native **`langgraph.types.interrupt()`**:

```mermaid
flowchart LR
    S((START)) --> P["policy_gate_node\n(Deterministic compliance & eligibility)"]
    P -->|hard_stop=True| H["persist_hard_stop_node"] --> E((END))
    P -->|eligible| A["strategist_agent_node\n(Structured LLM + Counterfactual What-If Tool\nSimulate relief options via EWS Scorer)"]
    A --> D["draft_outreach_node\n(Single structured call: stress_narrative,\nchosen_method, tone, channel_copy)"]
    D --> I["hitl_approval_node\nPersist PENDING_APPROVAL +\ninterrupt(case_summary)"]
    I -->|Resume: APPROVED| X["dispatch_handoff_node\nEmit interventions.events or ready Voice"] --> E
    I -->|Resume: REJECTED| R["record_rejection_node"] --> E
```

- **Why this is genuinely agentic:**
  1. `strategist_agent_node` invokes `simulate_relief_what_if(customer_id, method)` across all eligible relief options and compares **actual calibrated risk reduction** from the EWS ensemble (e.g., *"Payment holiday drops 4-week default probability from 81.4% → 29.2% (-52.2pp); financial counseling only drops to 68.1%"*).
  2. `hitl_approval_node` persists the `PENDING_APPROVAL` row with `graph_thread_id` and pauses via `interrupt()`. When an `APPROVER` hits `POST /api/approvals/{id}/approve`, the API atomically transitions Postgres state and calls `graph.ainvoke(Command(resume={"decision": "APPROVED", "edited_message": ...}), config={"configurable": {"thread_id": graph_thread_id}})`.
  3. Max **2 LLM calls** (down from 3 redundant blocking calls), fully async, crash-recoverable across container restarts.
- **Deadline & AIOps instrumentation:** `AgenticCaseWorkflow` bounds every `graph.ainvoke` (run or resume) with `asyncio.wait_for(..., timeout=AGENT_WORKFLOW_TIMEOUT_SECONDS)` (default 45s) and raises `WorkflowTimeoutError(operation, timeout_seconds)`. `_invoke_bounded` records `early_signal_agent_workflow_runs_total{workflow,operation,outcome}` and run-duration histograms (`ok`/`timeout`/`error`). `_instrument_node` wraps all eight graph nodes, observing `early_signal_agent_workflow_node_duration_seconds{workflow,node,outcome}` (`ok`/`error`/`interrupted`), counting failures by error type, and logging; LangGraph interrupt/bubble exceptions are classified as `interrupted` and re-raised so HITL resume semantics are unchanged.
- **Connector resilience (`executors/`):** WhatsApp, Resend, and SMTP apply `CONNECTOR_TIMEOUT_SECONDS`, `CONNECTOR_MAX_RETRIES`, and jittered `CONNECTOR_BACKOFF_*` retries only for timeouts/transport errors/HTTP `408/425/429/5xx`; other 4xx responses fail without retry as provider-reachable. Each executor has its own `connector:*` breaker (injected in tests) and returns `FAILED` with an explicit circuit-open error when fast-failed. Resend includes `Idempotency-Key` from the deterministic dispatch key. `GroqWhisperASR` uses a shared process breaker `asr:{api_base}` and returns structured `ASRError("circuit_open")` failures; injected/demo/no-key paths bypass external breaker calls.

---

## 7. Streaming Voice Agent LLD (`src/voice/`)

### 7.1 Session Lifecycle & Security
- `POST /api/voice/sessions` (`APPROVER` / `ADMIN` JWT required):
  1. Atomically transitions `interventions`: `APPROVED → IN_PROGRESS` (returns `409 Conflict` if not `APPROVED` or already active — works across multi-worker pods because lock is in Postgres!).
  2. Inserts `voice_sessions(status='ACTIVE')`, mints short-lived signed `ws_token` (5m TTL, scoped to `session_id`).
- `WS /ws/voice/{session_id}?token=...`: Validates `ws_token`, instantiates isolated `VoiceSession` object (zero module-level mutable state, zero disk temp files!).

### 7.2 Bidirectional WebSocket Wire Protocol (`src/voice/protocol.py`)
- **Client → Server:**
  - **Binary frames:** Raw 16kHz, 16-bit signed LE mono PCM chunks (20–40ms frames from browser `AudioWorklet`).
  - **JSON control frames:**
    - `{"type": "text_turn", "text": "..."}` *(accessibility & mic-less testing on identical state machine)*
    - `{"type": "barge_in"}` *(client manual interrupt)*
    - `{"type": "hangup"}` *(clean call termination)*
- **Server → Client:**
  - **Binary frames:** Chunked TTS audio (MP3/PCM frames) streamed per sentence as LLM tokens complete.
  - **JSON event frames:**
    - `{"type": "session_ready", "session_id": "...", "customer_name": "...", "max_turns": 6, "stage": "opening"}`
    - `{"type": "agent_audio_start", "turn": 1, "text": "..."}` *(emitted BEFORE audio plays, not after!)*
    - `{"type": "agent_audio_end", "turn": 1}`
    - `{"type": "audio_clear"}` *(tells browser Web Audio queue to flush immediately on barge-in)*
    - `{"type": "user_transcript_final", "turn": 1, "text": "...", "asr_ms": 210}`
    - `{"type": "intent_detected", "turn": 1, "intent": "accept_offer", "stage": "offer_presented"}`
    - `{"type": "metrics", "turn": 1, "asr_ms": 210, "llm_ms": 340, "tts_first_byte_ms": 190}`
    - `{"type": "error", "code": "...", "message": "...", "recoverable": true}`
    - `{"type": "call_ended", "outcome": "accepted_payment_holiday", "escalate": false, "turns_taken": 3, "duration_sec": 42.6}`

### 7.3 Voice Engine Correctness Fixes
- **VAD (`vad.py`):** Silero VAD (or `webrtcvad`) with adaptive noise floor, 650ms end-of-utterance silence trigger, and **15s max-silence timeout** (prompts once *"Are you still there?"*, ends gracefully on 2nd timeout — never deadlocks).
- **Barge-In:** While `tts_task` is running, incoming client speech exceeding VAD threshold cancels `tts_task`, emits `audio_clear`, and starts capturing the user's interrupting utterance.
- **ASR (`asr.py`):** In-memory `io.BytesIO` WAV header + PCM buffer → async Groq `whisper-large-v3-turbo` (supports English + Hinglish auto-detect, removes `"PICT, Aarush, Rahul"` demo prompt).
- **Fixed `quality_check`:** Explicitly allowlists single-word valid intents (`yes`, `yeah`, `yep`, `no`, `nope`, `ok`, `okay`, `sure`, `haan`, `nahi`, `stop`, `help`, `transfer`) and checks ASR `no_speech_prob` / `avg_logprob` instead of `<2 words`.
- **Unified State Machine (`state_machine.py`):**
  - Stages: `opening → offer_presented → clarification_or_tips → closing`.
  - Keeps **full `(role, content)` conversation history** (both agent & customer turns!).
  - Fixes `escalate`: `distressed`, `dispute`, `request_human`, `legal_threat` ALWAYS map to `escalate=True`.
  - Fixes outcome naming: dynamically reflects actual intervention (`accepted_payment_holiday`, `accepted_restructuring`, `counsellor_requested`, `resolved`, `escalated`, `no_answer`).
  - Fixes turn counting: increments on turn entry, never off-by-one.
- **Guardrails (`guardrails.py`):** User transcript passed strictly in `user` role message (prompt-injection boundary); system prompt binds an allowlist of approved offer terms (no hallucinated interest rates/waivers); post-generation regex + number/PII check regenerates **once** with a strict corrective prompt before falling back to a clean transfer & stage termination.
- **Telephony Interface (`twilio_adapter.py`):** Clean `TwilioMediaStreamsAdapter` translating Twilio μ-law 8kHz base64 WebSocket media frames ↔ 16kHz PCM16 into the exact same `VoiceSession`.

---

## 8. FastAPI REST / SSE / Auth Contract (`src/api/`)

All endpoints return strict Pydantic schemas, proper HTTP status codes (`200/201/400/401/403/404/409/422/503`), and `X-Correlation-ID` header.

| Method | Path | Role | Description |
|---|---|---|---|
| `GET` | `/api/health` / `/api/ready` | Public | Liveness & deep readiness (PG, Cassandra, Redis, Kafka always registered; lazy producer retry, EWS bundle) |
| `POST` | `/api/auth/login` · `/refresh` · `GET /me` | Public / Any | JWT login (dev seeds 3 demo accounts: `analyst@`, `approver@`, `admin@`) |
| `POST` | `/api/ingest` | `ANALYST+` | Validates `TelemetryRecord46`, produces to `telemetry.weekly.raw` (`202 Accepted`) |
| `POST` | `/api/stream/replay` | `ANALYST+` | Starts/stops controlled Kafka replay from held-out test set |
| `GET` | `/api/stream` | `ANALYST+` | Async Redis Pub/Sub SSE stream (lightweight delta events + 15s keepalive) |
| `GET` | `/api/dashboard/stats` | `ANALYST+` | Real SQL portfolio KPIs, tier counts, channel mix, resolution/acceptance rates |
| `GET` | `/api/dashboard/shocks` | `ANALYST+` | Real `external_shock_flag=1` & `shock_type` breakdown by actual `geography_zone` |
| `GET` | `/api/models/report` | `ANALYST+` | Serves `reports/metrics.json` (ROC/PR, calibration bins, AUC by week, ablations) |
| `GET` | `/api/customers` | `ANALYST+` | Paginated, sortable, filterable watchlist (`tier`, `shock_type`, `geography`, `q`, `limit`, `offset`) |
| `GET` | `/api/customers/{id}` | `ANALYST+` | Full profile, real compliance flags, Cassandra 12w history, latest EWS score + SHAP + attention |
| `GET` | `/api/customers/{id}/journey` | `ANALYST+` | **Read-only** historical weekly score timeline + traces (never mutates DB!) |
| `POST` | `/api/customers/{id}/score/what-if` | `ANALYST+` | Live counterfactual re-scoring via `ScorerService` with editable feature overrides |
| `POST` | `/api/customers/{id}/transactions/analyze` | `ANALYST+` | Classifies & aggregates raw txns → canonical EWS features → live score preview |
| `GET` | `/api/approvals` | `ANALYST+` | Paginated interventions filtered by `status` (`PENDING_APPROVAL`, `APPROVED`, `EXECUTED`, `FAILED`, `REJECTED`, `HARD_STOPPED`, `ALL`) + summary counts |
| `POST` | `/api/approvals/{id}/approve` | `APPROVER+` | Atomic `PENDING_APPROVAL → APPROVED`, optional edited copy, resumes LangGraph `interrupt()` |
| `POST` | `/api/approvals/{id}/reject` | `APPROVER+` | Atomic `PENDING_APPROVAL → REJECTED` with required `reason`, resumes LangGraph |
| `POST` | `/api/approvals/{id}/retry` | `APPROVER+` | Atomic `FAILED → APPROVED` + re-emit to `interventions.events` |
| `GET` | `/api/audit` | `ANALYST+` | Paginated immutable `audit_events` + intervention/voice outcomes |
| `POST` | `/api/voice/sessions` | `APPROVER+` | Atomic `APPROVED → IN_PROGRESS`, returns `session_id` + `ws_token` |
| `POST` | `/api/voice/sessions/{session_id}/end` | `APPROVER+` | Terminates active call cleanly |
| `WS` | `/ws/voice/{session_id}` | `ws_token` | Bidirectional streaming voice session |

### 8.1 Runtime Fault Tolerance & Deployment Invariants

| Concern | Implemented contract |
|---|---|
| Producer startup | `IdempotentProducer.start()` builds a local candidate, stops it on failure, and assigns `_producer`/`_started` only after success; injected producers still start explicitly. |
| Worker poll errors | `KafkaWorker.run()` catches non-cancellation exceptions from `poll_once()`, increments `_poll_failures`/`_consecutive_poll_failures`, records `kafka_poll_failures_total{worker,error_type}`, and backs off using `KAFKA_POLL_ERROR_BACKOFF_MS` → `KAFKA_POLL_ERROR_MAX_BACKOFF_MS` jittered, capped at 20 exponent steps. Backoff sleeps wait on the stop event, so SIGTERM exits promptly. |
| Consumer reconnect | Owned consumers are stopped and recreated after `KAFKA_CONSUMER_RECONNECT_FAILURES` consecutive poll failures; failed reconnects record `kafka_consumer_reconnects_total{outcome="failed"}` and retry on the next failure; success increments the counter, resets consecutive failures, and logs. Injected consumers are never recreated. |
| Health semantics | `health_snapshot()` reports `starting`/`ok`/`degraded`/`stopping`, `ready`, `poll_failures`, `consecutive_poll_failures`, `consumer_reconnects`, `last_poll_error_type`, and `last_poll_error_at`. `HealthServer` `/health`/`/healthz` always return `200` liveness; `/ready`/`/readyz` return `503 Service Unavailable` unless status is `ok`. |
| Cassandra init | Cluster/session/statement preparation uses locals; any connect/prepare exception shuts down the candidate cluster before re-raising. State is assigned only after all six statements prepare. |
| API Kafka readiness | Readiness always registers a Kafka check via `app.state.kafka_producer` or the canonical lazy singleton; a boot-time start failure surfaces as not-ready without removing the check, and later route use can retry startup. |
| Redis durability | Compose runs Redis with `--appendonly yes --appendfsync everysec --maxmemory 256mb --maxmemory-policy noeviction`; safety-critical keys (idempotency, rate limit, dedup, SSE fan-out) are never opportunistically evicted. |
| Container hardening | All 10 services declare JSON log rotation (`max-size: 10m`, `max-file: 3`) and CPU/memory limits. Frontend runs `nginxinc/nginx-unprivileged:1.27-alpine` as `USER 101:101`, listens on `8080` (`FRONTEND_HOST_PORT:-3000:8080`), drops all capabilities, and sets `no-new-privileges`. |
| External circuit breaking | `src/core/resilience.py` owns thread-safe `CLOSED/OPEN/HALF_OPEN` breakers with bounded half-open probes, `CircuitOpenError`, `compute_backoff`, and `is_retryable_http_status`. LLM providers, Twilio, Resend/SMTP, and ASR integrate breakers; LLM failover records `reason="circuit_open"` and avoids retry storms. Metrics: `early_signal_circuit_breaker_state`, `early_signal_circuit_breaker_transitions_total`, `early_signal_circuit_breaker_rejections_total`. |
| Connector retries & idempotency | Executors enforce timeout + bounded retries on transient failures/retryable HTTP statuses only, fail immediately on non-retryable 4xx, return explicit `FAILED` when breaker-open, and keep deterministic idempotency keys (Resend sends `Idempotency-Key`). |
| Workflow deadline & node metrics | `AgenticCaseWorkflow` enforces `AGENT_WORKFLOW_TIMEOUT_SECONDS` around `graph.ainvoke` and raises `WorkflowTimeoutError`; all nodes are instrumented for duration/outcome/failure while preserving policy hard-stops and HITL `interrupt()`. |
| Bounded inference | `ScorerService` semaphore limits concurrent CPU inference (`EWS_INFERENCE_MAX_CONCURRENCY`) and acquisition (`EWS_INFERENCE_ACQUIRE_TIMEOUT_SECONDS`); overload maps to API `503`; request/stage/in-flight metrics expose serving behavior. |
| Service-mesh boundary | Compose is a single-host private bridge network; Nginx is the sole public listener, internal ports bind loopback, and health/readiness are separated. No Istio/Envoy sidecars are shipped; multi-host Kubernetes deployments should map these contracts to a service mesh/L7 load balancer. |
| Guards | `tests/unit/test_architecture.py` enforces Compose limits/logging, Redis policy, frontend image/port/security, worker resilience tokens, atomic producer/Cassandra sources, API readiness wiring, resilience/circuit-breaker integration, workflow/inference bounds, docs/ADR alignment, and Settings defaults; `test_resilience.py`, `test_hardening.py`, and `test_kafka_workers.py` exercise failure/retry/reconnect/readiness/breaker behavior. |

---

## 9. Peak Enterprise Frontend UI/UX LLD (`frontend/`)

### 9.1 Design System ("Quiet Precision Fintech")
Borrow `prathameshk421/delinquency-ews`'s high-trust visual discipline and elevate it to Bloomberg/Stripe-Dashboard grade:
- **Brand:** **Early Signal** (100% consistent across title, favicon SVG, topbar, empty states; remove all fake Barclays/Santander/NamitaEngine strings).
- **Color Tokens (`src/styles/tokens.css`):**
  - Light mode: crisp `#F8FAFC` canvas, `#FFFFFF` elevated cards with `1px solid #E2E8F0` hairline borders, `#0F172A` primary ink, `#475569` secondary ink.
  - Dark mode (default toggleable `auto / light / dark`): deep `#0B0F19` obsidian canvas, `#111827` surface cards with `1px solid rgba(148,163,184,0.14)`, `#F8FAFC` crisp ink.
  - **Single Precision Accent:** Indigo/Cobalt (`#4F46E5` light / `#6366F1` dark) for active nav, focus rings, and primary actions.
  - **Semantic Risk Palette ONLY for Risk Data:** High `#DC2626` (subtle tinted surface), Medium `#D97706`, Low `#059669`.
- **Typography & Micro-craft:**
  - `Inter` (UI) + `JetBrains Mono` (customer IDs, INR currency, probabilities, SHAP log-odds, latencies) with `font-variant-numeric: tabular-nums` everywhere numbers align.
  - Zero decorative `animate-bounce` / excessive pulsing / cheesy card lift transforms; full `@media (prefers-reduced-motion: reduce)` support.
  - Full mobile responsiveness (collapsible slide-over drawer under `md`), accessible dialogs (`role="dialog"`, Escape + backdrop close, focus trap), zero `window.alert()`, React `ErrorBoundary`, 404 route.

### 9.2 Consolidated 6-Workspace Information Architecture
1. **Live Operations (`/`):**
   - Header bar: Kafka/Workers health pill, SSE connection status (`Connected` / `Reconnecting`), `Start / Pause Replay` control (with rate selector).
   - Live scored stream table + **interactive 11-stage ML & Agentic Pipeline Inspector** (click any scored row to inspect exact ms timing + values across `Kafka Ingest → Cassandra 12w Seek → Causal Trends → RBI Rules → LightGBM TreeSHAP → Seq Window → AttnGRU → Meta-Stacker → Platt Calibration → Policy Gate → LangGraph HITL`).
   - Right rail: Real-time Shock & High-Risk Alert feed (clicking opens Customer 360).
2. **Watchlist (`/watchlist`):**
   - Top 4 real KPI cards (Total Monitored, High/Medium Tier Exposure in INR, Pending Approvals, Resolution/Acceptance Rate — 100% from `/api/dashboard/stats`).
   - Real Shock Breakdown strip (actual `geography_zone` × `shock_type` from `/api/dashboard/shocks`).
   - Fast server-paginated, sortable customer table with search, tier pills, shock filter, and week-over-week risk delta (`▲ +14.2pp` / `▼ -4.1pp`).
3. **Customer 360 (`/customers/:id`):**
   - Persistent header: Customer profile, real compliance badge strip (`KYC Valid` / `Fraud Clear` / `NPA Clear` / `No Restructuring` — red alert banner if any hard-stop is true), calibrated risk score gauge + tier + quick action (`View Approval` / `Start Voice Call`).
   - **4 clean tabs:**
     - **Risk & Explainability:** Multi-week calibrated probability trajectory (real Cassandra/PG data — zero `Math.random()`!), LightGBM vs AttnGRU probability comparison, horizontal TreeSHAP + IG log-odds waterfall chart, and per-week Attention-GRU weight heatmap.
     - **What-If Simulator:** Interactive sliders/inputs for key levers (`salary_delay_days`, `avg_daily_balance_inr`, `emi_amount_inr`, `upi_to_lending_apps_count`, `credit_card_utilization_pct`, `savings_drawdown_pct`) calling `POST /api/customers/{id}/score/what-if` live, showing before/after probability & tier shift in `<50ms` + one-click relief presets (*Payment Holiday*, *30% Restructuring*, *Counseling*).
     - **Agentic Case & Journey:** Deterministic compliance audit checklist, LangGraph stress diagnosis, **Counterfactual Relief Comparison Table** (projected risk drop per eligible offer), outreach draft, and read-only week-by-week Journey timeline replay.
     - **Transaction Intelligence:** Paste/select customer transactions → live classification table + 12-week behavioral velocity trends → "Apply to EWS Score" preview.
4. **Approvals & Audit (`/approvals`):**
   - Real status tabs (`Pending Approval`, `Approved`, `In Progress`, `Executed`, `Failed`, `Rejected`, `Hard-Stopped`, `All`) + dedicated **Audit Log** tab.
   - Split-pane or modal reviewer showing ML drivers, counterfactual risk reduction, editable outreach script, explicit confirmation step, disabled loading state, inline error banner (never silent fail!), Retry button on `FAILED`, and direct Launch Voice Studio button on approved voice cases.
5. **Browser Voice Studio (`/voice/:sessionId`):**
   - Voice launch hands off `ws_token` through memory+sessionStorage (`realtime/voiceToken.ts`), never URL query strings; only the contract-required WebSocket handshake carries `?token=`.
   - Mic permission check + live Canvas audio level waveform + VAD/Push-to-Talk toggle + **Barge-In** visual indicator + Mute / Hang Up controls; playback decodes TTS chunks serially and cancels stale decodes on barge-in via a playback epoch.
   - Real-time scrolling dialogue transcript (with per-turn intent badges, stage progress stepper, and ASR/LLM/TTS latency pills in ms).
   - Built-in **Text-Turn input box** at bottom so operators/evaluators without a mic can drive the exact same voice agent state machine seamlessly.
   - Clean post-call summary card with real wall-clock duration, turns taken, outcome, escalation status, and working Back to `/approvals` link.
6. **Model Report (`/models`):**
   - Ported from `delinquency-ews`: Holdout model comparison table (LGB vs AttnGRU vs 0.6/0.4 Baseline vs History-Aware Calibrated Stacker), ROC & PR curves, Reliability/Calibration diagram (`ECE 0.0039`), AUC-by-Week chart, Cost-Matrix Tier performance, and Rule Prefilter vs LightGBM Cascade ablation.
