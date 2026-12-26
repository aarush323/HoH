# Early Signal (HoH v2) — DeepSeek Mass-Swarm Execution Plan

> **How to Run This Swarm:** Every wave consists of **strictly disjoint file-ownership slices** so multiple DeepSeek / Qoder DeepSeek-Flash workers can execute in parallel (`workspace: "share"` or git worktrees) with zero merge conflicts.
> **Mandatory Rule:** Never start Wave `N+1` until Wave `N`'s **Verification Gate** passes cleanly on the integration branch.
> **Authoritative Specs:** Every worker MUST read [HLD.md](./HLD.md) and [LLD.md](./LLD.md) before writing code.

---

## 1. Execution Wave DAG

```mermaid
flowchart TD
    W0["Wave 0: Foundation & Contracts\n(1 worker: foundation)"]
    W1A["Wave 1A: Infra + PG/Cassandra/Redis\n(worker: infra-storage)"]
    W1B["Wave 1B: ML Transplant (delinquency-ews)\n(worker: ml-ews)"]
    W1C["Wave 1C: Txn Intelligence Refactor\n(worker: txn-intel)"]
    W2A["Wave 2A: Kafka KRaft Workers & Replay\n(worker: kafka-workers)"]
    W2B["Wave 2B: Agentic LangGraph + Executors\n(worker: agentic-engine)"]
    W2C["Wave 2C: Streaming WS Voice Engine\n(worker: voice-ws)"]
    W3A["Wave 3A: FastAPI Routes + JWT + SSE\n(worker: api-gateway)"]
    W3B["Wave 3B: Frontend Core, Design Tokens & Auth\n(worker: fe-core)"]
    W4A["Wave 4A: FE LiveOps, Watchlist & ModelReport\n(worker: fe-ops)"]
    W4B["Wave 4B: FE Customer360, Approvals & VoiceStudio\n(worker: fe-workflows)"]
    W5["Wave 5: Legacy Deletion, Docker E2E & Polish\n(worker: verifier-e2e)"]

    W0 --> W1A & W1B & W1C
    W1A & W1B --> W2A
    W1A & W1B --> W2B
    W1A --> W2C
    W2A & W2B & W2C & W1C --> W3A
    W0 --> W3B
    W3A & W3B --> W4A & W4B
    W4A & W4B --> W5
```

---

## 2. Disjoint File-Ownership Matrix (Conflict-Free Guarantees)

| Wave | Worker Name | Owned Paths (Exclusive Write Scope) | Read-Only Dependencies |
|---|---|---|---|
| **0** | `foundation` | `src/core/**`, `src/domain/**`, `pyproject.toml`, `requirements.txt`, `.env.example`, `.gitignore`, `.dockerignore` | `docs/HLD.md`, `docs/LLD.md` |
| **1** | `infra-storage` | `docker-compose.yml`, `Dockerfile.backend`, `Dockerfile.frontend`, `nginx/default.conf`, `src/storage/**`, `scripts/migrate.py`, `alembic.ini` | `src/core/**`, `src/domain/**` |
| **1** | `ml-ews` | `src/ml/ews/**`, `src/ml/service.py`, `scripts/train_ews.py`, `artifacts/**`, `reports/**`, `tests/unit/test_ml_ews.py` | `src/core/**`, `src/domain/**`, `prathameshk421/delinquency-ews` |
| **1** | `txn-intel` | `src/ml/txn_intelligence/**`, `tests/unit/test_txn_intel.py` | `src/core/**`, `src/domain/**` |
| **2** | `kafka-workers` | `src/streaming/**`, `scripts/replay_producer.py`, `tests/integration/test_kafka_workers.py` | `src/storage/**`, `src/ml/**`, `src/domain/**` |
| **2** | `agentic-engine` | `src/agentic/**`, `tests/unit/test_policy_and_agent.py` | `src/storage/**`, `src/ml/service.py`, `src/domain/**` |
| **2** | `voice-ws` | `src/voice/**`, `tests/unit/test_voice_session.py` | `src/core/**`, `src/domain/**`, `src/storage/postgres/repos/voice.py` |
| **3** | `api-gateway` | `src/api/**`, `tests/integration/test_api_contracts.py` | `src/storage/**`, `src/ml/**`, `src/agentic/**`, `src/voice/**`, `src/streaming/**` |
| **3** | `fe-core` | `frontend/package.json`, `frontend/vite.config.ts`, `frontend/index.html`, `frontend/src/{main.tsx,App.tsx,styles/**,api/**,auth/**,realtime/**,components/**}` | `docs/LLD.md` §8 & §9 |
| **4** | `fe-ops` | `frontend/src/pages/{LiveOps.tsx,Watchlist.tsx,ModelReport.tsx}` | `frontend/src/{api,components,realtime,styles}/**` |
| **4** | `fe-workflows` | `frontend/src/pages/{Customer360.tsx,Approvals.tsx,VoiceStudio.tsx}` | `frontend/src/{api,components,realtime,styles}/**` |
| **5** | `verifier-e2e` | Delete legacy folders (`app/`, `db/`, `graph/`, `pipeline/*.py|sql|cql`, `voice_agent/`, `txn_intelligence/`, `temp_user_audio.wav`), update `README.md` & `run_demo.sh`, `tests/integration/test_e2e_stack.py` | Entire repo |

---

## 3. Copy-Pasteable Worker Briefs

### Wave 0 — `foundation` (1 Worker)
> **Brief:** Read `docs/HLD.md` and `docs/LLD.md` (§1, §2, §6.1). Create the core configuration, structured logging, Prometheus metrics, and shared domain contract package:
> 1. `src/core/config.py`: Pydantic `BaseSettings` covering Postgres, Cassandra, Kafka (KRaft), Redis, JWT (`JWT_SECRET`, `JWT_EXPIRE_MINUTES`), Groq/Cerebras keys, Twilio optional creds, `CORS_ORIGINS`, `DEMO_MODE`.
> 2. `src/core/logging.py` (`structlog` JSON + `correlation_id` contextvar) and `src/core/metrics.py` (Prometheus histograms/counters).
> 3. `src/domain/enums.py`, `src/domain/schemas.py` (canonical 46-column `TelemetryRecord46`, `ScoreResult`, `Attribution`, `CaseBrief`, `VoiceSummary`), `src/domain/events.py` (`TelemetryEvent`, `RiskScoredEvent`, `InterventionEvent`, `DLQEnvelope`).
> 4. `src/domain/policy.py`: Pure deterministic `PolicyEngine` implementing the 4 real compliance hard-stops, eligibility matrix, and deterministic channel selection (zero LLM calls).
> 5. Update `requirements.txt` (pinned versions, optional `twilio`, `langgraph-checkpoint-postgres`, `redis`, `aiokafka`, `cassandra-driver`, `structlog`, `prometheus-client`, `pyjwt`, `passlib[bcrypt]`, `alembic`, `edge-tts`, `webrtcvad`/`silero-vad`, remove `sounddevice`/`pygame`), `.env.example`, `.gitignore` (`*.wav`, `*.mp3`), `.dockerignore` (exclude 26MB CSV).
> 6. Write `tests/unit/test_policy.py` covering all 4 hard-stops, channel routing boundaries, and `TelemetryRecord46` validation.
>
> **Wave 0 Gate:** `pytest tests/unit/test_policy.py -v` passes 100%.

---

### Wave 1 — Launch 3 Workers in Parallel

#### Worker 1A: `infra-storage`
> **Brief:** Read `docs/HLD.md` (§2, §4) and `docs/LLD.md` (§3, §4). Build the enterprise polyglot storage & Docker Compose infrastructure:
> 1. `docker-compose.yml`: Kafka KRaft (`confluentinc/cp-kafka`, zero Zookeeper), Cassandra 4.1 (proper bridge RPC config), Postgres 16, Redis 7.2, `migrator`, `api`, `scoring-worker`, `agent-worker`, `dispatch-worker`, `frontend` (Nginx). Include healthchecks & `depends_on: condition: service_healthy`.
> 2. `Dockerfile.backend` (non-root user, slim image, no CSV baked in), `Dockerfile.frontend` (multi-stage Vite build → Nginx Alpine), `nginx/default.conf` (SPA fallback, `/api` with `proxy_buffering off` for SSE, `/ws` with Upgrade headers).
> 3. `src/storage/cassandra/migrations/001_init.cql` (exact DESC-clustered schema from LLD §3.1) and `src/storage/cassandra/store.py` (singleton driver session, prepared statements, `upsert_weekly_snapshot`, `fetch_latest_window(customer_id, up_to_week, limit=12)` returning chronological ASC DataFrame, `insert_score_trace`, `insert_raw_transactions`, zero runtime DDL, zero f-string CQL).
> 4. `src/storage/postgres/engine.py` (async + sync pools with `pool_pre_ping`, `pool_recycle`, statement timeouts) + Alembic `001_initial_schema.py` (exact tables & composite indexes from LLD §4.1) + repos (`users.py`, `customers.py`, `predictions.py`, `interventions.py` with atomic conditional `UPDATE ... WHERE status = ... RETURNING`, `voice.py`, `dashboard.py` with 100% real SQL KPIs and zero hardcoded constants).
> 5. `src/storage/redis/client.py`: async Redis client with socket timeouts, Pub/Sub SSE publisher/subscriber, versioned risk cache `risk:{cid}:{week}:{ver}`, and atomic `SADD` dedup helper.
> 6. `scripts/migrate.py`: idempotent runner for Alembic upgrade + Cassandra CQL apply + Kafka topic creation (`telemetry.weekly.raw`, `risk.scored`, `interventions.events`, `predelinquency.dlq`) + LangGraph Postgres Checkpointer setup + dev RBAC seed users.
>
> **Gate:** `docker compose up -d postgres cassandra redis kafka && python scripts/migrate.py` succeeds cleanly and is idempotent on a 2nd run.

#### Worker 1B: `ml-ews`
> **Brief:** Read `docs/LLD.md` (§5.1). Transplant the validated ML engine from `prathameshk421/delinquency-ews`:
> 1. Port `src/ews/{config,data,features,tabular,sequence,stacking,prefilter,explain,metrics,inference}.py` into `src/ml/ews/` and `scripts/train.py` into `scripts/train_ews.py` pointing to `pipeline/pre_delinquency_dataset.csv`, `artifacts/`, and `reports/`.
> 2. Run `python scripts/train_ews.py` (or fetch verified artifacts from `prathameshk421/delinquency-ews`) and verify `reports/metrics.json` reproduces `AUC-ROC >= 0.94`, `AUC-PR >= 0.77`, `ECE < 0.01`.
> 3. Implement `src/ml/service.py` (`ScorerService`):
>    - Sets `OMP_NUM_THREADS=1` before importing LightGBM/Torch.
>    - Startup integrity assertions verifying `scaler.cols == SEQ_COLS` and `tab_cols == booster.feature_name()`.
>    - `score_from_history(hist_df, overrides=None, explain_seq=True) -> ScoreResult` (works seamlessly with `CassandraStore.fetch_latest_window` without touching CSV!).
>    - `simulate_relief(hist_df, method: InterventionMethod)` computing counterfactual `(risk_before, risk_after, delta, new_tier)` in `<50ms`.
>    - Strict eval-mode `AttnGRU` (never `.train()` during inference!), native `pred_contrib=True` TreeSHAP, masked Integrated Gradients in log-odds space.
> 4. Write `tests/unit/test_ml_ews.py` asserting schema parity, deterministic eval-mode attributions, causal masking (week 1–2 vs week 12), and counterfactual risk decrease on payment holiday.
>
> **Gate:** `pytest tests/unit/test_ml_ews.py -v` passes 100%.

#### Worker 1C: `txn-intel`
> **Brief:** Read `docs/LLD.md` (§5.2). Refactor legacy `txn_intelligence/engine.py` cleanly into `src/ml/txn_intelligence/`:
> 1. Extract the 524-line `SAMPLE_PROFILES` into `src/ml/txn_intelligence/sample_profiles.json`.
> 2. `classifier.py`: lowercase + longest-match-first keyword rules (fix `" Dunzo"`, `"Nintendo"`, `"channel"`, `"swiggy"` vs `"swiggy instamart"`, duplicate `"tanishq"`), LRU/Redis merchant cache, single batched async LLM fallback for unknown merchants with strict allowlist validation and 10s timeout (fallback labeled `"rule_fallback"`).
> 3. `aggregator.py`: fix 4w-vs-8w velocity math (compare weekly averages, handle 0 baseline explicitly) and output exact canonical `ews` behavioral feature keys so results pass directly as `overrides` into `ScorerService`.
> 4. Write `tests/unit/test_txn_intel.py` proving flat spend = `0.0%` velocity (not `-50%`), `"Swiggy Instamart"` classifies as groceries not discretionary, and zero double-classification.
>
> **Gate:** `pytest tests/unit/test_txn_intel.py -v` passes 100%.

---

### Wave 2 — Launch 3 Workers in Parallel

#### Worker 2A: `kafka-workers`
> **Brief:** Read `docs/HLD.md` (§2, §3.1) and `docs/LLD.md` (§2.2). Build the production Kafka KRaft worker tier with zero HTTP callbacks to the API:
> 1. `src/streaming/kafka_base.py`: Idempotent `AIOKafkaProducer` (`acks="all"`, `enable_idempotence=True`), manual-commit `AIOKafkaConsumer` base (`enable_auto_commit=False`), 3-retry exponential backoff, automatic `predelinquency.dlq` publishing with `DLQEnvelope`, `correlation_id` header propagation, graceful `SIGTERM` drain, Prometheus metrics. **Never delete/recreate topics.**
> 2. `src/streaming/scoring_worker.py`: Consumes `telemetry.weekly.raw` → Cassandra `upsert_weekly_snapshot` + `fetch_latest_window` → `ScorerService.score_from_history` → Postgres atomic upsert (`customers` denormalized latest risk + `model_predictions`) + Cassandra `insert_score_trace` → produce `risk.scored` → Redis Pub/Sub `sse:live` delta → commit offset.
> 3. `src/streaming/agent_worker.py`: Consumes `risk.scored` (`tier in {HIGH, MEDIUM}` or fired rules) → runs `AgenticCaseWorkflow.run_case()` → produces `interventions.events` + Redis Pub/Sub `sse:live` → commit offset.
> 4. `src/streaming/dispatch_worker.py`: Consumes `interventions.events` (`status == APPROVED`, non-voice) → atomic `APPROVED → IN_PROGRESS` → invokes `ChannelExecutor` (WhatsApp/Email) → atomic `IN_PROGRESS → EXECUTED` (only if `executed=True`) or `FAILED` → Redis Pub/Sub → commit offset.
> 5. `scripts/replay_producer.py`: Configurable rate/batch Kafka producer reading `pipeline/pre_delinquency_dataset.csv` (env-configured `KAFKA_BOOTSTRAP_SERVERS`, atomic Redis `SADD` dedup, clean close in `finally`).
> 6. Write `tests/integration/test_kafka_workers.py` testing DLQ routing on poison pill, manual offset semantics, and idempotent duplicate event replay.

#### Worker 2B: `agentic-engine`
> **Brief:** Read `docs/HLD.md` (§3.1) and `docs/LLD.md` (§6). Build the real LangGraph + Deterministic Policy Engine:
> 1. `src/agentic/llm_gateway.py`: Async singleton gateway with `.with_structured_output(Model)`, 12s timeout, jittered retries, Groq → Cerebras → deterministic template failover. Zero `clean_json`.
> 2. `src/agentic/tools.py`: Read-only tools bound to `ScorerService` + repos (`get_customer_history`, `get_score_explanation`, `simulate_relief_what_if`).
> 3. `src/agentic/state.py` & `src/agentic/graph.py`: LangGraph `StateGraph` with `AsyncPostgresSaver` checkpointer: `policy_gate_node` → `strategist_agent_node` (runs counterfactual What-If simulations for eligible offers) → `draft_outreach_node` (1 structured LLM call) → `hitl_approval_node` (persists `PENDING_APPROVAL` + `interrupt(case_summary)`) → resume branch (`APPROVED` emits dispatch / `REJECTED` audits).
> 4. `src/agentic/executors/{base,whatsapp,email}.py`: Idempotency-keyed channel adapters; guard `twilio` import gracefully; email supports SMTP/Resend or explicit `SIMULATED` status (never silent print-and-`executed=True`).
> 5. Write `tests/unit/test_policy_and_agent.py` testing hard-stop bypass impossibility, counterfactual comparison, and LangGraph `interrupt()` + `Command(resume=...)`.

#### Worker 2C: `voice-ws`
> **Brief:** Read `docs/HLD.md` (§3.2) and `docs/LLD.md` (§7). Build the browser-native streaming WebSocket voice engine (zero `sounddevice`, zero `pygame`, zero temp files on disk):
> 1. `src/voice/protocol.py`: Pydantic client/server WS frame models.
> 2. `src/voice/vad.py`: Silero/WebRTC VAD on 16kHz PCM16 frames with adaptive noise floor, 650ms EOU silence trigger, and 15s max-silence timeout.
> 3. `src/voice/asr.py`: In-memory `io.BytesIO` WAV → async Groq `whisper-large-v3-turbo`, English/Hinglish support, fixed `quality_check` accepting single-word intents (`yes`, `no`, `ok`, `haan`, `nahi`, `sure`, `stop`, `help`).
> 4. `src/voice/tts.py`: Streaming sentence-chunked TTS yielding audio bytes asynchronously (cancellable `asyncio.Task` for barge-in).
> 5. `src/voice/state_machine.py` & `src/voice/guardrails.py`: Unified stages, full `(agent, user)` history, fixed `escalate=True` for `distressed`/`dispute`, accurate turn counter, templated fast opening (`<600ms` TTFA), prompt-injection isolation, allowlisted facts + single regeneration on guardrail hit.
> 6. `src/voice/session.py` (`VoiceSession`) & `src/voice/twilio_adapter.py` (`TwilioMediaStreamsAdapter`).
> 7. Write `tests/unit/test_voice_session.py` testing single-word `"yes"` confirmation, `distressed` escalation = `True`, barge-in TTS task cancellation, text-turn fallback, and concurrency isolation of 2 simultaneous sessions.

**Wave 2 Gate:** All Wave 2 unit/integration tests pass with zero warnings/leaks.

---

### Wave 3 — Launch 2 Workers in Parallel

#### Worker 3A: `api-gateway`
> **Brief:** Read `docs/LLD.md` (§8). Build the clean modular FastAPI gateway (`src/api/`):
> 1. `src/api/main.py`: FastAPI `lifespan` initializing & cleanly closing Postgres pool, Cassandra singleton session, Redis async client, Kafka producer, EWS `ScorerService`, and LangGraph `AsyncPostgresSaver`. Strict CORS from `CORS_ORIGINS`, structured exception handlers (never HTTP 200 error objects!), correlation ID middleware, Prometheus `/metrics`.
> 2. `src/api/auth.py` & `routes/auth.py`: JWT login/refresh/me + `require_role(Role.ANALYST | APPROVER | ADMIN)` dependency; extract actor strictly from verified JWT.
> 3. `src/api/sse.py`: Async `redis.asyncio` Pub/Sub fan-out hub (bounded clients, 15s heartbeat, zero DB queries per tick).
> 4. Implement all route modules in `src/api/routes/{health,ingest,dashboard,customers,approvals,voice}.py` matching LLD §8 exactly. Ensure `/customers/{id}/journey` is 100% read-only; `/approvals/{id}/approve` resumes LangGraph; `POST /api/voice/sessions` atomically locks `APPROVED → IN_PROGRESS` and mints scoped `ws_token`; `WS /ws/voice/{session_id}` streams `VoiceSession`.
> 5. Write `tests/integration/test_api_contracts.py` covering RBAC enforcement, concurrent double-approve race (one `200`, one `409`), voice session rejects `PENDING`/`REJECTED`, and What-If endpoint latency/output.

#### Worker 3B: `fe-core`
> **Brief:** Read `docs/LLD.md` (§9.1). Build the peak enterprise frontend foundation in `frontend/`:
> 1. Update `frontend/package.json` (add `@tanstack/react-query`, `vitest`, `@testing-library/react`, `jsdom`, `test` script).
> 2. `frontend/src/styles/tokens.css`: Quiet-precision enterprise fintech design system (light + dark mode tokens, single Indigo/Cobalt accent, semantic Low/Medium/High surfaces, `Inter` + `JetBrains Mono` with `tabular-nums`, `prefers-reduced-motion`).
> 3. `frontend/src/api/`: Typed client (`ApiError`, `AbortController`, JWT Bearer + auto-refresh, zero hardcoded `localhost` URLs), TypeScript types strictly mirroring backend Pydantic schemas, React Query hooks.
> 4. `frontend/src/auth/`: `AuthContext`, sleek Login screen (with quick dev role-switcher hint for local dev), RBAC UI guards.
> 5. `frontend/src/realtime/`: Single `LiveStreamContext` (relative `/api/stream` with exponential backoff & event dedup — never mounted before auth!) and `useVoiceSocket` hook (`AudioWorklet` 16kHz PCM16 mic capture, Web Audio streaming playback queue, `audio_clear` barge-in flush, real wall-clock timer, text-turn helper).
> 6. `frontend/src/components/`: `AppShell`, `TopNav`, `MobileDrawer`, `ErrorBoundary`, `RiskBadge`, `ShapWaterfall`, `AttentionHeatmap`, `StageTrailInspector`, `ConfirmDialog` (accessible Escape/focus-trap modal), `EmptyState`, `ErrorBanner`.
> 7. `frontend/src/App.tsx`: 6 clean routes (`/`, `/watchlist`, `/customers/:id`, `/approvals`, `/voice/:sessionId`, `/models`) + 404 fallback + lazy Suspense chunks.

**Wave 3 Gate:** `pytest tests/integration/test_api_contracts.py -v` AND `cd frontend && npm run build` both pass.

---

### Wave 4 — Launch 2 Frontend Workspace Workers in Parallel

#### Worker 4A: `fe-ops`
> **Brief:** Read `docs/LLD.md` (§9.2 #1, #2, #6). Implement:
> 1. `LiveOps.tsx` (`/`): Replay controls, live Kafka/EWS/Agent stream table, clickable **11-Stage Pipeline Trace Inspector**, and real-time shock/high-risk rail.
> 2. `Watchlist.tsx` (`/watchlist`): Real KPI strip (from `/api/dashboard/stats`), real Shock × Geography matrix (from `/api/dashboard/shocks`), server-paginated sortable/filterable customer table with week-over-week risk deltas.
> 3. `ModelReport.tsx` (`/models`): Model comparison table, ROC/PR curves, calibration reliability diagram (`ECE 0.0039`), AUC-by-week chart, cost-matrix tiers, and Rule Prefilter vs LightGBM Cascade ablation.
>
> **Strict Rule:** Zero `Math.random()`, zero hardcoded KPI fallbacks (`|| 42`), zero `as any`.

#### Worker 4B: `fe-workflows`
> **Brief:** Read `docs/LLD.md` (§9.2 #3, #4, #5). Implement:
> 1. `Customer360.tsx` (`/customers/:id`): Compliance flag strip + calibrated score header + 4 tabs (**Risk & Explainability** with real Cassandra trajectory + TreeSHAP waterfall + AttnGRU heatmap, **What-If Simulator** with live sliders & relief presets, **Agentic Case & Journey** with Counterfactual Relief table + read-only timeline replay, **Transaction Intelligence** wired to EWS preview).
> 2. `Approvals.tsx` (`/approvals`): All real status tabs (`PENDING_APPROVAL` … `HARD_STOPPED`, `ALL`) + **Audit Log** tab, editable outreach modal with confirmation, disabled pending states, inline error banners, Retry button for `FAILED`, Launch Voice Studio action for approved voice cases.
> 3. `VoiceStudio.tsx` (`/voice/:sessionId`): Mic permission flow, live Canvas waveform, VAD/PTT toggle, Barge-In indicator, Mute & Hang Up, real-time transcript with intent/stage/latency pills, built-in **Text-Turn input**, post-call summary with real duration, and working `/approvals` back navigation.
>
> **Strict Rule:** Zero `Math.random()`, zero `window.alert()`, zero `as any`.

**Wave 4 Gate:** `cd frontend && npm run build && npm run lint && npm test` passes with zero errors.

---

### Wave 5 — `verifier-e2e` (Final Cleanup & Full-Stack Verification)
> **Brief:**
> 1. Delete all legacy files listed in `docs/LLD.md` §1 (`app/`, `db/`, `graph/`, `pipeline/*.py|sql|cql`, `voice_agent/`, `txn_intelligence/`, `temp_user_audio.wav`, old frontend pages).
> 2. Update `run_demo.sh` and `README.md` to accurately reflect the enterprise KRaft Kafka + Cassandra + Postgres + Redis + EWS + LangGraph + WebSocket Voice + Nginx stack.
> 3. Run full end-to-end verification:
>    - `docker compose up --build -d` (all 10 services healthy)
>    - Trigger Kafka replay of 25 held-out customers → verify Cassandra DESC 12w reads, Postgres predictions, LangGraph `interrupt()` pending approvals, and SSE live events
>    - Approve 1 WhatsApp case (verify Dispatch Worker transitions `APPROVED → IN_PROGRESS → EXECUTED` and updates Audit Log) and 1 Voice case (verify WebSocket voice session completes 2 turns via text/audio, handles single-word `"yes"`, persists transcript & real duration, transitions to `EXECUTED`)
>    - Run full `pytest` suite and `frontend` build/lint/test suite.
