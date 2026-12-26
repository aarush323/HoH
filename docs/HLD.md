# Early Signal (HoH v2) — Enterprise High-Level Design (HLD)

> **Status:** Architecture Specification (Approved Baseline)
> **Companions:** [LLD.md](./LLD.md) (exact schemas, wire protocols, code contracts) · [SWARM_PLAN.md](./SWARM_PLAN.md) (wave-based DeepSeek parallel execution briefs)
> **ML Lineage:** Incorporates the validated causal ML architecture from `prathameshk421/delinquency-ews` (LightGBM + Causal Attention-GRU + History-Aware Calibrated Stacker; holdout `AUC-ROC 0.941`, `AUC-PR 0.781`, `ECE 0.0039`).

---

## 1. Executive Objective & Design Tenets

Upgrade `HoH` from a single-node hackathon prototype into an **enterprise-grade, event-driven Pre-Delinquency Early Warning & Agentic Intervention Platform** suitable for retail banking risk operations.

### Non-Negotiable Engineering Tenets
1. **Single Source of Truth Everywhere:** One PostgreSQL migration source (Alembic), one Cassandra CQL schema, one Kafka event envelope schema, one `interventions` state machine, one `domain/policy.py` enum/threshold contract, one brand identity (**Early Signal**).
2. **True Event-Driven Topology (No HTTP Boomerang):** Kafka consumers own persistence, scoring, and downstream event emission directly. Consumers *never* make synchronous HTTP callbacks into the FastAPI web tier.
3. **Right Database for Each Access Pattern:**
   - **Apache Kafka (KRaft):** Durable, replayable, partitioned event backbone with dead-letter queues (DLQ) and manual post-commit offsets.
   - **Apache Cassandra 4.1:** High-throughput, append-friendly time-series **Feature & Telemetry Store** partitioned by `customer_id` and clustered `observation_week DESC` for O(1) latest-N sequence window reads.
   - **PostgreSQL 16:** ACID **OLTP System of Record** for customer profiles, compliance flags, latest risk snapshots, unified intervention/approval state machine, LangGraph durable checkpoints, voice sessions, RBAC users, and immutable audit trails.
   - **Redis 7.2:** Versioned hot-read cache (`risk:{customer_id}:{week}:{model_ver}`), atomic idempotency/dedup locks, and async Pub/Sub fan-out to stateless API instances.
4. **Zero-Fake-Data Policy:** Every metric, chart, risk trajectory, SHAP factor, geography, and status rendered in the UI traces directly to real persisted data or explicitly shows an honest empty/unavailable state. No `Math.random()`, no silent mock-score fallback on production paths, no hardcoded KPI constants.
5. **Deterministic Policy First, Bounded Agency Second:** Compliance hard-stops, eligibility, and channel policy are pure, unit-tested deterministic Python. LLMs/LangGraph are reserved for high-value reasoning: stress diagnosis, **counterfactual relief simulation** (via EWS What-If scoring), personalized outreach drafting, and real-time voice dialogue—all constrained by Pydantic structured outputs and durable human-in-the-loop (HITL) `interrupt()` gates.
6. **Edge-Native Real-Time Voice:** Zero server microphone/speaker dependencies (`sounddevice`/`pygame` deleted). Audio capture and playback live in the browser (`AudioWorklet` + Web Audio API over bidirectional WebSocket) or telephony gateway (`TwilioMediaStreamsAdapter`), with real streaming LLM → chunked TTS and barge-in.

---

## 2. Enterprise System Topology

```mermaid
flowchart TB
    subgraph Edge["Client & Edge Layer"]
        Browser["React + Vite Enterprise Console\n(Live Ops · Watchlist · Customer 360 · Approvals · Voice · Models)"]
        Nginx["Nginx Reverse Proxy\n(Static Bundle + /api REST/SSE + /ws Upgrade)"]
        TwilioIn["Twilio WhatsApp / Media Streams\n(Optional Telephony Adapter)"]
        Browser <-->|HTTPS / SSE / WSS| Nginx
    end

    subgraph WebTier["Stateless API Tier (FastAPI — Multi-Worker)"]
        API["FastAPI Service (api)\nRBAC JWT Auth · Pydantic v2 · Async SSE · WS Voice Engine"]
        Nginx <--> API
        TwilioIn <-->|Webhook / WSS| API
    end

    subgraph EventBus["Apache Kafka (KRaft Mode — Zero Zookeeper)"]
        T1[["telemetry.weekly.raw\n(key: customer_id)"]]
        T2[["risk.scored\n(key: customer_id)"]]
        T3[["interventions.events\n(key: customer_id)"]]
        DLQ[["predelinquency.dlq\n(failed envelopes + stacktrace)"]]
    end

    subgraph Workers["Containerized Async Worker Tier"]
        Replay["Telemetry Replay / Producer Service\n(CSV or Live Core-Banking Feed)"]
        W1["Scoring Worker (scoring-worker)\n1. Upsert Cassandra DESC Feature Store\n2. Read latest 12w window (O(1) seek)\n3. Run EWS Scorer (LGB + AttnGRU + Calib)\n4. Upsert PG model_predictions\n5. Produce risk.scored + Redis PubSub"]
        W2["Agentic Case Worker (agent-worker)\n1. Deterministic Policy & Compliance Gate\n2. LangGraph + Counterfactual What-If Tool\n3. Persist Stress Context + HITL interrupt()\n4. Produce interventions.events + Redis PubSub"]
        W3["Dispatch Worker (dispatch-worker)\n1. Consume APPROVED events\n2. Execute WhatsApp / Email adapters\n3. Update PG status + Audit Log"]
    end

    subgraph Stores["Polyglot Persistence Tier"]
        Cas[("Apache Cassandra 4.1\nTime-Series Feature Store\n(CLUSTERING ORDER BY week DESC)\n· weekly_feature_snapshots\n· raw_transactions_by_customer\n· score_traces_by_customer")]
        PG[("PostgreSQL 16\nOLTP System of Record\n· users / rbac\n· customers (+ compliance flags)\n· model_predictions + shap\n· interventions (single state machine)\n· langgraph_checkpoints\n· voice_sessions + audit_events")]
        Redis[("Redis 7.2\n· Async Pub/Sub (SSE fan-out)\n· Versioned Score Cache\n· Distributed Idempotency Locks")]
    end

    subgraph AI["AI & ML Services"]
        EWS["EWS ML Bundle (in-process)\nLightGBM + Causal AttnGRU\nHistory-Aware Stacker + Platt Calib\nTreeSHAP + Integrated Gradients"]
        LLM["LLM Gateway\nGroq -> Cerebras -> Template Fallback\n(Structured Output + Retries + Timeouts)"]
        VoiceAI["Voice Pipeline\nSilero VAD · Groq Whisper Turbo\nStreaming LLM · Sentence-Chunked TTS"]
    end

    Replay -->|Idempotent Produce| T1
    API -->|POST /api/ingest| T1
    T1 --> W1
    W1 -.->|On Exhausted Retry| DLQ
    W1 <--> Cas
    W1 --> EWS
    W1 --> PG
    W1 --> Redis
    W1 --> T2

    T2 --> W2
    W2 -.->|On Exhausted Retry| DLQ
    W2 <--> PG
    W2 <-->|What-If Tool| EWS
    W2 <--> LLM
    W2 --> Redis
    W2 --> T3

    API <-->|Reads, What-If, HITL Resume| PG
    API <-->|Historical Telemetry| Cas
    API <-->|Async Pub/Sub + Cache| Redis
    API -->|On Approve (non-voice)| T3
    API <-->|What-If / Model Report| EWS
    API <--> VoiceAI

    T3 --> W3
    W3 -.->|On Exhausted Retry| DLQ
    W3 --> PG
    W3 --> Redis
```

---

## 3. Core Architectural Flows

### 3.1 End-to-End Ingestion → Scoring → Agentic HITL → Execution

```mermaid
sequenceDiagram
    autonumber
    participant Feed as Core Banking / Replay Producer
    participant K as Kafka (KRaft)
    participant SW as Scoring Worker
    participant Cas as Cassandra (DESC Store)
    participant PG as PostgreSQL
    participant AW as Agentic Worker (LangGraph)
    participant R as Redis Pub/Sub
    participant UI as Risk-Ops Console (SSE)
    participant Ops as Approver (RBAC)

    Feed->>K: Produce TelemetryEvent -> telemetry.weekly.raw (key=customer_id)
    K->>SW: Poll batch (enable_auto_commit=False)
    SW->>Cas: Prepared UPSERT weekly_feature_snapshots (customer_id, week)
    SW->>Cas: Prepared SELECT latest 12 weeks (ORDER BY week DESC LIMIT 12)
    SW->>SW: EWS Scorer (LGB + AttnGRU + Stacker + Calib + TreeSHAP + IG)
    SW->>PG: Transactional UPSERT customers, model_predictions, shap_explanations
    SW->>Cas: Async INSERT score_traces_by_customer (11-stage timing trail)
    SW->>K: Produce RiskScoredEvent -> risk.scored
    SW->>R: PUBLISH sse:live (lightweight delta event)
    SW->>K: Commit offset

    R-->>UI: SSE delta updates Live Ops & Watchlist instantly

    K->>AW: Consume RiskScoredEvent (tier >= MEDIUM)
    AW->>PG: Load real customer compliance flags (fraud, legal_npa, kyc_lapsed, restructuring)
    AW->>AW: PolicyEngine.evaluate() — deterministic hard-stops & eligible offers
    alt Hard-stop triggered
        AW->>PG: Insert intervention (status=HARD_STOPPED) + audit_event
    else Eligible for intervention
        AW->>AW: LangGraph invoke(thread_id="case:{cid}:{week}")
        AW->>AW: Tool call: simulate_relief_what_if() -> EWS Scorer quantifies risk delta
        AW->>AW: Structured LLM call -> stress_narrative, recommended_offer, personalized_copy
        AW->>PG: LangGraph Postgres Checkpointer saves state & hits interrupt()
        AW->>PG: Upsert interventions (status=PENDING_APPROVAL, graph_thread_id)
        AW->>R: PUBLISH sse:live (approval_created)
    end
    AW->>K: Commit offset

    Ops->>UI: Reviews case, counterfactual risk drop, edits copy if needed -> clicks Approve
    UI->>PG: POST /api/approvals/{id}/approve (atomic PENDING_APPROVAL -> APPROVED)
    Note over UI,PG: LangGraph resumes checkpoint with operator approval payload
    alt Channel is WhatsApp or Email
        PG->>K: Produce InterventionApprovedEvent -> interventions.events -> Dispatch Worker
    else Channel is Voice
        UI->>Ops: Opens Browser Voice Studio (/voice/{session_id})
    end
```

### 3.2 Real-Time Browser Voice Session (Bidirectional WebSocket + Barge-In)

```mermaid
sequenceDiagram
    autonumber
    participant Ops as Operator / Customer Browser
    participant API as FastAPI Voice Gateway
    participant PG as PostgreSQL
    participant VAD as Silero VAD + Buffer
    participant ASR as Groq Whisper Turbo
    participant Agent as Voice State Machine + LLM
    participant TTS as Streaming Sentence-Chunked TTS

    Ops->>API: POST /api/voice/sessions {intervention_id} (JWT Auth)
    API->>PG: Atomic UPDATE interventions SET status='IN_PROGRESS' WHERE id=:id AND status='APPROVED'
    API->>PG: INSERT voice_sessions (session_id, status='ACTIVE')
    API-->>Ops: 201 {session_id, ws_token, max_turns}

    Ops->>API: WSS /ws/voice/{session_id}?token=...
    API->>TTS: Stream personalized templated opening (<600ms TTFA, 0 LLM wait)
    TTS-->>Ops: Binary audio chunks + JSON agent_text_delta (played via Web Audio API)

    loop Turn Loop (until RESOLVED / ESCALATED / HANGUP / max_turns)
        Ops->>API: Binary PCM16 16kHz frames (AudioWorklet) OR JSON {type: "text_turn"}
        API->>VAD: Frame energy + Silero speech probability
        opt Barge-in detected while TTS playing
            VAD->>TTS: Cancel active TTS task immediately
            API-->>Ops: JSON {type: "audio_clear"} (browser flushes playback buffer)
        end
        VAD->>ASR: End-of-utterance (adaptive silence threshold) -> in-memory WAV BytesIO
        ASR-->>API: Transcript + confidence
        API-->>Ops: JSON {type: "user_transcript_final", text, turn}
        API->>Agent: Classify + grounded response (full agent+user history, single-word intents allowed)
        Agent->>Agent: Guardrail check (regenerate once on violation)
        Agent->>TTS: Stream response sentences as tokens arrive
        TTS-->>Ops: Chunked audio frames + JSON events (stage, intent, latencies)
    end

    API->>PG: Persist transcript, latency metrics, outcome, escalate flag
    API->>PG: Atomic UPDATE interventions SET status='EXECUTED' (or 'FAILED' on error)
    API-->>Ops: JSON {type: "call_ended", outcome, duration_sec, turns_taken}
```

---

## 4. Enterprise Infrastructure & Service Architecture

### Container Topology (`docker-compose.yml`)
Every component runs containerized with healthchecks, resource limits, rotated JSON logs, and non-root application users; all internal host ports bind to `127.0.0.1` and only the frontend edge (`3000:8080`) is publicly exposed:

| Service | Image / Build | Purpose | Ports (Container / Host Binding) |
|---|---|---|---|
| `kafka` | `confluentinc/cp-kafka:7.7.x` (KRaft) | Event backbone (`telemetry.weekly.raw`, `risk.scored`, `interventions.events`, `predelinquency.dlq`) — **no Zookeeper** | `9092` internal / `127.0.0.1:9093` host |
| `cassandra` | `cassandra:4.1` | Time-series feature store (`CLUSTERING ORDER BY observation_week DESC`) | `9042` / `127.0.0.1:9042` |
| `postgres` | `postgres:16-alpine` | OLTP system of record + LangGraph checkpointer + RBAC | `5432` / `127.0.0.1:5433` |
| `redis` | `redis:7.2-alpine` | Async Pub/Sub SSE bus, versioned risk cache, dedup/idempotency; AOF `everysec`, `maxmemory 256mb`, `noeviction` | `6379` / `127.0.0.1:6379` |
| `migrator` | `Dockerfile.backend` (multi-stage, non-root, caps dropped) | Runs Alembic Postgres migrations, Cassandra CQL migrations, and idempotent Kafka topic creation (`partitions=6`, retention configs) before workers/API boot | — |
| `api` | `Dockerfile.backend` (multi-stage, non-root, caps dropped) | FastAPI REST + SSE + WebSocket Voice Gateway + EWS What-If + Auth; trusts loopback edge proxy headers | `8000` / `127.0.0.1:8000` |
| `scoring-worker` | `Dockerfile.backend` (non-root, caps dropped) | Consumes `telemetry.weekly.raw` → Cassandra + EWS Scorer + Postgres → `risk.scored` | Health + metrics `9101` / `127.0.0.1:9101` |
| `agent-worker` | `Dockerfile.backend` (non-root, caps dropped) | Consumes `risk.scored` → PolicyEngine + LangGraph HITL → `interventions.events` | Health + metrics `9102` / `127.0.0.1:9102` |
| `dispatch-worker` | `Dockerfile.backend` (non-root, caps dropped) | Consumes `interventions.events` (`APPROVED`) → Twilio WhatsApp / Email adapters | Health + metrics `9103` / `127.0.0.1:9103` |
| `frontend` | `Dockerfile.frontend` (multi-stage Node → `nginx-unprivileged` UID 101) | **Only public listener** (`3000:8080`): non-root Vite bundle + Nginx `/api/*` (SSE buffering off, upstream keepalive) + `/ws/*`; owns CSP/security headers; `/metrics` returns 404; caps dropped, `no-new-privileges` | `8080` / `3000` |

Every long-running service (`kafka`, `cassandra`, `postgres`, `redis`, `api`, the three workers, `frontend`) uses `restart: unless-stopped`, an explicit `stop_grace_period` sized for clean shutdown, and a service healthcheck (`api` probes `/api/health`; workers probe their `HealthServer` `/health` endpoints; `migrator` is a one-shot `restart: "no"` job gated by `service_completed_successfully`). Services omit fixed `container_name` values; the Compose project name (`COMPOSE_PROJECT_NAME`, default `early-signal`) and every loopback host port (`*_HOST_PORT`, defaults shown above) are env-overridable so parallel Loadline/Compose projects can isolate project names and ports while service DNS names stay stable in-network. Uvicorn runs with a 25s graceful-shutdown timeout inside the API's 30s stop window so SSE/WebSocket connections drain cleanly.

Additionally, every service declares `deploy.resources.limits` (CPU + memory) and inherits `x-logging` JSON-file rotation (`max-size: 10m`, `max-file: 3`, 10 services total) to prevent noisy-neighbor CPU/memory exhaustion and unbounded container log growth. Redis persists AOF with `appendfsync everysec` and refuses eviction (`noeviction`) because silent eviction of idempotency, rate-limit, replay-dedup, or SSE keys would corrupt safety guarantees; capacity should be sized rather than allowing silent key loss.

### Runtime Resilience & Health Semantics
- **Kafka producer startup** is atomic: a failed `AIOKafkaProducer.start()` stops the candidate and leaves the wrapper unstarted/retryable instead of caching a half-started client. The API readiness probe always includes Kafka, and route-time producer access can retry lazy startup after a boot-time failure.
- **Kafka worker poll loop** catches transient `getmany()`/broker failures, increments `kafka_poll_failures_total{worker,error_type}`, records consecutive failures, sleeps with jittered exponential backoff disabled immediately on stop, and recreates owned consumers after `KAFKA_CONSUMER_RECONNECT_FAILURES` (`kafka_consumer_reconnects_total{worker,outcome}`). Successful polls log recovery and reset degradation.
- **Health vs readiness** — workers report `starting`/`ok`/`degraded`/`stopping` with `poll_failures`, `consecutive_poll_failures`, `consumer_reconnects`, `last_poll_error_type`, and `last_poll_error_at`. `/health`/`/healthz` remain liveness `200`; `/ready`/`/readyz` return `503` unless `status == ok`, so orchestrators can stop routing work without killing a recovering pod.
- **Cassandra initialization** is atomic: failed connect or statement preparation shuts down the newly created cluster before re-raising, and only assigns session/prepared state after full success, preventing leaked connections on retries.
- **External dependency circuit breaking (`src/core/resilience.py`)** — a shared thread-safe three-state breaker (`CLOSED → OPEN → HALF_OPEN`) guards LLM providers, Twilio WhatsApp, Resend/SMTP email, and Groq Whisper ASR. Defaults are `CIRCUIT_BREAKER_FAILURE_THRESHOLD=5`, `CIRCUIT_BREAKER_RECOVERY_TIMEOUT_SECONDS=30`, and `CIRCUIT_BREAKER_HALF_OPEN_MAX_CALLS=1`. ASR clients share a process-wide breaker keyed by API base so per-call sessions cannot amplify an outage. LLM gateways trip per provider and fail over immediately to the next provider/template with `reason="circuit_open"` instead of sleeping through retries.
- **Bounded connector delivery** — WhatsApp/Resend/SMTP enforce `CONNECTOR_TIMEOUT_SECONDS=15`, `CONNECTOR_MAX_RETRIES=2`, and jittered backoff bounded by `CONNECTOR_BACKOFF_BASE_SECONDS=0.25` / `CONNECTOR_BACKOFF_MAX_SECONDS=2.0`. Only timeouts, transport failures, and HTTP `408/425/429/5xx` retry; other 4xx responses fail immediately as provider-reachable. Resend sends `Idempotency-Key` derived from the deterministic intervention dispatch key.
- **AIOps workflow bounds** — `AgenticCaseWorkflow` wraps `graph.ainvoke` in `asyncio.wait_for` using `AGENT_WORKFLOW_TIMEOUT_SECONDS=45` and raises structured `WorkflowTimeoutError`; node wrappers record duration/outcome and failure metrics while preserving deterministic policy hard-stops and `interrupt()` HITL resume semantics.
- **Bounded MLOps inference** — `ScorerService` uses a `BoundedSemaphore` (`EWS_INFERENCE_MAX_CONCURRENCY=8`, `EWS_INFERENCE_ACQUIRE_TIMEOUT_SECONDS=5`) around the warm cached model pipeline, raising `InferenceOverloadedError` (mapped to API `503`) instead of unbounded CPU contention; request/outcome and 11-stage histograms plus an in-flight gauge expose serving health.
- **Service-mesh boundary** — this repository targets a single-host Compose private bridge network: Nginx is the only public listener, internal service ports bind `127.0.0.1`, and health/readiness endpoints separate liveness from dependency readiness. It does **not** ship Istio/Envoy sidecars; multi-host or Kubernetes deployments should attach a service mesh/L7 load balancer and keep these endpoint, timeout, circuit-breaker, and metrics contracts. Kafka uses idempotent producer `acks=all`, compression, manual-commit consumers, replication-factor configuration for multi-broker clusters, and managed retention/DLQ topics; PostgreSQL uses async pooling with `pool_pre_ping`, recycle, connect/command timeouts, and `statement_timeout`; Redis uses socket timeouts/keepalive, AOF `everysec`, and `noeviction`.

---

## 5. Non-Functional Requirements & Enterprise SLAs

### Performance & Latency Budgets
| Path | Target p50 | Target p95 | Mechanism |
|---|---|---|---|
| `scoring-worker` per customer-week (Cas write + 12w read + LGB + AttnGRU + SHAP/IG + PG upsert) | `< 65 ms` | `< 140 ms` | Prepared CQL DESC seek, `OMP_NUM_THREADS=1`, cached booster & `AttnGRU`, LightGBM native `pred_contrib=True` |
| `POST /api/score/what-if` (live interactive simulation) | `< 45 ms` | `< 100 ms` | In-memory `Scorer`, optional `explain_seq=False` fast toggle |
| `agent-worker` case analysis (Policy + What-If tool + 1 structured LLM call) | `< 1.8 s` | `< 4.0 s` | Collapsed 1-2 structured LLM calls (down from 3 sequential), Groq/Cerebras fast inference, async worker off API loop |
| Voice Agent time-to-first-audio (opening) | `< 500 ms` | `< 900 ms` | Deterministic personalized opening template (drops wasted `strategy.build` LLM call) + streaming TTS |
| Voice Agent turn-to-turn response (EOU → first TTS audio byte) | `< 1.1 s` | `< 2.0 s` | In-memory `whisper-large-v3-turbo` + streaming Groq LLM → sentence-chunked TTS |
| SSE fan-out per connected dashboard client | `< 20 ms` | `< 50 ms` | Async `redis.asyncio` Pub/Sub broadcasting delta JSON (0 Postgres queries per client per tick) |

### Reliability, Security & Observability
- **Delivery Semantics:** At-least-once Kafka processing with **idempotent storage upserts** (`(customer_id, observation_week)` PKs in Cassandra & Postgres; deterministic `idempotency_key` on external channel dispatches). Poison pills fail after 3 exponential backoff attempts to `predelinquency.dlq` without blocking partition progress. Worker poll failures use bounded jittered exponential backoff, automatic owned-consumer reconnect, degraded readiness, and graceful drain; failed producer/Cassandra initialization cleans up candidates atomically.
- **RBAC Security Model:**
  - JWT access + refresh tokens (`HS256`/`RS256` from env secret) with 3 roles:
    - `ANALYST`: Read dashboards/customers/models, run What-If simulations, trigger telemetry replay in dev/staging.
    - `APPROVER`: All `ANALYST` permissions + approve/reject/edit pending interventions + initiate/manage Voice sessions.
    - `ADMIN`: All permissions + manage policy config, user roles, replay/DLQ inspection.
  - Principal (`user_id`, `role`, `email`) stamped automatically from verified JWT onto every `approved_by`/`rejected_by`/`audit_events` record (never trusted from request body!).
  - Strict CORS allowlist from `CORS_ORIGINS` env var; rate-limiting middleware on auth and expensive mutation/what-if endpoints.
- **Observability:**
  - `structlog` JSON logging with `correlation_id` propagated from Kafka message headers → workers → Postgres audit log → HTTP responses.
  - Real `/api/health` & `/api/ready` endpoints checking Postgres, Cassandra, Redis, Kafka broker metadata (always registered; lazy producer retry supported), and loaded ML bundle version.
  - Prometheus `/metrics` endpoint on API & workers (scoring latency histogram, DLQ counter, poll failure/reconnect counters, circuit-breaker state/transition/rejection metrics, LangGraph run/node duration and node failure metrics, inference request/stage latency and in-flight gauge, LLM fallback counter, active WebSocket voice sessions, per-turn voice ASR/LLM/TTS latency); public Nginx rejects `/metrics` on the edge while internal metrics bind loopback-only. Worker `HealthServer` exposes `/health` (liveness), `/ready` (`503` while degraded), and `/metrics`.
- **Production Hardening & Latency Boundaries:**
  - **Edge proxy trust:** Nginx overwrites `X-Forwarded-For` with `$remote_addr` on `/api` and `/ws`, Uvicorn runs `--proxy-headers --forwarded-allow-ips * --no-server-header`, and only the frontend edge is exposed publicly; rate-limit identity and logs see the real client IP.
  - **Edge security:** shared `nginx/security-headers.inc` CSP/security headers on every location with `add_header`, server tokens off, 4 MB body cap, immutable hashed assets + no-cache index, SSE `proxy_buffering off`/`X-Accel-Buffering no`.
  - **Runtime isolation:** backend services and the frontend edge (`nginx-unprivileged`, UID/GID 101) run non-root with `cap_drop: [ALL]` and `no-new-privileges`; backend image is multi-stage with no compiler toolchain or dataset CSVs in runtime. Every service has CPU/memory limits and rotated JSON logs.
  - **Container lifecycle:** long-running services restart `unless-stopped` with explicit `stop_grace_period`; graceful shutdown drains Kafka in-flight work and commits offsets before exit, and Uvicorn bounds API shutdown at 25s. Worker `/health` endpoints on ports 9101–9103 validate worker liveness and `/ready` reflects poll-loop degradation; `.env.example` parses through the canonical `Settings` model, Compose backend env keys are checked against `Settings`, and worker healthcheck ports are guarded against `Settings` defaults. Redis uses AOF durability with `noeviction`, all services enforce resource limits and log rotation, and the frontend runs unprivileged on an internal `8080` port.
  - **Hot-path shaping:** dashboard `full_snapshot` is one SQL statement over shared metric fragments (~2.2x lower measured latency); watchlist fetches page and total in one query via `count(*) OVER ()`; independent customer-detail/journey reads run concurrently; synchronous ML/Cassandra work is offloaded from the event loop.
  - **Architecture enforcement:** `tests/unit/test_architecture.py`, `tests/support.py`, and `tests/unit/test_repo_latency.py` guard layer direction, canonical helpers/fixtures, deployment exposure/headers, and SQL query-shape regressions.
