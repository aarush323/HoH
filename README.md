# Early Signal (HoH v2)

Enterprise pre-delinquency early-warning and agentic intervention platform.

Streams weekly customer telemetry through Kafka, persists time-series feature windows in Cassandra and state/system-of-record data in PostgreSQL, scores risk with a calibrated Attention-GRU + LightGBM stacker, explains drivers with TreeSHAP + Integrated Gradients, routes interventions through a deterministic compliance PolicyEngine and LangGraph human-in-the-loop workflow, and executes outreach over WhatsApp/Email and a browser-native WebSocket voice agent.

## Architecture

```text
browser (React SPA)
  │  REST + SSE + WebSocket (Nginx reverse proxy)
  ▼
api (FastAPI) ── PostgreSQL (OLTP, RBAC, LangGraph checkpoints)
  │           ├─ Cassandra (12w feature windows, score traces, raw txns)
  │           ├─ Redis (SSE Pub/Sub, versioned risk cache, replay dedup)
  │           └─ Kafka producer (ingest / replay)
  ▼
Kafka KRaft
  ├─ telemetry.weekly.raw ─▶ scoring-worker ─▶ Cassandra + EWS scorer ─▶ risk.scored + Redis Pub/Sub
  ├─ risk.scored ─────────▶ agent-worker   ─▶ PolicyEngine + LangGraph interrupt ─▶ interventions.events
  └─ interventions.events ─▶ dispatch-worker ─▶ ChannelExecutor (WhatsApp/Email) + audit
```

Container services: `kafka`, `cassandra`, `postgres`, `redis`, `migrator` (one-shot Alembic + CQL + topics + RBAC seed), `api`, `scoring-worker`, `agent-worker`, `dispatch-worker`, `frontend`.

## Runtime resilience and deployment hardening

- **Fault-tolerant Kafka workers** — manual commits, retry/DLQ routing, transient poll failures handled with jittered exponential backoff (`KAFKA_POLL_ERROR_BACKOFF_MS`, `KAFKA_POLL_ERROR_MAX_BACKOFF_MS`), owned-consumer recreation after `KAFKA_CONSUMER_RECONNECT_FAILURES`, stop-aware sleeps, and graceful drain.
- **Separate liveness and readiness** — worker `HealthServer` serves `/health`/`/healthz` (liveness) and `/ready`/`/readyz` (`503` while degraded/starting/stopping); API `/api/ready` always includes Kafka even after a boot-time producer failure and retries producer start lazily.
- **Atomic initialization** — Kafka producer start and Cassandra cluster/statement preparation clean up failed candidates so retries do not leak clients; metrics track poll failures and reconnects.
- **Durable Redis** — AOF (`appendonly yes`, `appendfsync everysec`) with `maxmemory-policy noeviction` so idempotency, rate-limit, replay-dedup, and SSE state keys are never silently evicted.
- **Circuit breakers at external boundaries** — shared thread-safe `CLOSED → OPEN → HALF_OPEN` breakers protect LLM providers, Twilio/Resend/SMTP connectors, and Groq Whisper ASR; fail-fast rejections and state transitions are exported as Prometheus metrics and configurable via `CIRCUIT_BREAKER_*` settings.
- **Bounded connector delivery** — WhatsApp, Resend, and SMTP calls enforce timeouts, bounded jittered retries only on transient timeouts/408/425/429/5xx, immediate failure on 4xx, and deterministic dispatch idempotency (including Resend `Idempotency-Key`).
- **AIOps workflow bounds** — LangGraph case runs have a per-run deadline (`AGENT_WORKFLOW_TIMEOUT_SECONDS`), instrumented node/run duration and failure metrics, and structured timeout errors while preserving deterministic policy gates and `interrupt()` HITL semantics.
- **Bounded MLOps inference** — EWS scoring runs through a concurrency semaphore (`EWS_INFERENCE_MAX_CONCURRENCY` / `EWS_INFERENCE_ACQUIRE_TIMEOUT_SECONDS`) with fail-fast overload errors, request/stage latency histograms, and an in-flight gauge; model warmup and fast paths remain intact.
- **Hardened containers** — per-service CPU/memory limits, JSON log rotation (`10m`, 3 files), and a non-root unprivileged Nginx edge (`nginx-unprivileged:1.27-alpine`, UID/GID 101, internal port `8080`, `cap_drop: ALL`, `no-new-privileges`); only the frontend edge is published publicly.
- **Service-mesh boundary** — this Compose deployment is a single-host private bridge network with the hardened Nginx edge as the only public listener and loopback-only service ports; there is no Istio/Envoy sidecar mesh in-repo. Multi-host/Kubernetes deployments should map the same health/readiness, metrics, retry, and circuit-breaker contracts onto their service mesh/L7 load balancer rather than relying on in-network trust.

## Stack

| Layer | Technology |
| --- | --- |
| API | Python 3.12, FastAPI, Pydantic v2, SQLAlchemy 2, Alembic |
| ML | Attention-GRU + LightGBM + calibrated stacker, TreeSHAP, Integrated Gradients |
| Agentic | LangGraph `StateGraph`, `AsyncPostgresSaver`, native `interrupt()` HITL, Groq → Cerebras → template |
| Voice | Browser WebSocket PCM16 + AudioWorklet, Groq Whisper ASR, streaming TTS, Twilio μ-law adapter |
| Streaming | Kafka KRaft, Cassandra 4.1, PostgreSQL 16, Redis 7.2 |
| Frontend | React 19, TypeScript, Vite, React Query, SSE + WebSocket |

## Quick start

```bash
cp .env.example .env          # optional: set GROQ_API_KEY / CEREBRAS_API_KEY / secrets
docker compose up --build -d  # 10 services; migrator runs schema + seeds RBAC
./run_demo.sh status
```

- UI (edge): http://localhost:3000
- API docs: http://localhost:8000/api/docs
- API health: http://localhost:8000/api/health · readiness: http://localhost:8000/api/ready
- Worker health/readiness: `http://127.0.0.1:9101` (scoring), `9102` (agent), `9103` (dispatch) — `/health`, `/ready`, `/metrics`

Demo accounts (seeded when `SEED_DEMO_USERS=true`, password `EarlySignal!123`):

| Role | Email |
| --- | --- |
| Analyst | `analyst@earlysignal.local` |
| Approver | `approver@earlysignal.local` |
| Admin | `admin@earlysignal.local` |

Replay 25 customers after the stack is healthy:

```bash
curl -X POST http://localhost:8000/api/stream/replay \
  -H "Authorization: Bearer $TOKEN" -H 'content-type: application/json' \
  -d '{"action":"start","rate":5,"limit":25}'
```

## Repository layout

```text
src/core/        settings, structured logging, metrics
src/domain/      canonical enums, schemas, Kafka events, PolicyEngine
src/storage/     postgres (repos + migrations), cassandra (CQL + store), redis client
src/ml/          ews engine + ScorerService, txn_intelligence
src/agentic/     LLM gateway, tools, state, LangGraph workflow, channel executors
src/voice/       WebSocket protocol, VAD, ASR, TTS, guardrails, session, Twilio adapter
src/streaming/   Kafka base, scoring/agent/dispatch workers, wiring
src/api/         FastAPI app, auth, SSE hub, adapters, routes
artifacts/       trained EWS bundle (bundle.joblib, lgb_model.txt, seq_model.pt)
reports/         metrics.json (holdout AUC, calibration, ablations)
frontend/        React SPA (Live Ops, Watchlist, Customer 360, Approvals, Voice Studio, Model Report)
tests/           unit + integration contract suites
docs/            HLD.md, LLD.md, LOADLINE.md, SWARM_PLAN.md, governance/ (PROGRESS, ADRs, task pool)
```

## Tests

```bash
python3 -m pytest tests/ -q          # backend unit + integration (no live infra required)
cd frontend && npm test && npm run build
```

## Performance & scale

Measured on the containerized stack (API pod: 4 vCPU, uvicorn 2 workers + uvloop).
"Before" = pre-optimization build, "After" = current `master`. Reproduce with
`scripts/bench/bench_infer.py` (in-process ML) and `scripts/bench/bench_http.py`
(load generator). Full referee: **373 unit/integration tests + 18 live e2e — all green.**

### Scoring pipeline — 3-4× faster across the board

```mermaid
xychart-beta
    title "EWS scoring latency, p50 in ms (lower is better)"
    x-axis ["Score", "Explain", "Relief x1", "Relief x3 (strategist)"]
    y-axis "milliseconds" 0 --> 100
    bar [13.8, 19.0, 28.2, 85.6]
    bar [4.3, 8.5, 6.1, 19.0]
```

*Light bars: before. Dark bars: after.*

| Path (p50, in-process) | Before | After | Δ |
|---|---|---|---|
| `score_raw` (risk only, no explain) | 13.8 ms | **4.3 ms** | **−69%** |
| `score_raw` + explain (TreeSHAP + GRU + stack) | 19.0 ms | **8.5 ms** | **−55%** |
| Counterfactual relief, 1 method | 28.2 ms | **6.1 ms** | **−78%** |
| Strategist loop, 3 methods | 85.6 ms | **19.0 ms** | **−78%** |
| Deterministic policy gate | 572k/s | 583k/s | — |

### Concurrent scoring — from broken to linear scaling

```mermaid
xychart-beta
    title "Scoring throughput vs concurrency (single process)"
    x-axis [1, 2, 4, 8]
    y-axis "scores/s" 0 --> 300
    line [52, 75, 37, 69]
    line [220, 270, 261, 264]
```

*Before, throughput collapsed at 4-8 threads (head-of-line blocking in the shared
executor). After, it scales smoothly to CPU saturation: 52 → 270 scores/s (+420%).*

### Micro-batched scoring — one pipeline pass for the whole batch

Concurrent scoring requests coalesce for a few milliseconds and execute as ONE
batched pass: vectorised per-item prep, then one TreeSHAP call, one AttnGRU
forward, one meta + calibration pass for the entire batch. Batched outputs are
**numerically identical** to sequential scoring (unit-tested contract).

```mermaid
xychart-beta
    title "Micro-batch scoring throughput (single process)"
    x-axis [1, 8, 32]
    y-axis "scores/s" 0 --> 800
    bar [170, 459, 735]
```

| Batch size | Wall p50 | Throughput | vs sequential (220/s) |
|---|---|---|---|
| 1 | 6.0 ms | 170/s | per-item fast path |
| 8 | 17.0 ms | **459/s** | 2.1× |
| 32 | 36.2 ms | **735/s** | 2.9× |

End-to-end what-if under load (p50 / throughput, before → after):

| Concurrency | Latency | Throughput |
|---|---|---|
| 1 | 41 → **25 ms** | 23 → **39 rps** |
| 16 | 642 → **250 ms** | 24 → **58 rps** |
| 32 | 1,345 → **514 ms** | 23 → **51 rps** |

### HTTP API (before → after, p50)

| Endpoint | c=1 | c=32 | Throughput @ c=1 |
|---|---|---|---|
| `/health` | 1.8 → **0.5 ms** | 21.5 → **12.1 ms** | 510 → **1,732 rps** (3.4×) |
| `/api/dashboard/stats` | 6.7 → **3.6 ms** | 222 → **143 ms** | 142 → **268 rps** (1.9×) |
| `/api/customers/{id}/journey` | 13.0 → **11.9 ms** | 514 → **415 ms** | 74 → **82 rps** (1.55× at c=16) |
| `/api/customers/{id}/what-if` | 45.9 → **25 ms** | 1,356 → **514 ms** | 23 → **51-58 rps** with micro-batching |

Zero errors across all levels up to concurrency 128. What-if now scales with
concurrency through micro-batching (see above) instead of hitting a fixed
~23 rps inference ceiling.

### What got faster, and why

- **Micro-batched scoring** — concurrent requests coalesce (2 ms idle / 15 ms window) into one vectorised pipeline pass: 735 scores/s per process at batch 32, 2.9× sequential.
- **Counterfactual fast path** — TreeSHAP attribution skipped when only risk/tier is needed; relief "before" score computed once per batch (N+1 → 1 extra pass for N methods).
- **Dedicated inference executor** — scoring runs on its own bounded `ThreadPoolExecutor`, so slow explain calls can't block other request handlers; before/after pairs submit as one job.
- **O(1) feature prep** — cached category codec, numpy EMI fast path for single-customer scoring.
- **Kafka worker fan-out** — per-partition bounded concurrency (ordering preserved), pipelined produce, broker-ack before offset commit.
- **Postgres** — pg_trgm + composite indexes, `LATERAL` previous-score join, bounded trend windows, single-CTE dashboard snapshot behind a 15 s Redis cache.
- **API** — JWT decode cache, pipelined Redis rate-limit counters, uvicorn multi-worker with Redis pub/sub SSE fan-out.

## Design guarantees

- **Deterministic PolicyEngine first** — compliance hard-stops (`fraud_flag`, `legal_npa_flag`, `existing_restructuring`, `kyc_lapsed`) cannot be bypassed by an LLM or workflow.
- **Zero fake data** — every KPI, chart, and stream row comes from real storage/ML/SSE/WebSocket data.
- **Edge-native voice** — audio stays in browser AudioWorklets and memory; no temp WAV files or server-side audio devices.
- **Single source of truth** — domain enums, event topics, schemas, and configuration live in `src/domain` and `src/core`.
- **Fault tolerance by construction** — transient Kafka/broker failures degrade readiness without failing liveness, owned consumers reconnect with bounded backoff, failed client initialization is atomic, external providers fail fast through circuit breakers, bounded inference and workflow deadlines prevent overload collapse, and container/runtime limits plus log rotation prevent noisy-neighbor and disk-fill outages.
