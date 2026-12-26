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

## Design guarantees

- **Deterministic PolicyEngine first** — compliance hard-stops (`fraud_flag`, `legal_npa_flag`, `existing_restructuring`, `kyc_lapsed`) cannot be bypassed by an LLM or workflow.
- **Zero fake data** — every KPI, chart, and stream row comes from real storage/ML/SSE/WebSocket data.
- **Edge-native voice** — audio stays in browser AudioWorklets and memory; no temp WAV files or server-side audio devices.
- **Single source of truth** — domain enums, event topics, schemas, and configuration live in `src/domain` and `src/core`.
- **Fault tolerance by construction** — transient Kafka/broker failures degrade readiness without failing liveness, owned consumers reconnect with bounded backoff, failed client initialization is atomic, external providers fail fast through circuit breakers, bounded inference and workflow deadlines prevent overload collapse, and container/runtime limits plus log rotation prevent noisy-neighbor and disk-fill outages.
