# Early Signal (HoH v2) — Technical Overview

This document is a concise entry point. The authoritative architecture contracts
are:

- [`docs/HLD.md`](./HLD.md) — system topology, flows, SLAs, reliability, security,
  observability, and runtime resilience.
- [`docs/LLD.md`](./LLD.md) — module ownership, storage schemas, streaming
  contracts, API surface, runtime fault-tolerance invariants, and frontend layout.
- [`docs/LOADLINE.md`](./LOADLINE.md) — Compose/Loadline integration boundary.
- [`docs/governance/`](./governance/) — batch progress, task pool, architecture
  baseline, and ADRs.

## Current architecture at a glance

| Component | Implementation |
| --- | --- |
| Edge | `frontend` service: React/Vite bundle served by unprivileged Nginx (`nginx-unprivileged`, UID/GID 101, internal port `8080`, published via `${FRONTEND_HOST_PORT:-3000}:8080`); owns CSP/security headers, proxies `/api` and `/ws`, returns `404` for `/metrics` |
| API | FastAPI (`uvicorn src.api.main:app`), JWT RBAC HS256/RS256, async PostgreSQL/Cassandra/Redis, SSE fan-out, WebSocket voice, Prometheus `/metrics`, `/api/health` liveness, deep `/api/ready` readiness (PostgreSQL, Cassandra, Redis, Kafka, EWS bundle) |
| Streaming | Kafka KRaft topics `telemetry.weekly.raw`, `risk.scored`, `interventions.events`, `predelinquency.dlq`; manual commits; retry/DLQ; poll-failure backoff and consumer reconnect; graceful drain |
| Storage | PostgreSQL 16 (system of record, migrations via Alembic), Cassandra 4.1 (DESC weekly feature store), Redis 7.2 (AOF `everysec`, `noeviction`, SSE/cache/locks) |
| ML | Ported `delinquency-ews` bundle: Attention-GRU + LightGBM + calibrated stacker, TreeSHAP/IG explanations, What-If scoring, bounded concurrency + stage/request metrics |
| Agentic | Deterministic `PolicyEngine` hard-stops first; LangGraph `interrupt()` HITL workflow with run deadlines/node metrics; Groq → Cerebras → template LLM fallback with per-provider circuit breakers |
| External resilience | Shared `src/core/resilience.py` circuit breakers + bounded retries/timeouts/idempotency for LLM, WhatsApp/Email, and ASR boundaries; single-host Compose edge boundary (no in-repo service-mesh sidecars) |
| Voice | Browser AudioWorklet PCM16 over WebSocket, in-memory VAD/ASR/TTS, barge-in, Twilio adapter |

## Operational commands

```bash
cp .env.example .env
docker compose up --build -d
docker compose ps
python3 -m pytest tests/ -q
cd frontend && npm test && npm run build
```

Worker health/readiness endpoints bind loopback host ports `9101`–`9103`:
`/health` is liveness, `/ready` returns `503` while starting/degraded/stopping,
and `/metrics` exposes Prometheus counters. See `HLD`/`LLD` hardening sections for
configuration keys and deployment limits.
