# Loadline integration boundary

**Loadline** (separate repo: NeatHacks) boots this project via Docker Compose, load-tests HTTP routes, and runs an investigator agent. It does **not** patch HoH automatically.

## What this repo provides

1. **HTTP application service** — the `api` service built from `Dockerfile.backend` (FastAPI via `uvicorn src.api.main:app` on port 8000). Its healthcheck probes `GET /api/health`; readiness is `GET /api/ready`. The backend image installs the Python dependencies imported by the API, workers, and migrator.
2. **Infra services** — Kafka KRaft (no Zookeeper), Cassandra 4.1, Postgres 16, and Redis 7.2. Loadline discovers the application from `build` + HTTP healthcheck, not from broker images.
3. **Compose project isolation** — no fixed `container_name` is set on any service. The Compose project name defaults to `early-signal` and can be overridden with `COMPOSE_PROJECT_NAME`; every host port binding defaults to the loopback host port below and can be overridden with a `<SERVICE>_HOST_PORT` env var (`KAFKA_HOST_PORT`, `CASSANDRA_HOST_PORT`, `POSTGRES_HOST_PORT`, `REDIS_HOST_PORT`, `API_HOST_PORT`, `SCORING_WORKER_HOST_PORT`, `AGENT_WORKER_HOST_PORT`, `DISPATCH_WORKER_HOST_PORT`, `FRONTEND_HOST_PORT`). Override both to run parallel projects without project or port collisions.
4. **No Loadline-specific hacks** in the HoH codebase — the compose topology is the same topology used for local and production-like runs.
5. **Hardened runtime defaults** — the frontend edge maps `${FRONTEND_HOST_PORT:-3000}` to internal unprivileged Nginx port `8080` (UID/GID 101, capabilities dropped), all services have CPU/memory limits and rotated JSON logs, and Redis keeps AOF durability with `noeviction`. Worker containers expose liveness `/health` and readiness `/ready` on their settings-driven ports (`9101`–`9103`); API `/api/ready` reports dependency readiness including Kafka.
6. **Resilience boundary** — external LLM, connector (WhatsApp/Resend/SMTP), and ASR calls use circuit breakers plus bounded retries/timeouts; LangGraph runs have a deadline and node metrics; EWS inference concurrency is bounded. This Compose stack is a single-host private bridge network with Nginx as the only public listener (no Istio/Envoy sidecars); keep health/readiness, metrics, retry, and breaker contracts when placing a service mesh or L7 load balancer in front of a multi-host deployment.

## Commands (from Loadline repo)

```bash
uv run loadline load  --repo /home/aarush_linux/projects/HoH
uv run loadline run   --repo /home/aarush_linux/projects/HoH --fast
```

First `api` image build can take several minutes (ML dependencies). Pre-warm with:

```bash
docker compose build api
```

## Local dev

Run the API from the repository root with the canonical module path:

```bash
uvicorn src.api.main:app --host 0.0.0.0 --port 8000
```

`.env.example` targets the **Compose** network hosts/ports (`postgres:5432`,
`cassandra:9042`, `kafka:9092`, `redis://redis:6379/0`). For a host-run
`uvicorn` connecting to Compose-published ports, override those values in your
local `.env` (`POSTGRES_HOST=localhost`, `POSTGRES_PORT=5433`,
`CASSANDRA_CONTACT_POINTS=localhost`, `CASSANDRA_PORT=9042`,
`KAFKA_BOOTSTRAP_SERVERS=localhost:9093`,
`REDIS_URL=redis://localhost:6379/0`). Do not set fixed `container_name` values
in `docker-compose.yml`.
