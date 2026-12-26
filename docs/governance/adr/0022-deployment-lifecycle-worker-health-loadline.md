# ADR-0022: Compose lifecycle hardening, worker healthchecks, Loadline alignment

## Context

Deployment review before batch 021 found drift and entropy in the container
topology:

1. Fixed `container_name` values (`earlysignal-*`) prevented parallel
   Compose/Loadline projects from coexisting.
2. Several long-running services lacked restart policies, no service declared a
   graceful stop window, and worker containers exposed `/health` + `/metrics`
   but had no container healthchecks.
3. `docs/LOADLINE.md` referenced the removed `app.api:app` entrypoint,
   `GET /health`, and Zookeeper; the actual stack is `src.api.main:app`,
   `/api/health`, and Kafka KRaft.
4. There was no guard proving `.env.example` parses into canonical `Settings`
   or that Compose lifecycle metadata stays aligned with worker Settings.

## Decision

- Remove all fixed `container_name` entries from `docker-compose.yml`; service
  names and project scoping provide isolation while in-network DNS stays stable.
  Make the Compose project name (`COMPOSE_PROJECT_NAME`, default `early-signal`)
  and every published host port (`*_HOST_PORT`, same defaults) env-overridable
  so parallel Loadline projects can avoid project-name and port collisions
  without changing default behavior.
- Add `restart: unless-stopped` and explicit `stop_grace_period` to every
  long-running service (Kafka 60s, Cassandra 120s, Postgres 60s, Redis 30s, API
  30s, workers 60s, frontend 15s). Keep `migrator` one-shot with
  `restart: "no"`. Add Uvicorn `--timeout-graceful-shutdown 25` (Compose and
  Dockerfile default CMD) so SSE/WebSocket connections drain inside the API's
  30s stop window.
- Add worker healthchecks using the existing dependency-free `HealthServer`
  `/health` endpoint on Settings-owned ports 9101/9102/9103; retain API
  `/api/health` and infra/frontend healthchecks.
- Rewrite `docs/LOADLINE.md` and align HLD/LLD deployment notes with the
  canonical topology and prewarm command (`docker compose build api`).
- Extend architecture guards to enforce fixed-name removal, project/port
  overrides, restart/grace/health coverage, worker healthcheck port parity with
  `Settings`, ambient-env-independent env-template Settings evaluation, and
  LOADLINE doc alignment (including Compose-vs-host env guidance).

## Consequences

- Parallel isolated Compose projects no longer collide on container names.
- Containers recover from crashes/restarts and drain in-flight work during
  graceful shutdown; orchestrators can observe worker liveness on `/health`.
- Loadline instructions match the real service image, entrypoint, and health
  route.
- Out of scope pending product decisions: Redis eviction policy (`OPS-002`),
  per-service resource limits (`OPS-003`), and frontend container hardening
  (`OPS-004`).
