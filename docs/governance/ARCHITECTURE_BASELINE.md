# Architecture Baseline (scanned at `ab4ed54`)

## System map

| Layer | Location | Responsibility |
| --- | --- | --- |
| Domain | `src/domain` | Pure enums, schemas, events, deterministic policy. No storage/framework deps. |
| Core | `src/core` | Settings, structured logging, Prometheus metrics. May depend on domain. |
| Storage | `src/storage/{postgres,cassandra,redis}` | Async SQLAlchemy repos, Cassandra feature store, Redis client. |
| ML | `src/ml` | EWS scoring service, bundle/artifacts, explanations, what-if/simulate. |
| Agentic | `src/agentic` | LangGraph case workflow, tools, LLM router/fallbacks, executors. |
| Streaming | `src/streaming` | Kafka workers (`scoring`, `agent`, `dispatch`), ports, wiring. |
| Voice | `src/voice` | Browser-native WebSocket voice engine, guardrails, state machine, TTS/ASR/VAD. |
| API | `src/api` | FastAPI routes, auth, SSE/replay, dependency resolution, adapters. |
| Frontend | `frontend` | React/TypeScript operator console, Nginx. |
| Infra | `docker-compose.yml`, `scripts/`, `alembic/` | Kafka KRaft, Cassandra, Postgres, Redis, migrations. |

## Dependency findings

Healthy direction: `api`/`streaming`/`agentic`/`ml`/`storage` -> `core`/`domain`;
`domain` is pure.

Known violations at baseline:

1. `src/voice` package cycle: eager `__init__` + `from . import guardrails` in
   `session`/`state_machine`. **Fixed in Batch 001.**
2. `src/streaming`: `wiring` imported worker classes in `build_*_worker`, while
   worker modules imported `wiring` in their `build_*`/`main` entrypoints.
   **Fixed in Batch 002.**
3. Compatibility bridges duplicate lower layers:
   - `src/api/_compat.py` duplicated `ApiSettings`/settings access, role/status
     maps, logging/correlation, JSON helpers, and reflection probing.
     **Fixed in Batch 004; deleted.**
   - `src/api/deps.py` and `src/api/adapters.py` still use alias/reflection probing
     to discover collaborators and support sync/async session styles.
   - `src/streaming/_deps.py` duplicated event topics/models, logging, metrics,
     utility coercers, and env settings. **Fixed in Batch 003; deleted.**
   - `src/streaming/wiring.py` contains adapter alias probing and build composition.
   - `src/streaming/ports.py` performs tolerant normalization across many aliases.

## State ownership map

| State | Authoritative owner | Other copies / notes |
| --- | --- | --- |
| Business vocabulary | `src.domain.enums` | Voice duplicates removed in Batch 001; API `_compat` role/status/compliance maps removed in Batch 004. |
| Event schemas/topics | `src.domain.events` | Streaming `_deps` fallback copies removed in Batch 003; API event builders emit canonical domain envelopes/headers in Batch 004. |
| Configuration | `src.core.config.Settings` | Streaming `StreamingSettings` removed in Batch 003; API `ApiSettings` removed in Batch 004. |
| Logging/correlation | `src.core.logging` | Streaming `_deps` wrappers removed in Batch 003; API `_compat` contextvars removed in Batch 004. |
| Metrics | `src.core.metrics` | Streaming `_deps` facade removed in Batch 003; API `src/api/metrics.py` deleted and API/SSE/voice/LLM/intervention metrics unified in Batch 012 (`OBS-001`). |
| Pure shared utilities | `src.core.utils` | Created in Batch 003; streaming, wiring, replay, API, and tests consume it. |
| ML scoring | `src.ml.service.ScorerService` | API/streaming wiring adapters wrap with alias probing. |
| Deterministic policy | `src.domain.policy.PolicyEngine` | Streaming `PolicyEngineAdapter` adapts interface; route probes methods. |
| Interventions RBAC/state | Postgres repo `src.storage.postgres.repos.interventions` + `src.domain.enums` | API fakes/routes use alias kwargs and probing. |
| Voice session state | Per-connection `VoiceSession` | DB row via `voice` repo; no global mutable state. |
| Frontend server state | React Query + AuthContext/LiveStream/Voice hooks | Check for duplicate token/UI sources in later batch. |

## Duplicate implementations

- Voice `VoiceStage`, outcome literals, turn default/bounds -> domain enums (**Batch 001**).
- Streaming event/topic constants vs `src.domain.events` (**Batch 003**, `_deps` deleted).
- Streaming logging/metrics wrappers vs `src.core.logging` / `src.core.metrics` (**Batch 003**).
- Streaming utility coercers/env settings vs `src.core.utils` / `src.core.config.Settings` (**Batch 003**).
- API config/role/status/logging/JSON helpers vs `core`/`domain` (**Batch 004**, `_compat` deleted).
- Multiple scoring/persistence discovery aliases across API and streaming adapters.
- Sync+async repository execution paths in `src.api.adapters`.

## Technical solutions inventory

- Sync SQLAlchemy pool fallback + async SQLAlchemy canonical repos (API adapter bridge).
- Canonical Pydantic settings (`src.core.config`) for API and streaming workers;
  reflection probing remains in API adapters/routes pending `API-002`/`API-003`.
- Kafka clients through `src.streaming.kafka_base` plus wiring/factory modules.
- Cassandra store via `src.storage.cassandra.store` plus alias resolvers.
- Redis via `src.storage.redis.client` plus streaming fallback client creation.
- Voice TTS edge/null engines; ASR Groq with injectable/organizer path.
- LLM routing Groq -> Cerebras -> deterministic template fallback.

## Known deviations / risks

- Heavy `getattr`/method-alias probing hides contract breaks until runtime.
- `import_optional` removed from API in Batch 004; broad optional imports remain
  elsewhere to audit under `ERR-001`.
- Duplicate configuration sources cause env-name drift (see compose CASSANDRA_HOSTS vs
  core CASSANDRA_CONTACT_POINTS note).
- Tolerant normalizers accept many key spellings, weakening API/data contracts.
- Streaming `wiring` contains composition root + adapters + builders (low cohesion).
- Tests were migrated from `ApiSettings` to canonical `Settings` in Batch 004;
  shared settings fixtures still need consolidation under `TEST-001`.

## Batch 005 configuration outcome (`CFG-001`)

- `src.core.config.Settings` is the sole environment reader; all runtime modules
  and scripts consume it. Direct env reads are guarded by AST test (OMP/KMP
  pre-import guards remain approved).
- `.env.example` and compose backend env must match canonical Settings keys;
  parity guards enforce both.
- Legacy aliases remain accepted via `AliasChoices` until `PEND-001` approval.
- Duplicate configuration sources have been deleted: no local `_setting`,
  `_env_int`, hardcoded topic/artifact lists, or hand-built compose DSNs.

## Pending confirmation (do not break contracts unilaterally)

- Retire legacy env aliases (`ENV`, `CASSANDRA_HOSTS`, `MODEL_VERSION`,
  `EMAIL_FROM_ADDRESS`, `EWS_REPORT_DIR`, `MIGRATE_WAIT_TIMEOUT`,
  `REPLAY_DEDUP_TTL`, DB URL aliases) only after deployment configs and callers
  are migrated.
- Decide whether external consumers rely on permissive API response aliases.


## Batch 013 hardening outcome (`HARD-001`)

- API rate limiting is owned by `src/api/rate_limit.py` with one middleware
  boundary ordered inside correlation/CORS; Redis shared counters use the
  single atomic Lua `RedisClient.increment_window` path with a strictly bounded
  local fallback. Verified JWT subjects (not raw headers) distinguish
  authenticated budgets; auth routes are peer-budgeted.
- Authentication honors `Settings.jwt_algorithm`, validates RS256 private PEMs
  at startup, verifies via cached public keys, caches dev seed hashing/passlib,
  and fails closed in production when user directory data is unavailable.
- SSE broadcasts one preformatted frame per subscriber, deduplicates local
  Redis echoes, and starts the hub lazily on `/api/stream`.
- Customer detail/journey independent reads run concurrently; synchronous
  transaction intelligence runs off the event loop; EWS warmup uses synthetic
  batch inference instead of the training panel.
- Kafka producer compression and consumer fetch/poll/session tuning are
  canonical `Settings` fields reflected in `.env.example` and replay CLI.
- Architecture guards cover canonical hardening sources and ML startup path.


## Batch 014 frontend outcome (`FE-001`)

- Canonical frontend helpers: `frontend/src/api/normalize.ts` (payload coercion),
  `frontend/src/api/domain.ts` (method labels/risk tier colors), and
  `frontend/src/realtime/voiceToken.ts` (single voice token key/handoff).
  Pages no longer define local normalizer, method-label, tier-color, or token-key
  copies.
- State/stream boundaries: `LiveStreamContext` splits status vs events contexts,
  retries one expired stream token via single-flight refresh, logs out on
  terminal auth failure, and uses canonical `buildStreamUrl`. What-If scoring is
  baseline-once, debounced, abortable, and no longer invalidates customer state;
  journey/approved-case queries are scoped to where they render.
- Performance: voice mic level is an imperative ref read (no 20 Hz React state);
  elapsed ticks at 1 Hz; waveform caches layout/palette and runs RAF only while
  active; chart helpers leave the shared barrel so recharts builds as a separate
  lazy chart chunk.
- Guards: Python architecture tests forbid duplicate frontend normalizers/labels/
  token keys, chart barrel re-exports, and CSS font `@import`; Vitest covers the
  canonical helpers.


## Batch 015 deployment outcome (`EDGE-001`)

- Public exposure is frontend-only (`3000:80`); Kafka, Cassandra, PostgreSQL,
  Redis, API, and worker metrics ports bind to `127.0.0.1`. Backend services
  drop all capabilities with `no-new-privileges`; frontend waits for API health.
- Edge Nginx owns security headers/CSP via `nginx/security-headers.inc`,
  re-included in locations that set `add_header`; disables server tokens, keeps
  upstream connections alive, caps bodies at 4 MB, serves hashed assets
  immutably with no-cache index, and returns 404 for `/metrics` without proxying.
- Uvicorn trusts edge forwarded headers (`--proxy-headers`,
  `--forwarded-allow-ips *`, `--no-server-header`) while the API port is
  loopback-only; rate limiting and request logs see the real client IP.
- Backend image is multi-stage (`deps` -> `runtime`): compiler toolchain and
  headers only in build, runtime carries `libgomp1`/`libpq5`, non-root app source,
  and no dataset CSVs. Guards enforce all of the above.


## Batch 016 storage latency outcome (`API-004`)

- `dashboard.full_snapshot` executes one composed statement using shared metric
  SQL fragments; stats remain typed columns and list metrics use per-metric JSON
  aggregates decoded to the exact prior response types (including restored
  `date` risk-trend weeks).
- `customers.list_watchlist` uses `count(*) OVER ()` for non-empty page totals
  and only falls back to a separate count query for empty pages.
- Live Postgres parity confirmed equivalence with the seven standalone helpers;
  local benchmark measured ~2.2x lower snapshot latency (`1.22 ms` vs `2.68 ms`).


## Batch 017 test fixture outcome (`TEST-001`)

- `tests/support.py` is the canonical owner of test settings baselines
  (`make_test_settings`, `make_rate_limit_settings`, `make_worker_settings`) and
  lazy app composition (`make_test_app`).
- API contract, hardening, and Kafka worker tests consume those helpers and no
  longer define local duplicated settings factories or repeated
  `create_app(..., initialize_services=False)` calls; configuration validation
  tests retain intentional direct `Settings(...)` constructions.
- AST architecture guard forbids local settings factories in tests and direct
  service-disabled `create_app` calls outside `tests/support.py`.


## Batch 018 documentation outcome (`DOC-001`)

- HLD and LLD now describe the implemented canonical architecture rather than
  the pre-migration target: final directory tree, deep-module ownership and
  invariant table, removed architecture-guarded legacy trees, actual Compose
  port bindings (loopback-only internal, frontend-only public), edge CSP/header
  and `/metrics` handling, hardened runtime image, and batched storage paths.
- Pending `PEND-001` env-alias retirement remains explicitly marked pending
  confirmation in docs and task pool.


## Batch 019 canonical auth/agentic/offload outcome (`AUTH-001`, `AGENT-001`, `PERF-002`)

- `src/core/passwords.py` is the sole password hashing/verification owner
  (PBKDF2-SHA256 new hashes; bcrypt/passlib/argon2 legacy verification), with
  `src/api/auth.py` re-exporting for existing API callers. RBAC repos and the
  migrator seed use it; blocking hash/verify/seed work runs via
  `asyncio.to_thread`, and seeded accounts get distinct salts.
- `AgenticToolkit` is stateless: the shared `_history_cache` is deleted, the
  strategist fetches history once per case and reuses it across all What-If
  simulations, and the LangChain tool schema exposes only customer/method.
  Prefetch failures are logged once and skip simulations.
- REST What-If schemas/constants live only in `src/api/schemas.py`; duplicate
  domain contracts are deleted.
- Model-report JSON reads and replay CSV loading run off the API event loop via
  worker threads while preserving error mapping and filtering contracts.
- Architecture guards enforce single password backend ownership, repo offloads,
  no toolkit history cache, single What-If contract ownership, and offloaded
  reads.


## Batch 020 frontend voice and labels outcome (`FE-002`)

- Voice tokens hand off through the memory+sessionStorage helper
  (`realtime/voiceToken.ts`); launch pages navigate to `/voice/{sessionId}`
  without query tokens. The WebSocket URL remains the sole required `?token=`
  location.
- `useVoiceSocket` serializes chunk decode/scheduling through a promise chain
  and cancels stale decodes with a playback epoch on barge-in, `call_ended`, and
  unmount. `Customer360` resets its baseline guard on cleanup for StrictMode.
- `api/domain.ts` is the single owner of `humanizeToken`, `STAGE_LABELS`, and
  `stageLabel`; stage IDs match backend `ScoringStage`. Dead endpoint
  wrappers/types and unused assets are deleted.
- Guards enforce no query-token fallback outside the WS URL, canonical
  humanization/stage labels, StrictMode baseline reset, dead wrapper/type/asset
  removal; Vitest covers playback ordering and barge-in cancellation.


## Batch 021 deployment lifecycle and Loadline outcome (`OPS-001`)

- `docker-compose.yml` omits all fixed `container_name` values for parallel
  Compose/Loadline isolation, and makes the project name (`COMPOSE_PROJECT_NAME`)
  plus every loopback host port (`*_HOST_PORT`) env-overridable with unchanged
  defaults. Long-running services use `restart: unless-stopped` with explicit
  `stop_grace_period` (Kafka 60s, Cassandra 120s, Postgres 60s, Redis 30s, API
  30s, workers 60s, frontend 15s); Uvicorn uses a 25s graceful-shutdown timeout
  inside the API window. `migrator` stays one-shot `restart: "no"`.
- Worker containers gain healthchecks against their `HealthServer` `/health`
  endpoints on Settings-derived ports 9101/9102/9103; API/infra/frontend
  healthchecks remain.
- `docs/LOADLINE.md` matches the canonical `api` service
  (`Dockerfile.backend`, `uvicorn src.api.main:app`, `/api/health`, KRaft Kafka,
  no fixed container names, `docker compose build api` prewarm) and avoids stale
  `app.api`/Zookeeper instructions.
- Guards enforce no fixed container names, project/port overrides,
  restart/grace/health coverage, worker healthcheck ports matching `Settings`,
  ambient-env-independent `.env.example` parsing through `Settings`, and
  LOADLINE alignment. Pending product decisions recorded for Redis eviction
  (`OPS-002`), resource limits (`OPS-003`), and frontend container hardening
  (`OPS-004`).


## Batch 022 resilience and runtime hardening (`RES-001`, `OPS-002`, `OPS-003`, `OPS-004`)

- `KafkaWorker` now owns fault-tolerant polling: transient `poll_once()`
  failures increment poll counters/metrics and sleep with jittered exponential
  backoff (stop-aware); repeated failures stop/recreate owned consumers with
  reconnect metrics; health snapshots expose `starting`/`ok`/`degraded`/
  `stopping` plus error/reconnect fields. `HealthServer` keeps `/health`
  liveness `200` and makes `/ready` return `503` when not `ok`.
- `IdempotentProducer.start()` and `CassandraStore._ensure_session()` use
  atomic candidate initialization: failed clients are stopped/shut down and
  state is assigned only after success. API readiness always registers its
  Kafka check and can retry lazy producer startup after boot failure.
- Compose hardening: Redis AOF `everysec` + `maxmemory 256mb` + `noeviction`;
  JSON log rotation (`10m` x 3) and CPU/memory limits on all 10 services;
  frontend `nginxinc/nginx-unprivileged:1.27-alpine` UID/GID 101 listening on
  internal `8080` with `${FRONTEND_HOST_PORT:-3000}:8080`, `cap_drop: ALL`,
  and `no-new-privileges`.
- Guards/tests: architecture suite (`31 passed`) enforces resilience tokens,
  Compose limits/logging/Redis policy/frontend hardening, atomic init sources,
  API Kafka readiness wiring, and Settings defaults; Kafka worker and hardening
  suites cover backoff/recovery/reconnect, liveness/readiness, and failed-start
  cleanup; full backend suite `363 passed`.


## Batch 023 external resilience, AIOps/MLOps bounds, and mesh boundary (`RES-002`, `CONN-001`, `AIOPS-001`, `MLO-001`, `OPS-005`)

- `src/core/resilience.py` owns thread-safe `CLOSED/OPEN/HALF_OPEN` circuit
  breakers (bounded half-open probes, fail-fast `CircuitOpenError`, jittered
  backoff, retryable HTTP status helper, process registry) with Prometheus
  state/transition/rejection metrics and ten validated Settings/env/Compose knobs.
- LLM providers use per-provider breakers and fail over immediately with
  `reason="circuit_open"`; WhatsApp/Resend/SMTP enforce timeouts, bounded
  transient-only retries, non-retryable 4xx handling, deterministic dispatch
  idempotency (Resend `Idempotency-Key`), and breaker-open `FAILED` results;
  ASR shares a process breaker per API base with structured `circuit_open`
  errors.
- LangGraph `AgenticCaseWorkflow` enforces `AGENT_WORKFLOW_TIMEOUT_SECONDS` and
  raises `WorkflowTimeoutError`; all eight nodes plus runs emit duration/outcome/
  failure metrics while preserving deterministic policy hard-stops and HITL
  `interrupt()` resume semantics.
- `ScorerService` bounds CPU inference with a `BoundedSemaphore` + acquire
  timeout (`InferenceOverloadedError` mapped to API `503`) and emits request,
  11-stage latency, and in-flight metrics while preserving warmup/fast paths and
  parity.
- Docs explicitly bound the service mesh: single-host private Compose bridge,
  hardened Nginx sole public listener, loopback internal ports, separate
  liveness/readiness, and no Istio/Envoy sidecars in-repo; Kafka/PostgreSQL/
  Redis production contracts (idempotent `acks=all`, manual commits/replication/
  retention, pool pre-ping/timeouts, Redis AOF/timeouts) are documented for
  multi-host scaling.
- Guards/tests: architecture suite (`32 passed`) covers settings defaults,
  breaker/connector/workflow/inference integration tokens, docs/ADR alignment,
  and mesh-boundary text; `test_resilience.py` exercises breaker transitions,
  LLM failover, connector retries/idempotency, SMTP retry, shared ASR breaker,
  workflow deadlines/node metrics, and inference overload/metrics; full backend
  suite `378 passed`.
