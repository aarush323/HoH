# Architecture Governance Progress

Active objective: reduce architectural entropy incrementally while preserving all
existing functionality, data compatibility, and external contracts.

Baseline commit: `ab4ed54` (Ship Early Signal v2 platform baseline)  
Baseline verification: `python3 -m pytest -q` -> 253 passed.

## Status legend

- `done` — migrated, verified, old path deleted, anti-regression guard added where practical.
- `in_progress` — partially migrated; callers may still depend on legacy path.
- `pending` — identified, not yet started.
- `blocked` — requires product/architecture decision or breaking migration approval.

## Completed batches

### Batch 001 — Voice package boundary and canonical voice vocabulary
- Removed package-level circular imports (`from . import guardrails`) by importing
  concrete symbols from `src.voice.guardrails` in `session` and `state_machine`.
- Converted `src.voice.__init__` to lazy public exports so importing one voice
  submodule does not eagerly load ASR/TTS/Twilio or create package cycles.
- Made `VoiceStage`, `VoiceOutcome`, and `DEFAULT_MAX_VOICE_TURNS` authoritative
  in `src.domain.enums`; removed the duplicate local `VoiceStage` enum and
  aligned `VoiceSessionConfig.max_turns` ceiling with the API/domain bound (20).
- Verification: voice unit suites (37 tests) and full test suite passed.

### Batch 002 — Streaming composition boundary and architecture guards
- Moved production worker builders out of `src.streaming.wiring` into each worker
  module, removing the `wiring <-> worker` package cycle. `wiring` now owns adapters
  only; each worker composes its own adapters lazily.
- Added `tests/unit/test_architecture.py` enforcing:
  - no circular imports across `src`,
  - pure/framework-free `src.domain`,
  - `src.core` depending only on `src.domain`/`src.core`,
  - no lower layer importing `src.api`,
  - streaming adapters not importing worker modules,
  - absence of legacy parallel source trees.
- Verification: streaming wiring/Kafka integration tests (24), architecture tests (6),
  and full suite (259) passed.

### Batch 003 — Canonical core/domain contracts for streaming workers
- Added `src.core.utils` as the single pure utility module for streaming,
  replay, and wiring (UUID/date/coercion/mapping/async-call helpers).
- Extended `src.core.config.Settings` with worker group ids, health ports, Kafka
  retry cap, producer linger, and worker poll/poll-timeout fields; `RetryPolicy`
  and all workers now read canonical settings instead of `StreamingSettings`.
- Migrated `scoring_worker`, `agent_worker`, `dispatch_worker`, `kafka_base`,
  `wiring`, `ports`, `scripts/replay_producer.py`, and Kafka worker tests onto
  `src.domain.events` models/headers/topics and `src.core.logging`/`metrics`.
- Added canonical worker metrics (`KAFKA_PROCESSING_DURATION_SECONDS`,
  handler/commit/DLQ/SSE failure counters, agent case and dispatch outcome
  counters) and scoped correlation binding/reset for Kafka message handling.
- Deleted `src/streaming/_deps.py`; added architecture guards preventing its
  return and duplicate shim symbols.
- Verification: targeted Kafka/architecture/policy tests (106) and full suite
  (261) passed.

### Batch 004 — Canonical API contracts on core/domain (`API-001`)
- Removed `src/api/_compat.py`; the API tier now depends directly on
  `src.core.config.Settings`, `src.core.logging`, `src.core.metrics`,
  `src.core.utils`, and `src.domain.enums`/`events`.
- Extended `Settings` with API-owned fields (`startup_timeout_seconds`,
  `readiness_timeout_seconds`, `sse_keepalive_seconds`, `sse_max_clients`,
  canonical `redis_sse_channel`/`ews_report_path` usage). `create_app` injects
  the resolved settings into lifespan collaborators, readiness probes, SSE hub,
  auth, and routes.
- Moved intervention/telemetry event construction onto strict domain envelopes
  (`TelemetryEvent`/`InterventionEvent`) and canonical topic/header helpers in
  `src.domain.events`; ingest validates `TelemetryRecord46` directly and
  approval/replay/ingest emit canonical headers.
- Migrated all API modules (`main`, `deps`, `auth`, `errors`, `sse`, `scoring`,
  `adapters`, `replay`, and routes `auth`, `ingest`, `health`, `dashboard`,
  `approvals`, `customers`, `voice`) to core JSON/mapping/async helpers, domain
  role/status/compliance/voice constants, and scoped correlation reset.
- Replaced broad optional imports in migrated API owners with narrow
  `ImportError` paths; API HTTP correlation ids remain opaque while workers
  canonicalize UUIDs.
- Migrated `tests/integration/test_api_contracts.py` from `ApiSettings` to
  canonical `Settings`; added architecture guards failing if
  `src/api/_compat.py` or legacy API compat symbols return.
- Verification: API contract + architecture tests (52) and full suite (262)
  passed.

### Batch 005 — Canonical configuration and environment reconciliation (`CFG-001`)
- Made `src.core.config.Settings` the single config reader. Removed direct
  `os.environ`/`os.getenv` usage from storage, ML, agentic, voice, API, streaming
  wiring, and scripts; only approved OMP/KMP `setdefault` guards remain in ML.
- Added canonical LLM/replay settings, removed dead config fields, derived
  `email_provider`/`kafka_topics`, and kept legacy env aliases via `AliasChoices`
  pending deployment confirmation (`PEND-001`).
- Fixed CSV env parsing for list fields (`NoDecode`), normalized DSNs/paths, and
  preserved production hardening (`DEMO_MODE`, `SEED_DEMO_USERS`, JWT/CORS).
- Migrated `scripts/migrate.py` (topics from domain specs, Settings DSNs, auth,
  seeding) and `scripts/replay_producer.py` onto Settings.
- Reconciled `.env.example` (every Settings field exactly once) and
  `docker-compose.yml` backend env (canonical keys/defaults, no stale aliases or
  hand-built DSNs).
- Added architecture guards for direct env reads (including aliased `os`
  imports, `os.environ` reads/writes) and template/compose parity, plus Settings
  alias/normalization/production/security/timeout tests.
- Independent review fixes: blank canonical env no longer masks legacy aliases;
  Kafka security settings reach producer/consumer/migrate clients; Redis retains
  separate 5s connect / 10s read timeout; production LangGraph builders pass the
  derived Postgres DSN explicitly while offline workflow construction keeps the
  MemorySaver fallback.
- Verification: full suite `274 passed`; `git diff --check` clean.

### Batch 006 — Canonical async API data access (`API-002`)
- Made API Postgres adapters async-only: removed sync pool fallback, worker
  thread execution, async/sync mismatch detection, and speculative repo method
  probing.
- Adapters own one async session/transaction scope, pass `commit=False` on
  writes and commit only after successful operations; failed writes never commit.
- Migrated routes/auth to direct canonical adapter methods and tightened
  intervention transition, audit, dashboard, voice, users, customers, and
  prediction contracts. Removed route-level method-alias dispatch and
  `_lookup_user` probing.
- Updated integration fakes to canonical signatures and added
  `tests/unit/test_api_adapters.py` plus an architecture guard forbidding sync
  fallback and route alias dispatch from returning.
- Verification: full suite `280 passed`; `git diff --check` clean.

### Batch 007 — Canonical API collaborator contracts (`API-003`)
- Removed speculative method/argument probing from `src/api/scoring.py` and
  `deps.py`; collaborators are constructed through explicit builders, and sync
  Cassandra/scorer calls run off the event loop via `call_maybe_async`.
- Added public collaborator contracts (`AgenticCaseWorkflow.ensure_graph`,
  `ScorerService.model_version`, `IdempotentProducer.started`) and simplified
  `GraphAdapter` to `resume_case`/`ready`/`aclose`.
- Migrated approvals, events, replay, ingest, SSE, dashboard, voice, and
  customers routes onto canonical collaborator signatures, score factor keys
  (`log_odds_contribution`), and `{"items", "total"}` page shapes; made startup
  initialisers async and shutdown closers direct.
- Updated integration fakes to canonical contracts, added focused collaborator
  tests (`tests/unit/test_api_collaborators.py`), and added an architecture
  guard forbidding API runtime probing (`ADR-0008`).
- Verification: full suite `289 passed`; `git diff --check` clean.

### Batch 008 — EWS serving fast paths (`PERF-001`)
- Added serving-only fast paths in `src.ml.ews.features` while keeping the
  canonical training batch implementation (`add_trend_features`,
  `CategoryCodec.transform`, `SeqScaler.transform`, `build_windows`) intact:
  - `last_trend_row` computes only the final week's causal trend features.
  - `CategoryCodec.encode_row` produces the exact numeric category-code row
    LightGBM consumes (unknown levels -> `NaN`).
  - `SeqScaler.transform_array` and `build_last_window` build only the
    left-padded causal sequence window ending at the latest week.
- `ScorerService.score_raw` uses those fast paths directly and passes the
  numeric row to LightGBM; `_prepare_history` skips redundant sorts, casts,
  and categorical rewrites when input is already canonical.
- Added parity tests against the batch implementations
  (`TestServingFastPathParity`). Measured p50/p95 latency on sample customers:
  - `score_raw(explain_seq=False)`: ~16.0 ms -> ~4.5 ms p50.
  - `score_raw(explain_seq=True)`: ~20.0 ms -> ~8.5 ms p50.
  - `simulate_relief`: ~33.3 ms -> ~10.1 ms p50.
- Verification: full suite `292 passed`; `git diff --check` clean.

### Batch 009 — Canonical streaming adapters (`STR-003`)
- Rewrote `src/streaming/wiring.py` to call canonical contracts directly and
  deleted runtime module/attribute/signature probing (`_import`,
  `_import_optional`, `_first_attr`, `_find_callable`, `_signature`,
  `_accepts_var_kwargs`, `_adapted_kwargs`, `_invoke`, Cassandra alias `_method`).
- Deleted `ScorerAdapter` (`ScorerService` satisfies `Scorer` directly) and
  `RedisEventPublisher`; added `resolve_publisher()` over the canonical lazy
  `RedisClient` singleton and migrated all worker builders to it.
- Made adapter transaction ownership explicit: writes pass `commit=False` and
  commit once after success; `begin_dispatch` now resolves the channel
  recipient inside the claimed transaction before commit; `get_compliance_flags`
  uses the dedicated repository accessor.
- Exported customers repo `PROFILE_COLUMNS` and `COMPLIANCE_FLAG_COLUMNS` as
  the single source of truth consumed by wiring.
- Added wiring contract tests for persistence/compliance/interventions
  transaction boundaries, dispatch duplicate/not-approved paths, agentic repo
  commits, Cassandra record copy/defaulting, and publisher singleton; added an
  architecture guard forbidding reflection/probing tokens in wiring and worker
  builders.
- Verification: full suite `300 passed`; `git diff --check` clean.

### Batch 010 — Canonical dependency and await boundaries (`ERR-001`)
- Replaced dynamic Postgres repo loading in `src/api/adapters.py` with explicit
  lazyloader functions; missing modules map only `ImportError` to
  `ServiceUnavailable`. `TxnIntelligenceAdapter` uses a direct lazy import.
- Replaced LLM provider `__import__` + `dir()` reflection with an explicit
  provider registry and explicit class lookup in `src/agentic/llm_gateway.py`.
- Removed duplicated method vocabulary/optional imports from
  `src/agentic/tools.py`; tools now use `src.domain.enums.InterventionMethod`,
  declared `pandas`, and `call_maybe_async` for sync/async scorer support.
- Removed `typing_extensions` fallback in `src/agentic/state.py` and
  `__await__` probing in agentic/voice modules using `inspect.isawaitable` and
  `await_maybe`.
- `AgentWorker` calls the canonical `ComplianceReader.get_customer_context`
  contract directly; TTS optional engine detection catches only `ImportError`.
- Removed the `prometheus_client` fallback from API metrics and routed
  `/metrics` exposition through `src.core.metrics`.
- Added contract tests for canonical loader resolution/missing-module mapping,
  async scorer support/enum normalization, plus architecture guards forbidding
  `__await__`, `__import__`, `dir(module)`, and dynamic adapter imports.
- Verification: targeted suites and API contract tests `153 passed`; full suite
  `305 passed`; `git diff --check` clean.

### Batch 011 — Canonical transaction boundaries and intervention writes (`DB-001`)
- Added `async_session_scope` in `src.storage.postgres.engine` as the single
  async session boundary (rollback on exception, always close); API adapters
  and streaming wiring delegate to it without suppressing rollback/close
  failures.
- Removed dead `commit` parameters from Postgres read helpers and fixed the
  stale `get_by_id(..., commit=False)` call in `begin_dispatch`.
- Made voice session start/end atomic: the intervention transition and voice
  session write/end happen in one session and commit once. Deleted route-level
  compensation helpers (`_transition`, `_release_claim`) and mapped missing,
  conflict, and race outcomes explicitly.
- Replaced list-paging status counts with a grouped SQL query; audit list/count
  now shares one session; approval list reuses its response summary instead of
  issuing a duplicate count query; fallback errors are logged.
- Consolidated the two intervention writers into one
  `PostgresInterventionWriter`; removed `_AgenticInterventionsRepo`. The agentic
  workflow passes correlation IDs, no longer fabricates reasons/IDs, and commits
  nothing when guarded transitions return `None`.
- Added architecture guards for read `commit` params, canonical session scope,
  single writer ownership, and removal of voice compensation paths; expanded
  adapter/wiring/contract tests.
- Verification: targeted suites `113 passed`; full suite `315 passed`;
  `git diff --check` clean.

### Batch 012 — Single observability source and opaque correlation (`OBS-001`)
- Unified correlation handling in `src.core.logging`: `normalize_correlation_id`
  canonicalizes UUID-shaped tokens while preserving opaque tokens (trimmed,
  128-char cap); `ensure_correlation_id` generates only when absent/blank.
  Removed `canonicalize=` branching from bind helpers. `uuid_or_none` skips
  blank values and maps opaque tokens deterministically (UUIDv5) at UUID DB
  column boundaries.
- Migrated API adapters, error handlers, middleware, Kafka producer/worker
  context/DLQ, and worker handler correlation IDs to opaque preservation while
  keeping domain envelopes valid for opaque tokens. API error envelopes,
  headers, logs, and unhandled 500 responses now share one correlation ID;
  API metrics label by route template only with an `unmatched` fallback.
- Deleted `src/api/metrics.py`; extended `src.core.metrics` as the single
  Prometheus source with API request/duration/error, SSE client/drop, voice
  turn, policy decision, and intervention transition helpers. Wired metrics
  into API middleware, SSE hub, voice sessions/WebSocket route, agent policy
  decisions, intervention writes, and LLM gateway. Fixed LLM success metric
  ordering so schema validation failures are not counted as successes.
  Intervention transition metrics flush on SQLAlchemy `after_commit` (never on
  rollback) and skip idempotent PENDING refreshes; the voice active-session gauge
  preserves the existing `early_signal_voice_ws_sessions` external metric name.
- Added `configure_logging` bootstrap to API app creation, scoring/agent/dispatch
  workers, and migrate/replay/train scripts; replaced stdlib logging and
  `print` usage in runtime/scripts with `get_logger`. Documented `correlation_id`
  and service fields in JSON logs and preserved structured logs for Uvicorn and
  third-party libraries.
- Added `tests/unit/test_observability.py`, API opaque-correlation/unhandled-500
  metric tests, opaque Kafka worker propagation test, and architecture guards
  for single metrics/logging sources, logging bootstrap, and correlation
  preservation (`ADR-0013`).
- Verification: targeted observability/architecture/contract/Kafka suites
  `98 passed` after commit-boundary refinements; full suite `329 passed`; `git diff --check` clean.

### Batch 013 — Production hardening, latency, and throughput (`HARD-001`)
- Added canonical fixed-window HTTP rate limiting in `src/api/rate_limit.py`
  with dedicated auth/default/what-if budgets, Redis atomic Lua window counters
  (`RedisClient.increment_window`), strictly bounded local fallback, probe/docs
  exemptions, standard `X-RateLimit-*`/`Retry-After` headers, canonical
  `429 rate_limited` envelopes, CORS header exposure, and opaque correlation
  preservation. Middleware order is correlation -> CORS -> rate limit -> routes.
  Login/refresh budgets are peer-scoped; authenticated budgets use verified JWT
  subjects so forged Authorization headers cannot mint fresh buckets.
- Hardened authentication: JWT encode/decode honors configured
  `JWT_ALGORITHM` (HS256/384/512, RS256 with validated PEM private key and
  cached public-key verification), dev seed hash and passlib context are cached,
  direct bcrypt verification avoids passlib overhead when available, and
  production login/refresh/me fail closed with 503 on unavailable user
  directories or 401 for deleted accounts while demo-mode behavior is preserved.
- SSE optimizations: frames are serialized once per broadcast and queued
  preformatted to all subscribers, local Redis echoes are deduplicated with a
  bounded deque, `/api/stream` lazily starts the Redis subscriber hub, and the
  per-request SSE gauge update was removed.
- API latency: synchronous transaction-intelligence pipeline is offloaded via
  `call_maybe_async`; customer detail gathers history and prediction reads
  concurrently and customer journey gathers history/traces/interventions
  concurrently while preserving degraded/read-only response semantics.
- ML/Kafka throughput: EWS startup warmup uses synthetic tensors/boosters
  instead of loading the training panel; Kafka producer compression and
  consumer `fetch_max_bytes`/`max_partition_fetch_bytes`/`fetch_max_wait_ms`/
  `max_poll_interval_ms`/`session_timeout_ms` are Settings-driven with canonical
  `.env.example` keys and replay `--compression` support.
- Added `tests/unit/test_hardening.py`, rate-limit/auth production integration
  tests, and architecture guards for ML warmup, auth algorithm support, single
  rate-limit middleware boundary, and Redis atomic window script (`ADR-0014`).
- Independent review found and fixed spoofable header identity, unbounded local
  fallback pruning, malformed RS256 PEM startup validation/500 handling, and
  production deleted-user refresh/me fail-open behavior.
- Verification: full suite `343 passed`; `git diff --check` clean.

### Batch 014 — Frontend canonical helpers, stream/voice performance (`FE-001`)
- Added canonical frontend modules `api/normalize.ts` (lenient payload readers),
  `api/domain.ts` (method labels + risk-tier colors), and
  `realtime/voiceToken.ts` (single voice token key + sessionStorage handoff).
  Migrated `Customer360`, `Approvals`, `Watchlist`, `LiveOps`, `ModelReport`,
  and `VoiceStudio` off local duplicate helpers/literals.
- Split `LiveStreamContext` into status and events contexts so 200-event SSE
  updates no longer re-render status-only consumers; added single-flight refresh
  retry on 401/403 and logout on terminal auth failure; reused canonical
  `buildStreamUrl`; removed dead `buildLiveStreamUrl`.
- Fixed What-If request churn: baseline-once on mount, 280 ms debounce for lever
  and preset edits, abort superseded/unmounted scores, hide abort errors, and
  stop invalidating the customer query on counterfactual success. Scoped the
  approved-case lookup to the customer and gated journey fetches to tabs that
  use them.
- Reduced voice render/layout pressure: mic level moved to `getMicLevel` ref
  read by the canvas waveform; elapsed seconds update at 1 Hz; waveform caches
  size/palette and runs RAF only while active; `VoiceStudio` consumes stable
  mutation `mutate` references; stored voice tokens avoid URL query exposure
  where sessionStorage is available.
- Removed chart helpers from the shared component barrel and migrated chart
  pages to direct `components/Sparkline` imports (Vite emits a separate chart
  chunk); removed duplicate Google Fonts CSS `@import` already loaded by
  `index.html`.
- Added frontend canonical helper tests (`canonical.test.ts`) and architecture
  guards forbidding duplicate normalizers/labels/token keys, chart barrel
  re-exports, and CSS font `@import` (`ADR-0015`).
- Verification: frontend `vitest run` `14 passed`, `tsc -b && vite build` pass,
  ESLint pass; backend architecture `25 passed`; full backend suite `344 passed`;
  `git diff --check` clean.

### Batch 015 — Edge proxy trust, loopback exposure, runtime image hardening (`EDGE-001`)
- Bound Kafka, Cassandra, PostgreSQL, Redis, API, and worker metrics Compose
  ports to `127.0.0.1`; only the frontend edge (`3000:80`) remains public.
- Added API/worker `cap_drop: [ALL]` and `no-new-privileges`; frontend now
  depends on the API healthcheck (`service_healthy`).
- Enabled Uvicorn `--proxy-headers --forwarded-allow-ips * --no-server-header`
  with Nginx forwarding real client/proto headers, so rate limiting and logs see
  the client instead of the proxy container.
- Centralized edge security headers/CSP in `nginx/security-headers.inc`
  (re-included wherever a location sets `add_header`), disabled server tokens,
  capped request bodies at 4 MB, enabled upstream keepalive, immutable hashed
  assets + no-cache index, `gzip_vary`, and replaced the public `/metrics`
  proxy with an exact-location 404.
- Converted `Dockerfile.backend` to a `deps`/`runtime` multi-stage build:
  compiler toolchain and headers stay in `deps`, runtime keeps only
  `libgomp1`/`libpq5` plus non-root app source; frontend image copies the shared
  header include.
- Added architecture guards for loopback bindings, proxy trust flags, XFF
  overwrite, capability drops, health dependency, nginx hardening/header
  include, `/metrics` 404, and multi-stage runtime boundaries (`ADR-0016`).
- Independent review caught client-supplied XFF bypassing rate-limit identity;
  Nginx now overwrites `X-Forwarded-For` with `$remote_addr` on API and
  WebSocket upstreams.
- Verification: `docker compose config` valid; `nginx -t` successful;
  architecture suite `26 passed`; full backend suite `345 passed`;
  `git diff --check` clean.

### Batch 016 — Dashboard snapshot and watchlist query batching (`API-004`)
- Refactored `src/storage/postgres/repos/dashboard.py` so each metric SQL is a
  shared module fragment; `full_snapshot` composes all seven metrics into one
  PostgreSQL statement (typed stats columns + per-metric JSON aggregates) and
  restores chronological risk-trend dates/types. Standalone helpers keep their
  contracts and use the same fragments (single source of truth).
- `customers.list_watchlist` now reads total from `count(*) OVER ()` in the page
  query for non-empty pages, stripping `_total` from item payloads; the separate
  count query remains only as the empty-page fallback.
- Added `tests/unit/test_repo_latency.py` covering one-statement snapshot
  parsing/type restoration, window-total pagination, `_total` stripping, and
  empty-page fallback (`ADR-0017`).
- Verified against live Postgres: `full_snapshot` is field-for-field identical to
  the seven individual helpers (including `Decimal` and `date` values), watchlist
  totals/empty-page behavior match; local benchmark `1.22 ms` vs `2.68 ms` for
  seven sequential queries (~2.2x faster on the round-trip-dominated path).
- Verification: targeted tests `23 passed`; architecture `26 passed`; full
  backend suite `348 passed`; `git diff --check` clean.

### Batch 017 — Canonical test settings, app, and worker fixtures (`TEST-001`)
- Added `tests/support.py` owning the canonical test baselines:
  `make_test_settings`, `make_rate_limit_settings`, `make_worker_settings`, and
  lazy-importing `make_test_app`.
- Migrated `test_api_contracts.py` off its local `make_settings` and repeated
  `create_app(..., initialize_services=False)` calls, `test_hardening.py` off
  its local rate-limit `_settings` helper, and `test_kafka_workers.py` off raw
  `Settings` construction; intentional config-validation tests keep direct
  `Settings(...)` usage.
- Added an AST architecture guard forbidding local settings factories in tests
  and requiring `create_app` calls outside `tests/support.py` to explicitly
  initialize services (`ADR-0018`).
- Verification: targeted fixture suites passed; architecture suite `27 passed`;
  full backend suite `349 passed`; `git diff --check` clean.

### Batch 018 — Align HLD and LLD with migrated architecture (`DOC-001`)
- Rewrote LLD §1 as the final canonical repository tree plus a deep-module
  ownership/invariant table; replaced the legacy deletion plan with the explicit
  list of removed, architecture-guarded prototype trees.
- Updated LLD tree entries for canonical owners added during batches 001–017
  (core utils, tables/Alembic migrations, dashboard SQL fragments, EWS compat,
  txn profiles, streaming ports/wiring, API deps/adapters/scoring/errors/events/
  rate-limit/replay/schemas, frontend canonical helpers/split stream context,
  and `tests/support.py`).
- Updated HLD topology/observability/hardening sections: loopback-only internal
  host bindings with only `frontend` (`3000:80`) public, edge `/metrics` 404,
  XFF overwrite/proxy trust, shared CSP/security headers, multi-stage non-root
  capability-dropped runtime, batched query shapes, and architecture guards.
- Recorded the alignment in `ADR-0019`; extended the legacy-tree guard to cover
  every listed removed prototype artifact/file/page, and corrected the HLD
  hardening bullets to cite the actual guards and omit nonexistent Compose
  resource-limit claims.

### Batch 019 — Canonical password owner, stateless agent toolkit, async read offload (`AUTH-001`, `AGENT-001`, `PERF-002`)
- Added `src/core/passwords.py` as the single password implementation:
  stdlib PBKDF2-SHA256 for new hashes plus backward-compatible verification for
  existing passlib PBKDF2, direct bcrypt, passlib bcrypt/argon2 hashes.
- `src/api/auth.py` now re-exports the canonical helpers (API callers unchanged);
  `users` repo and migration RBAC seeding consume them. User create/update/
  authenticate hash and verify via `asyncio.to_thread`; migration seed runs off
  the event loop and salts each seeded account separately.
- Removed mutable `AgenticToolkit._history_cache` shared across cases. The
  strategist prefetches customer history once per case and passes it into all
  What-If simulations via a keyword-only `history` argument; the LangChain tool
  wrapper still exposes only `customer_id`/`method`. Prefetch failure logs once
  and skips simulations instead of retrying per method.
- Deleted unused duplicate `WhatIfRequest`, `WhatIfResponse`, and
  `WHATIF_FEATURE_NAMES` from `src/domain/schemas.py`/`src/domain/__init__.py`;
  `src/api/schemas.py` remains the single owner of the REST What-If contract.
- Offloaded blocking reads off the API event loop: model report disk/JSON load
  (`asyncio.to_thread`, preserving 404/corrupt-503 mapping) and replay CSV
  loading (`_load_rows` in a worker thread, preserving filters/limit/errors).
- Added behavioral tests for canonical password round-trip/re-exports, all
  password and file-read offloads, stateless toolkit fetch-per-call, single
  per-case history prefetch and failure behavior, and architecture guards for
  single password implementation, no history cache, one What-If contract, and
  offloaded reads (`ADR-0020`).
- Independent review fixes applied: removed `history` from the exposed
  LangChain tool schema, avoided per-method retry after history prefetch failure,
  strengthened password architecture guards, and covered `update_user` offload.
- Verification: targeted suites `70 passed`; full backend suite `354 passed`;
  `git diff --check` clean.

### Batch 020 — Frontend voice token handoff, playback race, canonical labels (`FE-002`)
- Voice tokens no longer appear in page URLs: `voiceToken.ts` uses an in-memory
  map plus sessionStorage; Voice Studio launch from Customer360/Approvals
  navigates to plain `/voice/{sessionId}`. The WS handshake retains the
  contract-required `?token=` query.
- `useVoiceSocket` serializes TTS chunk decoding with a promise chain and
  cancels stale in-flight decodes via a playback epoch, so barge-in can't be
  undone by late decode and chunks stay ordered.
- `Customer360` resets its baseline-score guard on cleanup so StrictMode's
  simulated remount still runs the baseline score once.
- Added canonical `humanizeToken`, `STAGE_LABELS`, and `stageLabel` in
  `api/domain.ts` (aligned with backend `ScoringStage`); removed duplicate
  stage maps and `replaceAll('_', ' ')` calls from pages/components.
- Deleted unused `getHealth`/`ingestTelemetry` wrappers and
  `TelemetryRecord`/`HealthResponse`/`IngestAcceptedResponse` types, plus
  unused `hero.png`/`react.svg`/`vite.svg` assets.
- Added focused Vitest coverage for playback ordering, barge-in cancellation,
  canonical labels, and token fallback; added architecture guards forbidding
  URL token fallbacks, duplicate label/humanization ownership, dead wrappers,
  and dead assets (`ADR-0021`).
- Independent review fixes: retained legacy stage-key aliases
  (`cassandra_seek`, `lgb_shap`, `seq_window`) for old stored traces, added
  `clearVoiceToken` on `call_ended` plus a reload/sessionStorage round-trip
  test, and narrowed the query-param guard so it only bans token reads.
- Verification: frontend Vitest `17 passed`, `tsc -b` pass, ESLint pass,
  `vite build` pass; backend suite `356 passed`; `git diff --check` clean.

### Batch 021 — Deployment lifecycle, worker healthchecks, env evaluation, Loadline alignment (`OPS-001`)
- Removed fixed `container_name` entries from `docker-compose.yml` so parallel
  Loadline/Compose projects no longer collide on container names while service
  DNS names stay canonical inside each project network.
- Added `restart: unless-stopped` and explicit `stop_grace_period` to every
  long-running service (`kafka` 60s, `cassandra` 120s, `postgres` 60s, `redis`
  30s, `api` 30s, workers 60s, `frontend` 15s); `migrator` remains one-shot
  `restart: "no"` gated by `service_completed_successfully`.
- Added worker healthchecks probing their `HealthServer` `/health` endpoints
  (matching canonical Settings ports 9101/9102/9103); API probes `/api/health`
  and infra/frontend healthchecks remain in place.
- Rewrote `docs/LOADLINE.md` to the current canonical topology (`api` from
  `Dockerfile.backend`, `uvicorn src.api.main:app`, `/api/health`, Kafka KRaft,
  no fixed `container_name`, `docker compose build api`, host vs compose env
  hosts) and aligned HLD/LLD deployment sections.
- Added architecture guards for fixed container names, restart/grace/health
  coverage, worker healthcheck ports vs Settings, `.env.example` Settings
  parsing, and LOADLINE doc alignment (`ADR-0022`).
- Independent review fixes applied: made `COMPOSE_PROJECT_NAME` and all host
  port bindings env-overridable with unchanged defaults, added Uvicorn
  `--timeout-graceful-shutdown 25`, corrected LOADLINE host-vs-compose env
  guidance, isolated the env-template parse test from ambient shell env, and
  made the compose block parser/health assertions delimiter-bounded and less
  brittle.
- Recorded pending product decisions: Redis eviction policy (`OPS-002`),
  container resource limits (`OPS-003`), frontend container hardening (`OPS-004`).
- Verification: `docker compose config -q` valid in default and overridden
  project/port configs; architecture suite `30 passed`; full backend suite
  `357 passed`; `git diff --check` clean.

### Batch 022 — Worker resilience, atomic client init, runtime hardening (`RES-001`, `OPS-002`, `OPS-003`, `OPS-004`)
- Made Kafka worker polling fault tolerant: transient poll/getmany failures are
  caught with jittered exponential backoff (`KAFKA_POLL_ERROR_BACKOFF_MS` →
  `KAFKA_POLL_ERROR_MAX_BACKOFF_MS`), stop-aware sleeps, owned-consumer
  recreation after `KAFKA_CONSUMER_RECONNECT_FAILURES`, degraded health state,
  readiness `503` while liveness stays `200`, recovery logging, and new
  Prometheus counters `kafka_poll_failures_total` /
  `kafka_consumer_reconnects_total`.
- Made `IdempotentProducer.start()` atomic (failed candidates are stopped and
  never cached; injected producers start explicitly) and Cassandra store
  initialization atomic (failed connect/prepare shuts down the candidate cluster
  and leaves no partial prepared state).
- Kept API Kafka readiness registered even after boot-time producer failure and
  allowed lazy producer startup retry from the canonical singleton.
- Completed deployment decisions: Redis AOF (`everysec`) with
  `maxmemory 256mb` + `noeviction` (`OPS-002`); CPU/memory limits on all 10
  Compose services (`OPS-003`); JSON log rotation (`10m` x 3) on all services;
  frontend moved to `nginx-unprivileged:1.27-alpine` UID/GID 101 on internal
  port `8080` with caps dropped and `no-new-privileges` (`OPS-004`).
- Added regression tests for poll backoff/recovery/reconnect, health/readiness
  separation, atomic producer/Cassandra failure cleanup, and expanded
  architecture guards for resilience sources, Compose limits/logging, Redis
  policy, and frontend hardening (`ADR-0023`).
- Updated README, HLD, LLD, LOADLINE, architecture baseline, and replaced stale
  legacy `docs/TECHNICAL.md` with a current architecture pointer/summary.
- Verification: `docker compose config -q` valid; architecture suite `31 passed`;
  full backend suite `363 passed`; `git diff --check` clean.

### Batch 023 — External circuit breaking, connector bounds, AIOps/MLOps limits, mesh boundary (`RES-002`, `CONN-001`, `AIOPS-001`, `MLO-001`, `OPS-005`)
- Added shared thread-safe `src/core/resilience.py` circuit breaker
  (`CLOSED → OPEN → HALF_OPEN` with bounded probes), jittered backoff/retryable
  HTTP helper, process breaker registry, and Prometheus state/transition/
  rejection metrics; registered ten Settings/.env/Compose keys with validators.
- Integrated breakers at external boundaries: per-provider LLM breakers fail
  over immediately with `reason="circuit_open"` (no retry storm); Twilio
  WhatsApp, Resend, and SMTP add timeouts, bounded transient-only retries,
  immediate 4xx failure, deterministic idempotency (Resend `Idempotency-Key`),
  and explicit breaker-open `FAILED` results; Groq Whisper ASR shares a
  process-wide breaker per `api_base` with structured `circuit_open` errors.
- Bounded LangGraph runs with `AGENT_WORKFLOW_TIMEOUT_SECONDS` and structured
  `WorkflowTimeoutError`, added run and node duration/failure metrics across all
  eight nodes (interrupt/bubble classified as `interrupted`), and preserved
  deterministic policy/hard-stop and HITL `interrupt()` semantics.
- Bounded EWS serving concurrency via `BoundedSemaphore` with fail-fast
  `InferenceOverloadedError` (API `503`), request/outcome and 11-stage latency
  metrics plus in-flight gauge; preserved warmup, model caching, fast paths, and
  parity.
- Documented the service-mesh boundary (single-host Compose private bridge +
  hardened Nginx edge, loopback internal ports, no Istio/Envoy sidecars in-repo)
  and production Kafka/PostgreSQL/Redis posture; added `ADR-0024` and updated
  README, HLD, LLD, LOADLINE, TECHNICAL, task pool, and architecture baseline.
- Added `tests/unit/test_resilience.py` (breaker transitions/metrics, LLM
  failover, connector retries/4xx/timeouts/idempotency, SMTP retry, shared ASR
  breaker, workflow timeout/node metrics, inference overload/metrics) and an
  architecture guard for Batch 023 settings/integration/docs alignment.
- Verification: `docker compose config -q` valid; architecture suite `32 passed`;
  full backend suite `380 passed`; `git diff --check` clean.

## Next batches (see `TASK_POOL.md`)

1. Remaining deferred item: pending legacy env alias retirement (`PEND-001`).
