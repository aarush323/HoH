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

## Next batches (see `TASK_POOL.md`)

1. Remove speculative API reflection and sync/async auto-detection in
   adapters/routes once canonical collaborator contracts are typed
   (`API-002`/`API-003`).
2. Reconcile `.env.example`, `docker-compose.yml`, and core Settings field names,
   including the new worker and API settings (`CFG-001`).
3. Continue across remaining categories (reliability, observability, storage,
   frontend design tokens, tests).
