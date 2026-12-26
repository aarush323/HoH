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
   - `src/api/_compat.py` duplicates `ApiSettings`/settings access, role/status
     maps, logging/correlation, JSON helpers, and reflection probing.
   - `src/api/deps.py` and `src/api/adapters.py` use large alias/reflection probing
     to discover collaborators and support sync/async session styles.
   - `src/streaming/_deps.py` duplicated event topics/models, logging, metrics,
     utility coercers, and env settings. **Fixed in Batch 003; deleted.**
   - `src/streaming/wiring.py` contains adapter alias probing and build composition.
   - `src/streaming/ports.py` performs tolerant normalization across many aliases.

## State ownership map

| State | Authoritative owner | Other copies / notes |
| --- | --- | --- |
| Business vocabulary | `src.domain.enums` | Voice local VoiceStage/outcome duplicates removed in Batch 001. API `_compat` still has role/status maps. |
| Event schemas/topics | `src.domain.events` | Streaming `_deps` fallback copies removed in Batch 003; workers/tests emit canonical event types and schema version. |
| Configuration | `src.core.config.Settings` | Streaming `StreamingSettings` removed in Batch 003; `ApiSettings` remains in `src.api._compat`. |
| Logging/correlation | `src.core.logging` | Streaming `_deps` wrappers removed in Batch 003; `src.api._compat` still has local contextvars/adapters. |
| Metrics | `src.core.metrics` | Streaming `_deps` facade removed in Batch 003; all worker metrics use `early_signal_` helpers. |
| Pure shared utilities | `src.core.utils` | Created in Batch 003; streaming, wiring, replay, and tests consume it instead of `_deps`. |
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
- API config/role/status/logging/JSON helpers vs `core`/`domain`.
- Multiple scoring/persistence discovery aliases across API and streaming adapters.
- Sync+async repository execution paths in `src.api.adapters`.

## Technical solutions inventory

- Sync SQLAlchemy pool fallback + async SQLAlchemy canonical repos (API adapter bridge).
- Pydantic settings (`src.core.config`) plus dataclass/dict fallback settings in API/streaming.
- Kafka clients through `src.streaming.kafka_base` plus wiring/factory modules.
- Cassandra store via `src.storage.cassandra.store` plus alias resolvers.
- Redis via `src.storage.redis.client` plus streaming fallback client creation.
- Voice TTS edge/null engines; ASR Groq with injectable/organizer path.
- LLM routing Groq -> Cerebras -> deterministic template fallback.

## Known deviations / risks

- Heavy `getattr`/method-alias probing hides contract breaks until runtime.
- `import_optional` catches all exceptions, masking import errors.
- Duplicate configuration sources cause env-name drift (see compose CASSANDRA_HOSTS vs
  core CASSANDRA_CONTACT_POINTS note).
- Tolerant normalizers accept many key spellings, weakening API/data contracts.
- Streaming `wiring` contains composition root + adapters + builders (low cohesion).
- Tests depend on `ApiSettings` and `_deps.StreamingSettings`; migration must update
  fixtures alongside production code.

## Pending confirmation (do not break contracts unilaterally)

- Retire legacy env aliases (`CASSANDRA_HOSTS`, `REPORT_DIR`, etc.) only after
  deployment configs and callers are migrated.
- Decide whether external consumers rely on permissive API response aliases.
