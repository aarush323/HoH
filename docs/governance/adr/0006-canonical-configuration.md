# ADR-0006: Canonical configuration and environment reconciliation

## Context

`src.core.config.Settings` existed, but runtime modules bypassed it:

- Storage, ML, agentic, voice, API, streaming wiring, and scripts read
  `os.environ`/`os.getenv` directly with local defaults and duplicate settings
  resolvers (`_setting`, `_env_int`, `_env_float`).
- `.env.example` and `docker-compose.yml` carried stale keys (`EMAIL_FROM_ADDRESS`,
  `KAFKA_PARTITIONS`, `VOICE_VAD_THRESHOLD`, `MODEL_VERSION`, `ENV`) and
  contradictory defaults (`CASSANDRA_HOSTS` vs CSV `CASSANDRA_CONTACT_POINTS`,
  demo-mode true/false, old JWT/model defaults).
- List settings declared as `list[str]` failed when supplied as comma-separated
  env vars because pydantic-settings attempted JSON decoding before validators.

## Options considered

1. Keep per-module env readers and document the drift. Lowest edit cost, but keeps
   multiple sources of truth and runtime-dependent defaults.
2. Add a shared env-reading helper module. Reduces duplication but leaves callers
   owning defaults and prevents alias/template enforcement.
3. Move every tunable into `Settings`, make all runtime/script code consume it,
   reconcile template/compose, and add AST/parity guards. Deletes duplicate
   resolvers and makes configuration source-of-truth enforceable.

## Decision

Adopt option 3:

- `Settings` is the sole config reader (`src/core/config.py`); all `os.environ`/
  `os.getenv` usage was removed. Approved OpenMP/KMP `setdefault` guards remain in
  ML modules because they must run before native imports.
- Added missing canonical fields for LLM retry/timeout/backoff/sampling and replay
  tuning; removed dead fields (`kafka_partitions`, `email_provider` field,
  `voice_vad_threshold`); derived `email_provider` from credentials and mapped
  logical Kafka topics via `kafka_topics`.
- Preserved legacy env aliases (`ENV`, `CASSANDRA_HOSTS`, `MODEL_VERSION`,
  `EMAIL_FROM_ADDRESS`, `EWS_REPORT_DIR`, `MIGRATE_WAIT_TIMEOUT`,
  `REPLAY_DEDUP_TTL`, DB URL aliases) via `AliasChoices` for caller compatibility
  (`PEND-001` tracks eventual removal).
- List settings use `NoDecode` with CSV/JSON field normalization so compose-style
  `CASSANDRA_CONTACT_POINTS=cassandra` and `CORS_ORIGINS=...` work from env.
- `env_ignore_empty=True` so blank canonical keys (e.g. `DATABASE_URL=` in
  `.env.example`) do not mask populated legacy aliases (`POSTGRES_URL`).
- Kafka client security options (`KAFKA_SECURITY_PROTOCOL`, `KAFKA_SASL_*`) are
  derived through `Settings.kafka_security_kwargs` and wired into producers,
  consumers, replay, and migration admin clients; SASL protocols require
  credentials at settings validation time.
- Redis preserves distinct connect and read timeouts via
  `REDIS_SOCKET_CONNECT_TIMEOUT_SECONDS=5` and `REDIS_SOCKET_TIMEOUT_SECONDS=10`.
- Production workflow builders pass `Settings.postgres_dsn` explicitly to the
  LangGraph checkpointer; `AgenticCaseWorkflow` with no explicit dsn/Settings
  `DATABASE_URL` keeps the MemorySaver fallback for offline/unit use.
- `TTS_PROVIDER` is intentionally limited to `edge | null` because `TTSConfig`
  never supported Cartesia/Deepgram; those stale values previously failed at use
  time. `SEED_DEMO_USERS` remains development-default true and production
  hardening requires explicitly setting it false.
- `scripts/migrate.py` and `scripts/replay_producer.py` consume `Settings`
  directly; migration topics derive from domain specs and configured physical
  topic names, and RBAC demo seeding honors `SEED_DEMO_USERS`.
- `.env.example` now covers every Settings field exactly once; compose backend
  env uses only canonical keys and canonical defaults (no hand-built DSNs,
  stale aliases, or infra-only keys).
- Added guards in `tests/unit/test_architecture.py`: no direct env reads outside
  `Settings` (except approved OMP/KMP guards), `.env.example` parity, and compose
  backend-env canonical-key parity. Added alias/normalization/production-hardening
  tests in `tests/unit/test_policy.py`.

## Consequences

- Runtime, scripts, tests, docs template, and compose share one configuration
  contract; new settings fail parity guards until documented.
- Existing runtime behavior and API/worker contracts are preserved; full suite
  (274 tests) passes, including regressions for blank-alias fallback, Kafka
  security derivation, Redis timeouts, and MemorySaver fallback.
- Legacy alias removal remains intentionally pending deployment confirmation.
- `migrate.py`/`replay_producer.py` now inherit `Settings` in-container defaults
  (`postgres`, `kafka:9092`, `redis://redis:6379/0`, Cassandra `cassandra`)
  instead of old localhost defaults; override via env for host-side runs.
