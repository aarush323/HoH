# ADR-0005: Canonical API contracts on core and domain

## Context

The API tier carried `src/api/_compat.py`, a defensive bridge from the period when
the API was developed alongside workers/storage. It duplicated `ApiSettings`
configuration fields, RBAC/status/compliance vocabularies, correlation context,
JSON/mapping/record normalizers, and reflection helpers. Routes also built Kafka
payloads and headers with local aliases instead of the domain event contracts.
That created a second source of truth for settings, logging, vocabulary, and
event envelopes, and made failures depend on which fallback path ran.

## Options considered

1. Keep `_compat.py` but re-export core/domain symbols. Minimal edits, but keeps
   a shallow facade, duplicate names, and permanent ambiguity about ownership.
2. Inline helpers independently in each route. Removes `_compat`, but copies
   normalization/validation logic across modules and keeps API/domain drift.
3. Extend canonical core/domain modules with the API-owned concerns, migrate every
   API module and test onto them, and delete `_compat.py`. One source of truth
   without long-lived coexistence.

## Decision

Adopt option 3:

- `src.core.config.Settings` is the only API settings schema, including
  startup/readiness timeouts, SSE keepalive/client limits, token TTLs, voice turn
  limits, and report/artifact paths. `create_app` injects settings consistently.
- `src.api.events` constructs strict Pydantic `TelemetryEvent`/`InterventionEvent`
  envelopes; topic names and Kafka headers come from `src.domain.events`.
  Ingest validates `TelemetryRecord46` directly and returns 422 envelopes.
- `src.core.logging` owns API correlation context via scoped token bind/reset.
  HTTP correlation ids stay opaque (`canonicalize=False`) to preserve externally
  supplied trace ids; workers continue canonicalizing at their boundaries.
- `src.core.utils` owns API JSON/mapping/record/pick/await normalization;
  `src.domain.enums` owns roles, statuses, compliance hard-stop flags, and voice
  turn defaults. Routes no longer keep local copies.
- `src.api._compat` was deleted; all tests and callers migrated to `Settings`
  and canonical helpers. Broad optional imports in migrated API owners were
  replaced with narrow `ImportError` paths.
- `tests/unit/test_architecture.py` fails if `src/api/_compat.py` or legacy API
  compat/event/settings symbols return.

## Consequences

- The API has one settings, logging, vocabulary, and event path shared with
  workers and domain contracts.
- Response schemas and existing API contracts are preserved; `tests/integration/test_api_contracts.py`
  passes without changes to external payload expectations.
- Speculative method/attribute probing still exists in `call_method`,
  `call_supported`, and `src/api/adapters.py`; removing it requires typed
  collaborator contracts and is tracked as `API-002`/`API-003`.
- Reconciling env documentation and compose fields remains `CFG-001`; API
  metrics ownership review remains `OBS-001`.
