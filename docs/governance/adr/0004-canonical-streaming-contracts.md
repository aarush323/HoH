# ADR-0004: Canonical core/domain contracts for streaming workers

## Context

`src/streaming/_deps.py` duplicated domain event topics/models, schema version
fallbacks, logging/correlation context, Prometheus metric facades, utility
coercers, and worker settings (`StreamingSettings`). Workers also carried local
fallbacks for bare message payloads and event validation. This was a second
source of truth alongside `src.core` and `src.domain`, and it hid contract drift
such as different schema versions and metric names.

## Options considered

1. Keep `_deps.py` as a compatibility facade and re-export core/domain symbols.
   Minimal edits, but leaves a shallow layer, duplicate names, and a permanent
   second import path.
2. Move shared helpers into each worker. Removes `_deps`, but copies utilities and
   settings across workers and keeps multiple metrics/logging paths.
3. Extend the canonical core modules with the worker-owned concerns, migrate all
   callers, and delete `_deps.py`. One authoritative source per concept with no
   long-lived coexistence.

## Decision

Adopt option 3:

- `src.core.utils` owns pure shared utilities previously in `_deps`.
- `src.core.config.Settings` owns worker group ids, health ports, Kafka retry/producer
  tunables, and queue/poll settings; `RetryPolicy` and workers consume it directly.
- `src.domain.events` owns topics, event types, schema version, envelope models,
  `DLQEnvelope`, and Kafka header construction.
- `src.core.logging` owns correlation context (including scoped token bind/reset for
  Kafka message processing); `src.core.metrics` owns all worker/SSE/agent/dispatch
  metrics with `early_signal_` names.
- `src.streaming.ports` owns `canonical_tier`; workers validate payloads directly
  through the canonical Pydantic event models and emit canonical event headers.
- Deleted `src/streaming/_deps.py`; replay producer and Kafka worker tests migrated
  to the same canonical contracts.

## Consequences

- Workers, replay, and tests share one settings, event, logging, and metrics path.
- Kafka envelopes emit the domain `SCHEMA_VERSION` and canonical `EVENT_TYPE_*`
  headers; strict Pydantic validation rejects malformed payloads and routes them to
  the DLQ rather than silently coercing them.
- `tests/unit/test_architecture.py` fails if `_deps.py` or the legacy duplicate
  shim symbols reappear.
- New worker tunables have safe defaults; reconciling `.env.example` and compose
  documentation remains tracked as `CFG-001`.
