# ADR-0013: Single observability source and opaque correlation preservation

## Context

Observability was split and lossy across tiers:

- `src/api/metrics.py` defined a second Prometheus registry/metric set that
  duplicated core metrics and was installed only when `prometheus_client` was
  importable, while workers used `src.core.metrics`.
- HTTP middleware preserved opaque client correlation tokens, but API adapters
  cast them with `as_uuid`, Kafka workers canonicalized/regenerated them with
  `ensure_uuid`, and domain envelopes rejected non-UUID tokens. A client trace
  token could not survive from HTTP through Kafka to logs and storage.
- `ensure_correlation_id` replaced any non-UUID token with a fresh UUID, so
  error envelopes, headers, logs, and worker events could carry different
  correlation IDs.
- Entrypoints configured logging inconsistently (`logging.basicConfig`,
  ad-hoc JSON `print`, module stdlib loggers, or no bootstrap at all), so
  uvicorn and third-party logs did not share the structured format.
- Unhandled API exceptions were caught outside the middleware in some cases,
  leaving the response without the request correlation ID and without API error
  metrics. `/metrics` route labels could also fall back to raw paths, creating
  unbounded label cardinality.
- LLM success metrics were recorded before schema validation, double-counting
  validation failures as successes. Voice turn latencies and intervention
  transitions were not exported through the single metrics helper layer.

## Decision

- `src.core.logging` is the single structured logging bootstrap. UUID-shaped
  tokens are canonicalized; opaque tokens are preserved (trimmed, capped to
  128 chars) through HTTP headers/errors/logs/envelopes, Kafka headers, event
  payloads, worker context, and outbound events. `uuid_or_none` maps opaque
  tokens deterministically to UUIDv5 only at UUID-typed database columns.
- `configure_logging` installs structlog + stdlib `ProcessorFormatter` once per
  process and is called by the API app factory/entrypoint, all three Kafka
  workers, and the migrate/replay/train scripts. Application code uses
  `get_logger`; stdlib logging remains only inside `src.core.logging` and the
  generated Alembic environment.
- `src.core.metrics` is the only Prometheus module; `src/api/metrics.py` is
  deleted. Core metrics/helpers cover API request counts/duration/errors, SSE
  clients/publish failures/drops, LLM attempts/fallbacks, voice sessions/turns,
  policy decisions, and intervention transitions. The voice active-session gauge
  retains the existing external metric name (`early_signal_voice_ws_sessions`).
  Intervention transition metrics flush from SQLAlchemy's `after_commit` event
  (discarded on rollback) and only count new pending cases, not idempotent
  refreshes.
- HTTP correlation middleware binds the correlation context, catches unexpected
  exceptions through the shared `unhandled_error_response`, keeps the same ID
  in the envelope/header/log, records API metrics with route templates only
  (fallback label `unmatched`), and resets the context token in `finally`.
- LLM success metrics record only after structured schema validation; failed
  attempts record `error`/`timeout`.

## Consequences

- One trace token remains identical across HTTP, SSE, Kafka, logs, audit/DB
  mapping, and error envelopes without breaking UUID-typed schemas.
- One metrics registry/exposition path serves the API and all workers.
- Structured JSON/console logging is consistent across entrypoints and
  Uvicorn/stdlib loggers.
- Architecture guards enforce the single Prometheus module, absence of stdlib
  logging/`print` in runtime code, structured logging bootstrap in entrypoints,
  opaque correlation preservation (no `ensure_uuid`/`canonicalize=` in
  correlation flows), and shared unhandled error handling.
- Tests cover opaque correlation normalization/context/JSON logging/UUID
  mapping, error envelope and unhandled 500 correlation + metrics, opaque Kafka
  worker propagation, LLM validation metric ordering, and SSE drop metrics.
