# ADR-0023: Worker poll fault tolerance, atomic init, runtime hardening

## Context

Production review of the distributed runtime found failure modes that could
stall or leak resources during broker/database disruptions or container
resource pressure:

1. `KafkaWorker.run()` let exceptions from `poll_once()` terminate the worker
   task; long-lived consumers had no bounded backoff or reconnect path. Worker
   `/health` only reported startup/stop, leaving orchestrators without degraded
   or readiness signal.
2. `IdempotentProducer.start()` assigned `_producer` before `await start()`, so
   a failed start left a broken cached client; `CassandraStore._ensure_session()`
   assigned session/cluster incrementally and could leak a cluster if prepare
   failed. API readiness omitted Kafka after a boot-time producer failure.
3. Pending deployment decisions remained: Redis `allkeys-lru` could evict
   idempotency/rate-limit/dedup keys; Compose lacked per-service resource limits
   and log rotation; the frontend ran root Nginx on port 80 without capability
   drops or `no-new-privileges`.

## Decision

- Add Settings fields `KAFKA_POLL_ERROR_BACKOFF_MS` (500),
  `KAFKA_POLL_ERROR_MAX_BACKOFF_MS` (10000), and
  `KAFKA_CONSUMER_RECONNECT_FAILURES` (5), validated as ordered, reflected in
  `.env.example` and Compose backend env.
- Wrap worker polling: catch transient failures with jittered exponential
  backoff capped at 20 exponent steps and stop-event-aware sleeps; recreate
  owned consumers after the reconnect threshold; never recreate injected
  consumers; emit `kafka_poll_failures_total{worker,error_type}`,
  `kafka_consumer_reconnects_total{worker,outcome}`, and recovery logs.
- Separate liveness from readiness: `health_snapshot()` reports
  `starting`/`ok`/`degraded`/`stopping` and failure/reconnect metadata;
  `/health`/`/healthz` stay `200`, `/ready`/`/readyz` return `503` unless `ok`.
- Make producer and Cassandra initialization atomic via local candidates that
  clean up on failure before state assignment. Keep API readiness Kafka check
  always registered and retry lazy startup through the canonical producer
  singleton.
- Complete runtime hardening: Redis AOF `everysec` + `maxmemory 256mb` +
  `noeviction`; JSON log rotation (`10m` x 3) and CPU/memory limits on every
  service; frontend on `nginxinc/nginx-unprivileged:1.27-alpine` UID/GID 101,
  internal port `8080`, caps dropped, `no-new-privileges`, host mapping
  `${FRONTEND_HOST_PORT:-3000}:8080`.
- Add behavioral tests for poll backoff/recovery, consumer reconnect,
  liveness/readiness, and atomic producer/Cassandra failure cleanup, plus
  architecture guards for all Compose and source invariants.

## Consequences

- Broker outages degrade readiness and trigger bounded reconnect instead of
  killing the worker process or spinning without backoff; SIGTERM still exits
  promptly.
- Failed producer/Cassandra initialization no longer poisons retry paths or
  leaks connections; API readiness reflects Kafka reality after transient boot
  failures.
- Redis safety keys are never silently evicted, containers have bounded
  CPU/memory/logs, and the public edge runs unprivileged.
- Operators should size Redis memory for `noeviction` (scale or alert) rather
  than relying on eviction, and orchestrate worker readiness using `/ready`
  while restart/healthcheck liveness continues to use `/health`.
