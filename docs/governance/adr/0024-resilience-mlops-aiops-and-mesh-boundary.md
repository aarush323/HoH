# ADR-0024: External circuit breakers, connector delivery bounds, workflow/inference limits, and mesh boundary

## Context

Batch 022 hardened the Kafka worker loop and atomic infrastructure initialization,
but external request paths still lacked dependency failure isolation:

1. LLM providers, Twilio WhatsApp, Resend/SMTP email, and Groq Whisper ASR had
   retries/timeouts at best, with no shared circuit breaker. Repeated provider
   outages could turn each API/worker/voice session into a retry storm, and ASR
   instances were created per voice session.
2. Connector calls did not share consistent timeout/retry semantics; Resend had
   no idempotency header, and non-retryable 4xx statuses could still be retried
   or counted as dependency failures.
3. LangGraph workflow invocations were unbounded and had no node-level AIOps
   metrics; a stalled graph could hold an agent worker task indefinitely.
4. EWS inference had warmup and fast paths but no concurrency bound or serving
   latency/stage metrics; parallel API/worker threads could oversubscribe CPU.
5. The deployment is single-host Compose behind Nginx; there is no Istio/Envoy
   sidecar mesh, so mesh behavior needed an explicit boundary rather than
   implying in-network sidecars exist.

## Decision

- Add `src/core/resilience.py` with a thread-safe three-state `CircuitBreaker`
  (`CLOSED -> OPEN -> HALF_OPEN`), bounded half-open probes, `CircuitOpenError`,
  jittered `compute_backoff`, `is_retryable_http_status`, and a process breaker
  registry. Export state/transition/rejection Prometheus metrics.
- Add Settings/env/Compose keys (with validators and `.env.example` parity):
  - `CIRCUIT_BREAKER_FAILURE_THRESHOLD=5`,
    `CIRCUIT_BREAKER_RECOVERY_TIMEOUT_SECONDS=30`,
    `CIRCUIT_BREAKER_HALF_OPEN_MAX_CALLS=1`
  - `CONNECTOR_TIMEOUT_SECONDS=15`, `CONNECTOR_MAX_RETRIES=2`,
    `CONNECTOR_BACKOFF_BASE_SECONDS=0.25`,
    `CONNECTOR_BACKOFF_MAX_SECONDS=2.0`
  - `AGENT_WORKFLOW_TIMEOUT_SECONDS=45`
  - `EWS_INFERENCE_MAX_CONCURRENCY=8`,
    `EWS_INFERENCE_ACQUIRE_TIMEOUT_SECONDS=5`
- Integrate breakers at external boundaries:
  - LLM gateway: per-provider breakers; trip opens and `structured()` fails over
    immediately (`reason="circuit_open"`) to the next provider/template without
    remaining retry sleeps.
  - WhatsApp/Resend/SMTP executors: timeouts, bounded retries only for
    timeouts/transport/HTTP `408/425/429/5xx`, immediate failure on other 4xx,
    deterministic idempotency key and Resend `Idempotency-Key`, explicit
    breaker-open `FAILED` result.
  - ASR: process-wide shared breaker per `api_base`; structured
    `ASRError("circuit_open")` on fast-fail; injected/demo/no-key paths bypass.
- LangGraph: wrap `ainvoke` in `asyncio.wait_for` with structured
  `WorkflowTimeoutError`; emit run outcome/duration metrics and wrap all nodes
  for duration/outcome/failure metrics (interrupt/bubble exceptions reported as
  `interrupted`, preserving HITL semantics and deterministic policy gates).
- EWS serving: guard `score_raw` with a `BoundedSemaphore`, fail fast with
  `InferenceOverloadedError` mapped to API `503`, and record request/outcome,
  operation latency, 11-stage latency, and in-flight metrics while preserving
  warmup, caching, fast paths, and output parity.
- Document the service-mesh boundary: single-host private bridge + hardened
  Nginx edge + loopback internal ports + separate `health`/`ready`; no sidecar
  mesh in-repo. Multi-host Kubernetes deployments should map these contracts to
  a service mesh/L7 load balancer. Document Kafka (`acks=all`, idempotence,
  compression, manual commits, replication factor config, retention/DLQ), PG
  pool/timeouts, and Redis durability/timeout posture.
- Add behavioral tests (`tests/unit/test_resilience.py`) and architecture guards
  for defaults, integration tokens, docs/ADR alignment, and mesh-boundary text.

## Consequences

- External provider outages fail fast and recover through bounded half-open
  probes instead of consuming worker/API threads in retry storms; breaker
  health is observable on `/metrics`.
- Connector deliveries remain at-least-once with deterministic idempotency
  keys and safer retry classification.
- Stuck or slow LangGraph runs and CPU inference bursts are bounded and
  observable; API overload returns explicit `503` instead of piling up work.
- Operators scaling beyond single-host Compose must supply their own mesh/LB
  for mTLS/routing; the repo's health, metrics, retry, and breaker boundaries
  remain the integration contract.
