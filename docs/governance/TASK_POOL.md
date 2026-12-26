# Optimization Task Pool

Priority: P0 highest architectural entropy, P1 next, P2 polish.

| ID | Priority | Area | Task | Status |
| --- | --- | --- | --- | --- |
| GOV-001 | P0 | Governance | Baseline progress, ADRs, architecture map, task pool | done |
| VOICE-001 | P0 | Boundaries | Break voice package cycle, lazy exports, canonical VoiceStage/outcome/turn bounds | done |
| STR-001 | P0 | Boundaries | Break streaming wiring <-> worker cycle; separate composition from adapters | done |
| STR-002 | P0 | Config/events | Consolidate duplicated topics/events/logging/metrics/settings in `_deps` onto core/domain | done |
| API-001 | P0 | Config | Replace `ApiSettings`/`_compat` duplicates with core Settings and typed accessors; migrate tests | done |
| API-002 | P0 | Data access | Remove sync/async auto-detection and speculative repo method probing in adapters/routes | done |
| API-003 | P0 | Contracts | Canonicalize scoring/route method signatures and response normalizers | done |
| ARCH-001 | P0 | Enforcement | Add AST architecture tests: layer directions, no cycles, forbidden legacy dirs | done |
| CFG-001 | P1 | Config | Reconcile `.env.example`, `docker-compose.yml`, and core Settings field names | done |
| PERF-001 | P1 | ML serving | Add measured EWS serving fast paths with batch-parity tests | done |
| STR-003 | P1 | Streaming adapters | Replace reflection/alias probing with direct canonical contracts and explicit transactions | done |
| ERR-001 | P1 | Reliability | Replace broad `import_optional`/`except Exception` masking with explicit startup errors | done |
| OBS-001 | P1 | Observability | Ensure one correlation/logging/metrics path and structured context propagation | done |
| DB-001 | P1 | Storage | Verify repo async/session ownership and transaction boundaries; remove fallback paths | done |
| HARD-001 | P1 | Hardening | Rate limiting, auth fail-closed/RS256, SSE dedupe/frames, hot-path concurrency/offload, EWS warmup, Kafka tuning | done |
| FE-001 | P1 | Frontend | Audit design tokens/components/state flow for duplicate styles, types, and fetch logic | done |
| EDGE-001 | P1 | Deployment | Loopback-only internal exposure, proxy trust, nginx CSP/headers/keepalive, non-root capability-dropped multi-stage runtime | done |
| API-004 | P1 | Storage latency | Batch/concurrent dashboard snapshot and watchlist queries without changing contracts | done |
| TEST-001 | P1 | Testing | Canonical test fixtures for settings/app/worker composition | done |
| DOC-001 | P2 | Docs | Align docs/LLD deep-module target with final migrated structure | done |
| AUTH-001 | P1 | Auth | Canonical password module with legacy-compatible verify and async offload | done |
| AGENT-001 | P1 | Agentic | Stateless toolkit and per-case history prefetch; remove domain What-If duplicates | done |
| PERF-002 | P2 | API latency | Offload model-report and replay CSV blocking reads off the event loop | done |
| FE-002 | P1 | Frontend | Voice token policy, decode race, Customer360 baseline, shared labels/formatting, dead assets | done |
| OPS-001 | P1 | Deployment | Restart policies, stop grace, worker healthchecks, env evaluation, LOADLINE alignment | done |
| PEND-001 | blocked | Config | Remove legacy env aliases after confirming deployment callers | pending confirmation |
| OPS-002 | P2 | Deployment | Redis eviction policy: configured AOF `everysec` + `maxmemory 256mb` + `noeviction` so safety-critical keys are never evicted | done |
| OPS-003 | P2 | Deployment | Per-service CPU/memory limits and rotated JSON logs (`10m` x 3) across all Compose services | done |
| OPS-004 | P2 | Deployment | Frontend on `nginx-unprivileged` UID/GID 101 internal port 8080, caps dropped, `no-new-privileges` | done |
| RES-001 | P1 | Reliability | Kafka worker poll backoff/reconnect, degraded health vs readiness, atomic producer/Cassandra init, API Kafka readiness | done |
| RES-002 | P1 | Reliability | Shared circuit breakers for LLM, connectors, and ASR with Prometheus state/transition/rejection metrics and failure isolation | done |
| CONN-001 | P1 | Connectors | Bounded connector timeouts/retries on transient failures, immediate 4xx rejection, deterministic idempotency keys/Resend header, breaker-open results | done |
| AIOPS-001 | P1 | Agentic | LangGraph per-run deadline (`WorkflowTimeoutError`), run/node duration and failure metrics preserving deterministic policy and HITL `interrupt()` | done |
| MLO-001 | P1 | ML serving | Bounded EWS inference concurrency with overload `503`, request/stage latency histograms and in-flight gauge | done |
| OPS-005 | P2 | Deployment | Document service-mesh boundary (single-host Compose edge, no sidecar mesh) and production Kafka/DB/Redis posture | done |
