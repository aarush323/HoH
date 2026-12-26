# ADR-0010: Canonical streaming adapters without runtime probing

## Context

`src/streaming/wiring.py` adapted every sibling package to the worker ports by
importing modules through `importlib`, scanning candidate attribute names with
`getattr`, inspecting callable signatures, and filtering keyword arguments at
runtime. All canonical storage, ML, domain, policy, agentic, Redis and executor
contracts now exist, so this probing was speculative compatibility code that
silently accepted drifted contracts and obscured transaction boundaries.

## Decision

`wiring.py` imports canonical modules/symbols lazily and calls their documented
signatures directly:

- `CassandraFeatureStoreAdapter` calls `CassandraStore.upsert_weekly_snapshot`,
  `fetch_latest_window`, and `insert_score_trace` directly, offloading sync
  store calls with `call_maybe_async` and injecting `customer_id` into a copy of
  each snapshot record.
- `PostgresScorePersistence`, `PostgresComplianceReader`,
  `PostgresInterventionWriter`, and the agentic repo adapters use canonical
  repository functions with one session scope per adapter operation, pass
  `commit=False` on writes, and commit once after successful work. Dispatch
  recipient lookup happens inside the claimed transaction before commit.
- `PolicyEngineAdapter` calls `PolicyEngine.evaluate_flags` directly;
  `AgenticCaseWorkflowAdapter` calls `AgenticCaseWorkflow.run_case(payload)`.
- `ScorerService` satisfies the `Scorer` port directly, so `ScorerAdapter` is
  deleted.
- `resolve_publisher()` returns the canonical lazy `RedisClient` singleton;
  `RedisEventPublisher` and its fallback Redis client construction are deleted
  and worker builders use `resolve_publisher()`.
- `resolve_executors()` instantiates `TwilioWhatsAppExecutor` and
  `EmailExecutor` directly.
- `PROFILE_COLUMNS` and `COMPLIANCE_FLAG_COLUMNS` are exported once from the
  customers repo and reused by wiring.

## Consequences

- Contract drift fails at the call site instead of being hidden by reflection
  and alias fallbacks.
- Advisory locks/transactions and caller obligations are explicit in one place
  per adapter; dispatch no longer commits before resolving the recipient.
- `tests/unit/test_streaming_wiring.py` covers transaction boundaries and
  duplicate/not-approved dispatch paths, and `tests/unit/test_architecture.py`
  forbids reflection/probing symbols from returning to wiring or worker
  builders.
