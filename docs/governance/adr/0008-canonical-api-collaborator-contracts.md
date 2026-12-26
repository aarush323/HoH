# ADR-0008: Canonical API collaborator contracts

## Context

After API data access was made async-only, the API still used defensive runtime
reflection for the remaining collaborators:

- `src/api/scoring.py` probed scorer/Cassandra method aliases and argument names
  and silently fell back across shapes (`pick`, `call_supported`, multiplier
  normalizers).
- `src/api/deps.py` resolved collaborators through a string-keyed
  `MODULE_PROVIDERS` table and `importlib`.
- `GraphAdapter` and approval routes tried `ainvoke`/`resume` variants and built
  LangGraph `Command` objects in the route; readiness introspected `_workflow`.
- The voice WebSocket bridge probed four alias tuples for text/audio/barge-in/
  hangup handlers and called the session factory through signature probing.
- SSE, Kafka publish, replay, and startup/shutdown paths still handled sync/async
  or method-name alternatives that the real collaborators do not expose.

The authoritative implementations already exist: synchronous `ScorerService`
and `CassandraStore` methods, `AgenticCaseWorkflow.resume_case`, async
`RedisClient` context-manager subscriptions, `IdempotentProducer.send`, and the
per-connection `VoiceSession` contract. The probing masked contract drift and
could block the event loop on sync ML/Cassandra calls.

## Options considered

1. Keep probing and normalize aliases centrally. Less immediate test churn, but
   preserves multiple implied contracts and keeps hidden dispatch alive.
2. Delete probing and update callers to canonical contracts, while moving sync
   work off the event loop and exposing explicit public collaborator methods.
   Requires coordinated route, adapter, collaborator, and test updates.
3. Replace all API collaborators with new wrappers. Adds new layers without
   removing the existing canonical implementations.

## Decision

Adopt option 2:

- `src/api/scoring.py` calls canonical Cassandra `fetch_latest_window` /
  `fetch_score_traces` and `ScorerService.score_from_history` via
  `call_maybe_async` so synchronous driver/model work runs off the event loop.
  `normalise_score` emits one canonical score shape, and failures map to `503`.
- `src/api/deps.py` constructs each collaborator through an explicit builder;
  `build_collaborator` dispatches on a fixed set of named collaborators.
- `AgenticCaseWorkflow.ensure_graph` is public; `GraphAdapter` exposes
  `resume_case`, `ready`, and `aclose`. Approval routes call `resume_case`
  directly; LangGraph `Command(resume=...)` adaptation stays inside the workflow.
- `ScorerService.model_version` and `IdempotentProducer.started` are public
  properties used by readiness checks; startup initialisers are async and
  shutdown closers call canonical `stop`/`close`/`aclose` methods.
- `events.publish_json` calls `producer.send` directly; `SSEHub` uses the
  canonical Redis async context-manager `subscribe`/`listen`/`publish`;
  `ReplayController` calls `scripts.replay_producer.replay` directly.
- The voice bridge delegates to `VoiceSession.start` / `handle_message` /
  `end(reason=...)` / `summary`; context construction imports
  `CallContext`/`default_offer_detail` directly and events serialize through
  `ServerEvent`.
- Customer routes read canonical `log_odds_contribution` factors and the
  canonical `{"items", "total"}` page shape.
- Migrated integration fakes to canonical signatures and added
  `test_api_collaborators_use_canonical_contracts_without_runtime_probing` to
  `tests/unit/test_architecture.py`.

## Consequences

- API endpoints have one contract per collaborator; mismatches fail loudly at
  integration boundaries instead of being hidden by reflection.
- Sync Cassandra/scorer calls no longer block the API event loop.
- Legacy alias probing cannot return unnoticed; future contract changes require
  explicit caller/fake updates.
- Verification: full suite passes after migration (see `PROGRESS.md`).
