# ADR-0012: Canonical transaction boundaries and intervention writes

## Context

Storage transactions were split and duplicated across adapters, routes, and
worker wiring:

- `VoiceAdapter` start/end performed the intervention transition and voice row
  write in two separate transactions, with API routes compensating in memory
  when the second write failed.
- `InterventionsAdapter.status_counts` paged through the full intervention list
  to derive counts; `AuditAdapter.list_audit` counted by re-listing rows and
  swallowed errors behind a fallback.
- Repository read helpers carried dead `commit` parameters, including a stale
  `get_by_id(..., commit=False)` call in `begin_dispatch` that would fail at
  runtime.
- `src/streaming/wiring.py` contained two intervention writers:
  `_AgenticInterventionsRepo` (workflow port) and `PostgresInterventionWriter`
  (streaming port). The agentic path dropped correlation IDs, fabricated
  default reasons, committed even when guarded transitions returned `None`, and
  returned id `0` for missing rows.
- `_session_scope` in wiring suppressed rollback/close errors; API sessions
  were not opened through one canonical engine helper.

## Decision

- `src.storage.postgres.engine.async_session_scope(session_factory=None)` is the
  single async session boundary: rollback on exception, always close. The
  FastAPI dependency and worker wiring delegate to it without suppressing
  failures.
- Repository read helpers accept no `commit` parameter; callers that need
  writes use the write helpers. Repository writes still accept `commit` for
  direct callers, while adapter boundaries pass `commit=False` and commit once.
- `VoiceAdapter.start_session` claims the intervention and inserts the voice
  session in one session/commit. `VoiceAdapter.finish_session` ends the voice
  session and settles the intervention in one session/commit. Rejected or
  missing paths write nothing and never commit. API routes call these methods
  directly; compensating rollback methods are deleted.
- `InterventionsAdapter.status_counts` uses a grouped SQL count query.
  `AuditAdapter.list_audit` reads the page and total count in one session.
  Approval listing reuses the summary returned by the list query and only
  falls back to the canonical count query when absent; failures are logged
  unless they are `ServiceUnavailable`.
- `PostgresInterventionWriter` is the one Postgres writer for both the
  streaming `InterventionWriter` port and the LangGraph `interventions_repo`
  workflow port. `_AgenticInterventionsRepo` is deleted. The workflow passes
  `correlation_id` through every write; hard-stop reasons and rejection
  reasons are not fabricated; missing row IDs raise instead of returning `0`;
  guarded `None` transitions commit nothing.
- `begin_dispatch` reads the current row with the canonical read signature and
  keeps recipient resolution inside the claimed transaction.

## Consequences

- Voice lifecycle writes are atomic across interventions and voice sessions;
  no compensating API transition path remains.
- One writer implementation and one session-boundary helper own intervention
  persistence and transaction lifecycle.
- Architecture guards enforce canonical session scope usage, absence of dead
  read `commit` parameters, single writer ownership, and removal of voice
  compensation helpers.
- Contract tests cover single-session voice start/finish, rollback on write
  failure, rejected starts without commits, grouped status counts, single-session
  audit list/count, and workflow writer correlation/id/commit semantics.
