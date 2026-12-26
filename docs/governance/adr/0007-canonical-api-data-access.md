# ADR-0007: Canonical async API data access

## Context

`src/api/adapters.py` tried to support two repository execution styles at runtime:

- It probed sync SQLAlchemy pools in a worker thread, detected async/sync mismatch
  from exception strings, and switched modes on first use.
- Adapters and routes probed callable names and signature aliases (`get_customer`,
  `list_by_customer`, `get_session`, multi-spelling transition/audit methods,
  sync/async `analyze`), masking contract drift until runtime.
- `status_counts` and audit totals were fetched through aliased or probe-based
  paths, and some write paths relied on repository-internal commits instead of an
  explicit adapter-owned transaction boundary.

All canonical Postgres repositories are async and accept an `AsyncSession` as
their first argument. Runtime compatibility guessing had no remaining real
callers; only tests and stale aliases relied on it.

## Options considered

1. Keep sync fallback and alias probing. No immediate breakage, but preserves a
   second hidden data-access implementation, thread-pool overhead, and runtime
   failures for contract mismatches.
2. Keep adapters but type/annotate aliases and document them. Reduces ambiguity
   on paper, but leaves dead fallback code and speculative dispatch in production.
3. Migrate routes/tests to canonical async repo contracts, delete sync fallback
   and alias probing, make adapters own one async transaction scope, and enforce
   the boundary with unit and architecture tests. Highest one-time edit cost,
   lowest ongoing complexity.

## Decision

Adopt option 3:

- API adapters are async-only. `_PostgresAdapter._run` opens one async session
  scope, awaits the canonical repo operation, and commits only when `write=True`
  after the operation succeeds. Failed writes never commit.
- Removed sync session factory access, `asyncio.to_thread` fallback, async/sync
  mismatch detection, and all speculative repo method probing from adapters,
  routes, and auth.
- Adapters expose one method per canonical repo operation and commit writes
  explicitly (`commit=False` passed to repos so the adapter owns the boundary).
  Route handlers call canonical adapter methods directly.
- `InterventionsAdapter.transition` accepts canonical `allowed` /
  `target_status` / `rejection_reason` / `last_error` arguments, filters update
  columns, and writes audit records in the same repository transaction.
- `AuditAdapter` performs a real async count query; `VoiceAdapter` and
  `TxnIntelligenceAdapter` use canonical async signatures; `DashboardAdapter`
  calls `full_snapshot` directly.
- Updated integration fakes to mirror canonical contracts (no alias kwargs) and
  added `tests/unit/test_api_adapters.py` for transaction scope, write commit,
  failure behavior, audit counting, and authentication.
- Added `test_api_data_access_has_no_sync_detection_or_route_alias_dispatch` in
  `tests/unit/test_architecture.py` to prevent sync fallback and route-level
  method-alias dispatch from returning.

## Consequences

- API persistence has one execution path and one transaction owner; contract
  breaks fail loudly instead of being hidden by probing.
- Pending `API-003` will apply the same canonical treatment to
  `src/api/scoring.py`, `deps.py`, `GraphAdapter`, approvals graph resume, and
  voice bridge/factory probing.
- Verification: full suite `280 passed`; focused adapter, architecture, and API
  contract suites pass.
