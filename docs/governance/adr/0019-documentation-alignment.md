# ADR-0019: Align HLD and LLD with the migrated canonical architecture

## Context

The HLD and LLD still described the pre-migration target state and legacy
cleanup plan. After batches 001–017 the implementation had one canonical
archive, one settings source, explicit DI/adapters, split streaming ports/wiring,
canonical frontend helpers, loopback-only internal exposure, hardened edge
headers, batched dashboard/watchlist queries, and canonical test fixtures. Docs
drifted from the actual tree, deleted legacy files were still framed as
"to delete", and container topology omitted the final port bindings, CSP header
include, and runtime isolation details.

## Decision

- Rewrite LLD §1 around the final canonical directory tree and add a
  deep-module ownership table mapping each boundary to its responsibility and
  enforceable invariant. Replace the legacy deletion plan with an explicit list
  of removed legacy trees guarded by `tests/unit/test_architecture.py`.
- Update LLD tree entries to reflect canonical owners added during migration:
  `src/core/utils.py`, `src/storage/postgres/tables.py` and both Alembic
  migrations, dashboard shared SQL fragments/one-statement snapshot, EWS
  `_compat.py`, txn `profiles.py`, streaming `ports.py`/`wiring.py`, API
  `deps.py`/`adapters.py`/`scoring.py`/`errors.py`/`events.py`/`rate_limit.py`/
  `replay.py`/`schemas.py`, frontend canonical helpers/split stream context, and
  `tests/support.py`.
- Update HLD container topology and observability/sections to match Compose and
  Nginx: internal host ports bind to `127.0.0.1`, only `frontend` (`3000:80`)
  is public, `/metrics` is rejected at Nginx, and add production hardening and
  latency boundaries covering proxy trust/XFF overwrite, shared CSP/security
  headers, body/asset/SSE settings, non-root capability-dropped multi-stage
  runtime, batched query shapes, and architecture guards.

- Remove the stale "explicit resource limits" claim from the HLD topology
  summary (Compose does not define per-service limits) and remove the stale
  LLD/HLD mismatch by extending `test_legacy_parallel_trees_do_not_exist` to
  cover every listed removed legacy artifact/file and citing
  `tests/unit/test_repo_latency.py` for SQL query-shape guards.

## Consequences

- HLD/LLD now describe the implemented system and its enforced boundaries, so
  agents can use them as the authoritative map without inferring stale targets.
- Removed legacy trees stay documented as deleted and architecture-guarded.
- Remaining pending work (`PEND-001` legacy env aliases) stays recorded as
  pending confirmation rather than silently documented as completed.
