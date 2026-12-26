# ADR-0020: Canonical password owner, stateless agent toolkit, and async read offload

## Context

Three entropy pockets remained after batches 001–018:

1. Password hashing/verification was implemented in `src/api/auth.py`, while the
   RBAC users repository and migrator seed either duplicated bcrypt/passlib
   logic or carried separate implementations. Synchronous hashing/verification
   ran directly on the API event loop and migrator loop.
2. `AgenticToolkit` stored per-customer history windows in a mutable
   `_history_cache`. The strategist consequently reused arbitrary stale state
   across cases, while an individual case simulated up to four relief methods
   with separate history reads (or cached writes). LangChain tool wrappers
   exposed the toolkit methods directly.
3. `src/domain/schemas.py` still declared `WhatIfRequest`, `WhatIfResponse`, and
   `WHATIF_FEATURE_NAMES` even though all callers used `src/api/schemas.py`.
   The duplicate contract had divergent fields (for example `preset` vs
   `overrides`) and had no remaining domain callers.
4. The API model-report endpoint and replay CSV fallback performed blocking
   filesystem/CSV work inside async request/task functions.

## Decision

- `src/core/passwords.py` is the single implementation for password hashing and
  verification. New hashes use stdlib PBKDF2-SHA256
  (`pbkdf2_sha256$260000$salt$hash`); verification keeps compatibility with
  passlib PBKDF2, direct bcrypt, and passlib bcrypt/argon2 stored hashes.
- `src/api/auth.py` re-exports the helpers for existing API callers instead of
  defining its own. RBAC repositories and migration seeding call the canonical
  module; hash/verify/seed operations run through `asyncio.to_thread`, and the
  migrator computes a distinct salted hash per seeded account.
- `AgenticToolkit` is stateless. The mutable `_history_cache` is deleted.
  `simulate_relief_what_if` accepts an optional keyword-only `history` argument
  for internal callers; the strategist prefetches history once per case and
  passes it to every eligible method. If prefetch fails it logs once and skips
  simulations rather than retrying per method. `as_langchain_tools` wraps the
  What-If call in a two-argument shim so the agent-facing tool schema stays
  `customer_id`, `method` only.
- Delete the unused domain What-If contracts/constant; `src/api/schemas.py` is
  the sole owner of the REST What-If contract.
- Offload model-report loading (`_load_model_report`) and replay CSV parsing
  (`ReplayController._load_rows`) with `asyncio.to_thread`, preserving the
  existing 404/corrupt-503 mapping and filters/limits/errors.

## Consequences

- One canonical password implementation with legacy verification compatibility;
  event loops no longer block on PBKDF2/bcrypt workload.
- Agentic evaluations no longer share mutable customer history across cases;
  happy-path strategy runs one history read per case, and failure paths do not
  amplify Cassandra load.
- The HTTP What-If contract has one authoritative location without changing its
  wire shape.
- Blocking report/replay reads no longer stall concurrent API work.
- Architecture guards prevent reintroduction of duplicate password backends,
  the toolkit cache, duplicate What-If contracts, or inline blocking reads.
