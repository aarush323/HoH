# ADR-0001: Incremental architecture governance loop

## Context

The platform was built with parallel workstreams that left duplicate configuration,
reflection-based compatibility bridges, package cycles, and multiple sources of
truth for shared vocabulary. A large-bang rewrite would risk behavior and external
contracts.

## Decision

Use small, independently committed, verifiable batches:

1. Scan and record entropy in `ARCHITECTURE_BASELINE.md` and `TASK_POOL.md`.
2. For each item, identify real callers and dependencies.
3. Choose the lowest-complexity migration path that preserves behavior.
4. Record the behavioral baseline before editing.
5. Migrate all callers in the same batch and delete replaced code.
6. Run targeted tests, full tests, and add an anti-regression check for structural rules.
7. Update progress and ADRs. Items needing product or breaking-contract decisions
   are marked `blocked` and independent work continues.

## Consequences

- Every structural rule that matters should become an automated test.
- Compatibility shims are only retained for real callers or explicit contracts and
  carry a migration owner/exit condition in the task pool.
