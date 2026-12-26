# Architecture Governance Progress

Active objective: reduce architectural entropy incrementally while preserving all
existing functionality, data compatibility, and external contracts.

Baseline commit: `ab4ed54` (Ship Early Signal v2 platform baseline)  
Baseline verification: `python3 -m pytest -q` -> 253 passed.

## Status legend

- `done` — migrated, verified, old path deleted, anti-regression guard added where practical.
- `in_progress` — partially migrated; callers may still depend on legacy path.
- `pending` — identified, not yet started.
- `blocked` — requires product/architecture decision or breaking migration approval.

## Completed batches

### Batch 001 — Voice package boundary and canonical voice vocabulary
- Removed package-level circular imports (`from . import guardrails`) by importing
  concrete symbols from `src.voice.guardrails` in `session` and `state_machine`.
- Converted `src.voice.__init__` to lazy public exports so importing one voice
  submodule does not eagerly load ASR/TTS/Twilio or create package cycles.
- Made `VoiceStage`, `VoiceOutcome`, and `DEFAULT_MAX_VOICE_TURNS` authoritative
  in `src.domain.enums`; removed the duplicate local `VoiceStage` enum and
  aligned `VoiceSessionConfig.max_turns` ceiling with the API/domain bound (20).
- Verification: voice unit suites (37 tests) and full test suite passed.

### Batch 002 — Streaming composition boundary and architecture guards
- Moved production worker builders out of `src.streaming.wiring` into each worker
  module, removing the `wiring <-> worker` package cycle. `wiring` now owns adapters
  only; each worker composes its own adapters lazily.
- Added `tests/unit/test_architecture.py` enforcing:
  - no circular imports across `src`,
  - pure/framework-free `src.domain`,
  - `src.core` depending only on `src.domain`/`src.core`,
  - no lower layer importing `src.api`,
  - streaming adapters not importing worker modules,
  - absence of legacy parallel source trees.
- Verification: streaming wiring/Kafka integration tests (24), architecture tests (6),
  and full suite (259) passed.

## Next batches (see `TASK_POOL.md`)

1. Consolidate duplicated Kafka event names/topics and logging/metrics wrappers in
   `src.streaming._deps` onto `src.domain.events`, `src.core.logging`, `src.core.metrics`.
3. Collapse duplicate API configuration (`ApiSettings` / `_compat`) onto core Settings
   through a compatibility-safe migration.
4. Simplify API adapters and route contracts by removing speculative reflection and
   sync/async auto-detection once canonical async repos are directly typed.
5. Continue across remaining categories (state/data flow, auth, frontend design tokens).
