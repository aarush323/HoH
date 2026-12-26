# ADR-0003: Streaming composition belongs to workers; wiring owns adapters

## Context

`src.streaming.wiring` exposed `build_*_worker` functions that imported worker
classes from `scoring_worker`, `agent_worker`, and `dispatch_worker`, while each
worker imported `wiring.build_*_worker` in its own builder and `main()`. This
created a package cycle and blurred adapter ownership with process composition.

## Options considered

1. Add a separate `composition.py` root. Cleaner conceptual separation, but requires
   moving CLI entrypoints (`python -m src.streaming.scoring_worker`) and updating
   deployment commands; extra module not needed for current product form.
2. Worker modules compose their own production adapter graph lazily; `wiring`
   contains only adapters and resolvers. Smallest change, removes cycle, preserves
   all existing entrypoint/module contracts.

## Decision

Adopt option 2. `build_*_worker` lives in each worker module and imports needed
adapters from `wiring` inside the function so importing a worker class stays cheap.
`wiring` no longer imports worker modules.

## Consequences

- Module graph is acyclic (`tests/unit/test_architecture.py`).
- Worker module owns its process assembly; `wiring` remains reusable adapter library.
- Existing `python -m src.streaming.<worker>` commands are unchanged.
