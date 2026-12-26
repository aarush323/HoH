# ADR-0011: Canonical dependency loading and awaitability checks

## Context

Runtime paths still contained speculative optional-import handling and duck-type
probing:

- `src/api/adapters.py` resolved Postgres repository modules through per-call
  `importlib.import_module` and mapped any import-time exception to `503`.
- `src/agentic/llm_gateway.py` used `__import__` plus `dir(module)` scanning to
  find provider classes.
- `src/agentic/tools.py` duplicated the intervention-method enum as
  `VALID_METHODS`, treated the declared `pandas` dependency as optional, and
  probed `hasattr(..., "__await__")` on scorer results.
- Voice/agentic modules repeated `hasattr(..., "__await__")` checks instead of
  using a shared awaitability helper.
- `src/streaming/agent_worker.py` probed compliance collaborators for an
  alternate loader instead of using the `ComplianceReader` port.
- API metrics and health carried fallbacks for `prometheus_client` even though
  it is a declared hard dependency, and `/metrics` imported it independently of
  `src.core.metrics`.

## Decision

- Each API Postgres adapter declares an explicit lazy loader function that
  imports its canonical repo module; only `ImportError` is translated to
  `ServiceUnavailable`. `importlib` and dynamic `module_path` resolution are
  removed.
- `LLMGateway` keeps a declarative provider registry of
  `(name, model, module, class)` and imports the explicit class name. Missing
  optional provider SDKs fail over as before; injected clients remain the test
  seam.
- Agentic tools depend directly on `src.domain.enums.InterventionMethod` and
  `pandas`. Scorer simulations are invoked through `call_maybe_async` so sync
  scorers are offloaded and async scorers are awaited without probing.
- Awaitability is checked only via `inspect.isawaitable` or the shared
  `await_maybe` helper. `__await__` probing is removed from runtime code.
- `AgentWorker` calls the canonical `ComplianceReader.get_customer_context`
  contract directly.
- API metrics import `prometheus_client` directly, and the health route exposes
  metrics through `src.core.metrics.metrics_payload()` /
  `metrics_content_type()` as a single registry/exposition path.

## Consequences

- Import-time programming errors surface instead of being masked as missing
  infrastructure; genuine missing optional dependencies keep explicit failure
  boundaries.
- Tests and architecture guards forbid `__await__`, `__import__`, `dir(module)`,
  and dynamic adapter imports from returning.
- Contract tests cover async scorers, enum method normalization, canonical repo
  loader resolution, missing-module mapping, and metrics exposition.
