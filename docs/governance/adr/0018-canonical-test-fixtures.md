# ADR-0018: Canonical test settings, app, and worker fixtures

## Context

Test modules duplicated the same settings baselines and composition seams:
`tests/integration/test_api_contracts.py` owned a local `make_settings` plus
eight `create_app(..., initialize_services=False)` calls,
`tests/unit/test_hardening.py` owned a rate-limit `_settings` factory, and
`tests/integration/test_kafka_workers.py` constructed a broker test `Settings`
directly. Changes to default test environment or app composition required
synchronized edits across unrelated test files and encouraged new one-off
fixtures.

## Decision

- Add `tests/support.py` as the single owner of test composition baselines:
  `make_test_settings` (API contract defaults), `make_rate_limit_settings`
  (rate-limit defaults), `make_worker_settings` (Kafka worker broker baseline),
  and `make_test_app` (lazy `create_app` import with injectable `Settings`,
  `state`, and `initialize_services`).
- Migrate API contract tests to `make_test_settings`/`make_test_app`, hardening
  rate-limit tests to `make_rate_limit_settings`, and Kafka worker tests to
  `make_worker_settings`. Direct `Settings(...)` constructions that intentionally
  test configuration validation or production defaults remain local to those
  tests.
- The single test that intentionally boots services keeps
  `create_app(settings, initialize_services=True)`.
- Extend `tests/unit/test_architecture.py` with an AST guard that forbids local
  `make_settings`/`_settings` factories in tests, requires those canonical
  factories/imports, and forbids `create_app` calls outside `tests/support.py`
  unless `initialize_services=True`.

## Consequences

- Test defaults and app composition have one authoritative location; new test
  modules consume `tests.support` instead of copying settings dictionaries.
- Intentional config-validation tests remain explicit and unchanged.
- Any new duplicate fixture or bypass of `make_test_app` fails architecture tests.
