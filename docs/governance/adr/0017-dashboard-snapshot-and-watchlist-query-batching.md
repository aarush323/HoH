# ADR-0017: Single-statement dashboard snapshot and watchlist window totals

## Context

`dashboard.full_snapshot` issued seven sequential SQL round-trips per dashboard
refresh (stats, tier mix, channel mix, shock matrix, risk trend, voice outcomes,
intervention outcomes) on one session. `customers.list_watchlist` issued a
separate `count(*)` query before every page query even though the page query
already scans the filtered set, and the correlated previous-score lookup only
needed the returned page rows.

## Decision

- Each dashboard metric SQL is a module-level fragment in
  `src/storage/postgres/repos/dashboard.py` and remains the single source for
  its standalone helper. `full_snapshot` composes all fragments into one
  PostgreSQL statement: `portfolio_stats` stays typed columns, list/object
  metrics are aggregated with `json_agg`/`row_to_json` per metric, and Python
  decodes the JSON. Risk-trend rows are reversed back to chronological order
  and `observation_week` is restored to `datetime.date`, preserving the exact
  response shape and value types.
- `full_snapshot(session, weeks: int = 12)` preserves the existing default and
  adapter call contract while making the risk-trend window explicit.
- `customers.list_watchlist` selects `count(*) OVER ()` in the page query so
  non-empty pages get `total` without a second query. The separate count query
  runs only when the requested page is empty (e.g. offset beyond the end).

## Consequences

- Dashboard refresh is one statement, one consistent PostgreSQL snapshot, and
  one round-trip instead of seven; standalone `/dashboard/shocks` and
  `/dashboard/trends` helpers keep their existing contracts.
- Watchlist pagination is one query for normal pages and two only for empty
  pages; response items keep native column types because only the metadata
  count is added to the page select and stripped before returning.
- Live PostgreSQL parity validation confirmed `full_snapshot` equals the seven
  individual helpers field-for-field, including `Decimal` exposure/income values
  and restored `date` values; local benchmark measured ~1.22 ms versus ~2.68 ms
  for seven sequential queries.
- Unit tests lock in one-statement snapshot parsing, type restoration, window
  total handling, `_total` stripping, and the empty-page count fallback.
