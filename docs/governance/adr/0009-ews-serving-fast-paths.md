# ADR-0009: Serving fast paths for EWS scoring

## Context

`ScorerService.score_raw` scored one customer-week but built causal trend
features, categorical encodings, and sequence windows for every history row.
Profiling showed dominant latency in pandas groupby/window/object-dtype work
rather than model inference.

## Decision

Keep the batch feature builders as the canonical training implementation and add
serving helpers that compute only the final row's outputs:

- `features.last_trend_row(df)` -> final causal trend features;
- `CategoryCodec.encode_row(row, cols)` -> numeric category-code matrix;
- `SeqScaler.transform_array(values)` -> inverse-compatible array transform;
- `features.build_last_window(df, scaler, seq_len)` -> final padded window.

`ScorerService.score_raw` uses these helpers and passes the numeric row directly
to LightGBM. Parity with batch outputs is enforced by
`TestServingFastPathParity`. `_prepare_history` skips redundant sorting,
casting, and string rewrites for already-canonical input while preserving deep
copy isolation.

## Consequences

- Scoring and relief simulation are roughly 3x faster on the sample panel while
  preserving identical model inputs (category codes including unknown -> NaN,
  scalar trends to numerical tolerance, and exact sequence window/mask).
- The batch APIs remain the single reference implementation for training and
  tests; serving paths must stay in parity, guarded by tests.
