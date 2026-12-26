# ADR-0015: Canonical frontend domain helpers, stream/voice performance boundaries

## Context

The frontend duplicated lenient JSON normalizers, intervention method labels,
risk-tier colors, and voice-token storage across pages; the SSE live-stream
context coupled status and event state so every event re-rendered status-only
consumers; the What-If simulator double-scored on preset selection, refetched
the customer on every success, and could not cancel in-flight scores; the
voice socket triggered 20 Hz React renders for mic level and layout/style reads
per animation frame; and chart helpers were re-exported through the shared
component barrel so recharts leaked into non-chart route evaluation.

## Decision

- `frontend/src/api/normalize.ts` owns all lenient payload coercion (`isRecord`,
  `readKey`, `asNumber`, `asString`, `asBoolean`, `asArray`, `firstNumber`,
  `firstString`, `parseJsonish`, `asTier`). Pages import these helpers instead
  of keeping local copies with drifting rules.
- `frontend/src/api/domain.ts` owns shared labels/colors (`METHOD_LABELS`,
  `methodLabel`, `riskTierColor`). Status labels remain in `StatusBadge`;
  pending-all filter label derives from `statusLabel`.
- `frontend/src/realtime/voiceToken.ts` owns the single voice token key and
  sessionStorage handoff with a query-string fallback only when storage is
  blocked. `/voice` pages and approval/customer launch actions share it.
- `LiveStreamContext` exposes split `useLiveStreamStatus` and
  `useLiveStreamEvents` contexts; the provider retries an expired stream token
  once via the single-flight refresh and logs out on terminal auth failure.
  SSE URL construction uses the canonical `buildStreamUrl` helper.
- `useWhatIf` accepts an `AbortSignal` and no longer invalidates the customer
  query (counterfactual is not persisted); `WhatIfTab` owns baseline-once,
  debounced (280 ms) scoring, aborts superseded/unmounted requests, and hides
  abort errors. `useJourney` only fetches on tabs that render journey data;
  approved-case lookup is scoped to the current customer.
- Voice telemetry keeps mic level in a ref read imperatively by the waveform
  canvas; elapsed time updates once per second. The waveform caches layout and
  palette on resize, runs RAF only while active, and reads no styles per frame.
  `VoiceStudio` uses the stable mutation `mutate` reference in effects.
- Chart helpers (`Sparkline`, `chartTooltip`, `SERIES`) are imported directly
  from `components/Sparkline` by the two chart pages and removed from the
  shared barrel. Duplicate font `@import` is removed from `tokens.css` because
  `index.html` already links the fonts.

## Consequences

- One authoritative frontend source for coercers, labels/colors, and voice
  token handoff; guards forbid local copies and barrel re-exports of chart
  helpers.
- Lower render churn and request waste: no SSE event fan-out into status
  consumers, no per-pixel waveform layout reads, 1 Hz elapsed timer, one
  debounced/abortable What-If request per edit, and no unnecessary journey or
  global approval fetches.
- Vite emits the recharts bundle as a separate lazy chart chunk (`Sparkline-*`)
  shared only by chart pages, keeping non-chart route chunks smaller.
- Frontend unit tests cover canonical normalizers, labels/colors, and token
  storage failure paths; `tsc -b`, `vite build`, ESLint, and Vitest pass.
