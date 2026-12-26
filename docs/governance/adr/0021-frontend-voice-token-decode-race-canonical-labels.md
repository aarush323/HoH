# ADR-0021: Frontend voice token handoff, serialized playback, canonical labels

## Context

Frontend review before batch 020 found several correctness and entropy issues:

1. Voice launch pages fell back to putting the short-lived `ws_token` into the
   Voice Studio URL query string when sessionStorage was unavailable. The token
   therefore leaked into browser history, referrer headers, and access logs,
   despite the auth contract expecting an in-memory/tab handoff.
2. `useVoiceSocket` decoded incoming TTS chunks independently. An in-flight
   `decodeAudioData` that resolved after `audio_clear`/barge-in could start a
   stale source, and concurrent decodes could schedule chunks out of arrival
   order.
3. `Customer360`'s StrictMode baseline guard stayed `true` through the
   development remount while cleanup aborted the first score request, leaving
   no initial score.
4. Stage labels and `replaceAll('_', ' ')` humanization were duplicated across
   pages/components, with `StageTrailInspector` carrying stale backend stage IDs
   (`cassandra_seek`, `lgb_shap`, `seq_window`).
5. Dead frontend endpoint wrappers/types (`getHealth`, `ingestTelemetry`,
   `TelemetryRecord`, `HealthResponse`, `IngestAcceptedResponse`) and unused
   image/SVG assets remained after callers were removed.

## Decision

- `realtime/voiceToken.ts` stores tokens in a module-level memory map plus
  sessionStorage for tab reloads. Voice launch pages navigate to plain
  `/voice/{sessionId}`; `VoiceStudio` reads only the canonical helper. The
  authenticated WebSocket URL remains the sole `?token=` location because the
  WS endpoint contract requires it.
- `useVoiceSocket` keeps a playback epoch and a promise chain. Chunks serialize
  through `ensureCtx` and `decodeAudioData`; `flushPlayback` increments the
  epoch and resets the chain so stale decodes cannot schedule audio after
  barge-in, `call_ended`, or unmount, while later chunks still play.
- `Customer360` resets `baselineSent` in the unmount cleanup so StrictMode's
  simulated unmount/remount performs the baseline score once.
- `api/domain.ts` owns `humanizeToken`, `STAGE_LABELS`, and `stageLabel`, aligned
  with backend `ScoringStage` values; legacy stage-key aliases remain for old
  stored traces. Pages/components consume those helpers.
- Delete unused endpoint wrappers/types and dead frontend assets; keep the
  required WS auth query parameter.

## Consequences

- Voice tokens are no longer placed in page URLs or history; tab reloads still
  restore the token when sessionStorage works, SPA navigation works even when
  storage is blocked, and `clearVoiceToken` removes both copies when a call
  ends.
- TTS chunks stay ordered and barge-in cannot be undone by a late decode.
- Stage labeling has one canonical map matching the backend pipeline.
- Fewer dead API contracts and bundle assets; remaining WS `?token=` usage is
  explicitly guarded and documented as required.
