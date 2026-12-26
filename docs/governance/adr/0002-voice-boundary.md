# ADR-0002: Voice package boundary and canonical vocabulary

## Context

`src.voice.session` and `src.voice.state_machine` imported `from . import guardrails`,
creating a package-level cycle through the eager `src.voice.__init__`. The voice
state machine also defined a local `VoiceStage` enum and outcome literals that
duplicated `src.domain.enums`, and its `max_turns` bound (30) disagreed with the
API/domain bound (20).

## Options considered

1. Keep eager `__init__` and local enums, only replace relative imports. Low change
   but package import still loads every voice dependency and duplicated vocabulary
   remains.
2. Move voice enums into a new module. Adds another layer without removing duplication.
3. Use canonical domain enums and make package public exports lazy. Lowest overall
   complexity; preserves all existing import paths while removing cycles and
   duplicated definitions.

## Decision

Adopt option 3. `VoiceStage`, `VoiceOutcome`, and `DEFAULT_MAX_VOICE_TURNS` live in
`src.domain.enums`. `src.voice.__init__` resolves its public names lazily. Direct
symbol imports are used between voice modules.

## Consequences

- `from src.voice.state_machine import VoiceStage` remains valid and returns the
  canonical domain enum.
- Voice module imports no longer trigger eager ASR/TTS/Twilio loading.
- `max_turns` validation matches the API contract (`<= 20`).
