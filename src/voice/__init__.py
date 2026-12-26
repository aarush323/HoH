"""Browser-native streaming voice engine for Early Signal (HoH v2).

No ``sounddevice``, no ``pygame``, no temp files: audio capture/playback lives in
the browser (AudioWorklet over WebSocket) or in the Twilio telephony adapter.
"""

from __future__ import annotations

from .asr import (
    SINGLE_WORD_INTENTS,
    ASRConfig,
    ASRError,
    GroqWhisperASR,
    TranscriptResult,
    pcm_to_wav_bytes,
    quality_check,
)
from .guardrails import TRANSFER_TEXT, check_response
from .protocol import (
    AgentAudioEndEvent,
    AgentAudioStartEvent,
    AudioClearEvent,
    BargeInFrame,
    CallEndedEvent,
    ErrorEvent,
    HangupFrame,
    IntentDetectedEvent,
    MetricsEvent,
    SessionReadyEvent,
    TextTurnFrame,
    UserTranscriptFinalEvent,
    parse_client_frame,
)
from .session import VoiceSession, VoiceSessionConfig
from .state_machine import (
    ESCALATING_INTENTS,
    CallContext,
    Intent,
    TurnDecision,
    VoiceStage,
    VoiceStateMachine,
)
from .tts import StreamingTTS, TTSConfig, split_sentences
from .twilio_adapter import TwilioMediaStreamsAdapter
from .vad import VADConfig, VADEvent, VADEventKind, VoiceActivityDetector

__all__ = [
    "ASRConfig",
    "ASRError",
    "AgentAudioEndEvent",
    "AgentAudioStartEvent",
    "AudioClearEvent",
    "BargeInFrame",
    "CallContext",
    "CallEndedEvent",
    "ESCALATING_INTENTS",
    "ErrorEvent",
    "GroqWhisperASR",
    "HangupFrame",
    "Intent",
    "IntentDetectedEvent",
    "MetricsEvent",
    "SINGLE_WORD_INTENTS",
    "SessionReadyEvent",
    "StreamingTTS",
    "TTSConfig",
    "TRANSFER_TEXT",
    "TextTurnFrame",
    "TranscriptResult",
    "TurnDecision",
    "TwilioMediaStreamsAdapter",
    "UserTranscriptFinalEvent",
    "VADConfig",
    "VADEvent",
    "VADEventKind",
    "VoiceActivityDetector",
    "VoiceSession",
    "VoiceSessionConfig",
    "VoiceStage",
    "VoiceStateMachine",
    "check_response",
    "parse_client_frame",
    "pcm_to_wav_bytes",
    "quality_check",
    "split_sentences",
]
