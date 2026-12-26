"""Browser-native streaming voice engine for Early Signal (HoH v2).

No ``sounddevice``, no ``pygame``, no temp files: audio capture/playback lives in
the browser (AudioWorklet over WebSocket) or in the Twilio telephony adapter.

Public names are resolved lazily so importing ``src.voice.session`` never
eagerly loads ASR/TTS/Twilio dependencies or creates package import cycles.
"""

from __future__ import annotations

from importlib import import_module
from typing import Any

_EXPORTS: dict[str, str] = {
    "ASRConfig": "asr",
    "ASRError": "asr",
    "AgentAudioEndEvent": "protocol",
    "AgentAudioStartEvent": "protocol",
    "AudioClearEvent": "protocol",
    "BargeInFrame": "protocol",
    "CallContext": "state_machine",
    "CallEndedEvent": "protocol",
    "ESCALATING_INTENTS": "state_machine",
    "ErrorEvent": "protocol",
    "GroqWhisperASR": "asr",
    "HangupFrame": "protocol",
    "Intent": "state_machine",
    "IntentDetectedEvent": "protocol",
    "MetricsEvent": "protocol",
    "SINGLE_WORD_INTENTS": "asr",
    "SessionReadyEvent": "protocol",
    "StreamingTTS": "tts",
    "TTSConfig": "tts",
    "TRANSFER_TEXT": "guardrails",
    "TextTurnFrame": "protocol",
    "TranscriptResult": "asr",
    "TurnDecision": "state_machine",
    "TwilioMediaStreamsAdapter": "twilio_adapter",
    "UserTranscriptFinalEvent": "protocol",
    "VADConfig": "vad",
    "VADEvent": "vad",
    "VADEventKind": "vad",
    "VoiceActivityDetector": "vad",
    "VoiceSession": "session",
    "VoiceSessionConfig": "session",
    "VoiceStage": "state_machine",
    "VoiceStateMachine": "state_machine",
    "check_response": "guardrails",
    "parse_client_frame": "protocol",
    "pcm_to_wav_bytes": "asr",
    "quality_check": "asr",
    "split_sentences": "tts",
}

__all__ = list(_EXPORTS)


def __getattr__(name: str) -> Any:
    module_name = _EXPORTS.get(name)
    if module_name is None:
        raise AttributeError(f"module {__name__!r} has no attribute {name!r}")
    module = import_module(f".{module_name}", __name__)
    value = getattr(module, name)
    globals()[name] = value
    return value
