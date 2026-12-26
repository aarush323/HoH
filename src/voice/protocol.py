"""Bidirectional WebSocket wire protocol for the streaming voice engine (LLD §7.2).

Client -> Server
    * Binary frames: raw 16kHz, 16-bit signed little-endian mono PCM chunks
      (20-40ms, produced by the browser ``AudioWorklet``).
    * JSON control frames: ``text_turn``, ``barge_in``, ``hangup``.

Server -> Client
    * Binary frames: chunked TTS audio, streamed per sentence.
    * JSON event frames: ``session_ready``, ``agent_audio_start``,
      ``agent_audio_end``, ``audio_clear``, ``user_transcript_final``,
      ``intent_detected``, ``metrics``, ``error``, ``call_ended``.

Everything here is a pure data contract: no I/O, no module level mutable state.
"""

from __future__ import annotations

import json
from typing import Annotated, Any, Literal, TypeAlias, Union

from pydantic import BaseModel, ConfigDict, Field, TypeAdapter, ValidationError

__all__ = [
    "AGENT_AUDIO_CONTENT_TYPE",
    "SAMPLE_RATE_HZ",
    "SAMPLE_WIDTH_BYTES",
    "BargeInFrame",
    "HangupFrame",
    "TextTurnFrame",
    "ClientControlFrame",
    "ClientFrame",
    "parse_client_frame",
    "InvalidFrameError",
    "SessionReadyEvent",
    "AgentAudioStartEvent",
    "AgentAudioEndEvent",
    "AudioClearEvent",
    "UserTranscriptFinalEvent",
    "IntentDetectedEvent",
    "MetricsEvent",
    "ErrorEvent",
    "CallEndedEvent",
    "ServerEvent",
    "ServerFrame",
    "encode_server_event",
    "is_binary_frame",
]

#: Browser capture / playback contract: 16kHz, 16-bit signed LE, mono.
SAMPLE_RATE_HZ = 16_000
SAMPLE_WIDTH_BYTES = 2
#: AudioWorklet frames are 20-40ms (LLD §7.2).
MIN_FRAME_MS = 20
MAX_FRAME_MS = 40
#: Chunked TTS audio is currently MP3 from edge-tts.
AGENT_AUDIO_CONTENT_TYPE = "audio/mpeg"


class InvalidFrameError(ValueError):
    """Raised when a client frame is not a valid control frame."""


class _Frozen(BaseModel):
    model_config = ConfigDict(extra="forbid", frozen=True)


# --------------------------------------------------------------------------- #
# Client -> Server
# --------------------------------------------------------------------------- #
class TextTurnFrame(_Frozen):
    """Mic-less / accessibility input that drives the *identical* state machine."""

    type: Literal["text_turn"] = "text_turn"
    text: str = Field(min_length=1, max_length=4000)


class BargeInFrame(_Frozen):
    """Manual client interrupt (also detected automatically from mic audio)."""

    type: Literal["barge_in"] = "barge_in"


class HangupFrame(_Frozen):
    """Clean call termination initiated by the client."""

    type: Literal["hangup"] = "hangup"


ClientControlFrame: TypeAlias = Annotated[
    Union[TextTurnFrame, BargeInFrame, HangupFrame],
    Field(discriminator="type"),
]

#: A client frame is either raw PCM bytes or a parsed control frame.
ClientFrame: TypeAlias = Union[bytes, TextTurnFrame, BargeInFrame, HangupFrame]

_CLIENT_ADAPTER: TypeAdapter[Any] = TypeAdapter(ClientControlFrame)


def parse_client_frame(
    raw: str | bytes | bytearray | memoryview | dict[str, Any],
) -> ClientFrame:
    """Parse an incoming WebSocket message.

    ``bytes`` are returned untouched: binary frames are raw PCM and never JSON
    decoded.  JSON payloads are validated against the discriminated union.
    """

    if isinstance(raw, (bytes, bytearray, memoryview)):
        return bytes(raw)
    if isinstance(raw, dict):
        payload: Any = raw
    else:
        if not raw or not raw.strip():
            raise InvalidFrameError("empty control frame")
        try:
            payload = json.loads(raw)
        except json.JSONDecodeError as exc:
            raise InvalidFrameError(f"malformed JSON frame: {exc.msg}") from exc
    if not isinstance(payload, dict):
        raise InvalidFrameError("control frame must be a JSON object")
    try:
        return _CLIENT_ADAPTER.validate_python(payload)
    except ValidationError as exc:
        raise InvalidFrameError(f"invalid control frame: {exc.errors()[0]['msg']}") from exc


def is_binary_frame(raw: str | bytes | bytearray | memoryview) -> bool:
    """True when ``raw`` is a binary PCM frame (as opposed to a JSON control frame)."""

    return isinstance(raw, (bytes, bytearray, memoryview))


# --------------------------------------------------------------------------- #
# Server -> Client JSON events
# --------------------------------------------------------------------------- #
class ServerEvent(BaseModel):
    """Base class for every JSON event pushed to the browser."""

    model_config = ConfigDict(extra="forbid", frozen=True)

    type: str

    def to_json(self) -> str:
        """Serialize for the wire, dropping ``None`` optional fields."""

        return self.model_dump_json(exclude_none=True)


class SessionReadyEvent(ServerEvent):
    type: Literal["session_ready"] = "session_ready"
    session_id: str
    customer_name: str
    max_turns: int = 6
    stage: str = "opening"


class AgentAudioStartEvent(ServerEvent):
    """Emitted *before* the first audio byte of the turn is sent."""

    type: Literal["agent_audio_start"] = "agent_audio_start"
    turn: int
    text: str


class AgentAudioEndEvent(ServerEvent):
    type: Literal["agent_audio_end"] = "agent_audio_end"
    turn: int


class AudioClearEvent(ServerEvent):
    """Tells the browser to flush its Web Audio playback queue immediately."""

    type: Literal["audio_clear"] = "audio_clear"


class UserTranscriptFinalEvent(ServerEvent):
    type: Literal["user_transcript_final"] = "user_transcript_final"
    turn: int
    text: str
    asr_ms: int = 0
    quality: Literal["ok", "low"] | None = None


class IntentDetectedEvent(ServerEvent):
    type: Literal["intent_detected"] = "intent_detected"
    turn: int
    intent: str
    stage: str


class MetricsEvent(ServerEvent):
    type: Literal["metrics"] = "metrics"
    turn: int
    asr_ms: int | None = None
    llm_ms: int | None = None
    tts_first_byte_ms: int | None = None


class ErrorEvent(ServerEvent):
    type: Literal["error"] = "error"
    code: str
    message: str
    recoverable: bool = True


class CallEndedEvent(ServerEvent):
    type: Literal["call_ended"] = "call_ended"
    outcome: str
    escalate: bool = False
    turns_taken: int = 0
    duration_sec: float = 0.0


ServerFrame: TypeAlias = Union[
    SessionReadyEvent,
    AgentAudioStartEvent,
    AgentAudioEndEvent,
    AudioClearEvent,
    UserTranscriptFinalEvent,
    IntentDetectedEvent,
    MetricsEvent,
    ErrorEvent,
    CallEndedEvent,
]


def encode_server_event(event: ServerEvent) -> str:
    """Serialize a server event for the WebSocket text channel."""

    return event.to_json()
