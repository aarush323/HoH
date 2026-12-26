"""Twilio Media Streams <-> :class:`VoiceSession` adapter (LLD §7.3).

Twilio sends base64 **mu-law 8kHz mono** frames over its media WebSocket and
expects mu-law 8kHz back.  The engine itself speaks PCM16 16kHz internally, so
this adapter is a pure translation layer feeding the exact same
``VoiceSession`` — no duplicated dialog logic and no telephony-specific state in
the session.

Audio conversion prefers ``audioop`` and falls back to a pure Python G.711
implementation + linear resampling, so the module imports and works even on
Python builds where ``audioop`` is deprecated/removed.
"""

from __future__ import annotations

import base64
import json
import math
import struct
import warnings
from typing import Any, Awaitable, Callable

__all__ = [
    "TwilioMediaStreamsAdapter",
    "ulaw_to_pcm16",
    "pcm16_to_ulaw",
    "resample_pcm16",
]

SendJson = Callable[[dict[str, Any]], Awaitable[None]]

#: Twilio media streams: mu-law, 8kHz, mono.
TWILIO_SAMPLE_RATE = 8_000
#: Engine native format.
ENGINE_SAMPLE_RATE = 16_000

# --- G.711 mu-law tables (built once, immutable) -----------------------------
_ULAW_BIAS = 0x84
_ULAW_CLIP = 32635


def _build_decode_table() -> tuple[int, ...]:
    table = []
    for byte in range(256):
        u = ~byte & 0xFF
        sign = u & 0x80
        exponent = (u >> 4) & 0x07
        mantissa = u & 0x0F
        sample = ((mantissa << 3) + _ULAW_BIAS) << exponent
        sample -= _ULAW_BIAS
        table.append(-sample if sign else sample)
    return tuple(table)


_DECODE_TABLE: tuple[int, ...] = _build_decode_table()


def _build_encode_table() -> tuple[int, ...]:
    table = []
    for sample in range(-32768, 32768):
        sign = 0x80 if sample < 0 else 0x00
        magnitude = min(abs(sample), _ULAW_CLIP) + _ULAW_BIAS
        exponent = 7
        mask = 0x4000
        while exponent > 0 and not (magnitude & mask):
            exponent -= 1
            mask >>= 1
        mantissa = (magnitude >> (exponent + 3)) & 0x0F
        table.append(~(sign | (exponent << 4) | mantissa) & 0xFF)
    return tuple(table)


_ENCODE_TABLE: tuple[int, ...] = _build_encode_table()


def ulaw_to_pcm16(data: bytes) -> bytes:
    """Decode mu-law bytes to PCM16 little-endian (same sample rate)."""

    return struct.pack(f"<{len(data)}h", *(_DECODE_TABLE[b] for b in data))


def pcm16_to_ulaw(pcm: bytes) -> bytes:
    """Encode PCM16 little-endian to mu-law bytes (same sample rate)."""

    count = len(pcm) // 2
    if count == 0:
        return b""
    samples = struct.unpack(f"<{count}h", pcm[: count * 2])
    # The table is indexed from -32768, so offset the sample.
    return bytes(_ENCODE_TABLE[sample + 32768] for sample in samples)


def resample_pcm16(pcm: bytes, src_rate: int, dst_rate: int) -> bytes:
    """Linear-interpolation resampler with an ``audioop`` fast path."""

    if src_rate == dst_rate or not pcm:
        return pcm

    try:  # pragma: no cover - depends on the interpreter build
        with warnings.catch_warnings():
            warnings.simplefilter("ignore", DeprecationWarning)
            import audioop  # type: ignore[import-not-found]

        converted, _ = audioop.ratecv(pcm, 2, 1, src_rate, dst_rate, None)
        return converted
    except Exception:
        pass

    count = len(pcm) // 2
    if count == 0:
        return b""
    samples = struct.unpack(f"<{count}h", pcm[: count * 2])
    out_count = max(1, int(round(count * dst_rate / src_rate)))
    out: list[int] = []
    for index in range(out_count):
        position = index * src_rate / dst_rate
        left = int(math.floor(position))
        right = min(left + 1, count - 1)
        weight = position - left
        value = samples[left] * (1.0 - weight) + samples[right] * weight
        out.append(int(max(-32768, min(32767, round(value)))))
    return struct.pack(f"<{out_count}h", *out)


class TwilioMediaStreamsAdapter:
    """Translate Twilio media frames <-> one :class:`VoiceSession`.

    The session's ``send`` callback must be :meth:`send_to_twilio`; inbound
    frames go through :meth:`handle_message`.
    """

    def __init__(
        self,
        session: Any,
        *,
        send_json: SendJson,
        input_sample_rate: int = TWILIO_SAMPLE_RATE,
        output_sample_rate: int = TWILIO_SAMPLE_RATE,
        engine_sample_rate: int = ENGINE_SAMPLE_RATE,
        tts_is_pcm16: bool = True,
        tts_sample_rate: int = 24_000,
    ) -> None:
        self._session = session
        self._send_json = send_json
        self._input_rate = input_sample_rate
        self._output_rate = output_sample_rate
        self._engine_rate = engine_sample_rate
        self._tts_is_pcm16 = tts_is_pcm16
        self._tts_rate = tts_sample_rate
        self._stream_sid: str | None = None
        self._call_sid: str | None = None
        self._closed = False
        self._events: list[dict[str, Any]] = []

    # ------------------------------------------------------------------ accessors
    @property
    def stream_sid(self) -> str | None:
        return self._stream_sid

    @property
    def call_sid(self) -> str | None:
        return self._call_sid

    @property
    def closed(self) -> bool:
        return self._closed

    @property
    def events(self) -> tuple[dict[str, Any], ...]:
        """JSON control frames mirrored to the caller (marks)."""

        return tuple(self._events)

    # ------------------------------------------------------------------- inbound
    async def handle_message(self, raw: str | bytes | dict[str, Any]) -> None:
        """Handle one Twilio media-stream message."""

        if isinstance(raw, (bytes, bytearray)):
            raw = raw.decode("utf-8", errors="replace")
        payload: Any = raw
        if isinstance(raw, str):
            try:
                payload = json.loads(raw) if raw.strip() else {}
            except json.JSONDecodeError:
                return
        if not isinstance(payload, dict):
            return

        event = payload.get("event")
        if event == "connected":
            return
        if event == "start":
            self._on_start(payload)
            return
        if event == "media":
            await self._on_media(payload)
            return
        if event == "stop":
            self._closed = True
            await self._session.handle_hangup()
            return
        if event == "mark":
            return
        if event == "dtmf":
            return
        if event == "text_turn":  # non-Twilio convenience for tests/tools
            await self._on_text_turn(payload)
            return

    def _on_start(self, payload: dict[str, Any]) -> None:
        start = payload.get("start") or {}
        if isinstance(start, dict):
            self._stream_sid = start.get("streamSid") or payload.get("streamSid")
            self._call_sid = start.get("callSid")
            if self._stream_sid is None:
                self._stream_sid = payload.get("streamSid")

    async def _on_media(self, payload: dict[str, Any]) -> None:
        media = payload.get("media") or {}
        if not isinstance(media, dict):
            return
        if self._stream_sid is None:
            self._stream_sid = payload.get("streamSid")
        encoded = media.get("payload") or ""
        if not encoded:
            return
        try:
            mulaw = base64.b64decode(encoded)
        except (ValueError, TypeError):
            return
        pcm = self.translate_inbound_media(mulaw)
        await self._session.handle_binary_frame(pcm)

    async def _on_text_turn(self, payload: dict[str, Any]) -> None:
        text = str(payload.get("text") or "")
        if text:
            await self._session.handle_text_turn(text)

    # ------------------------------------------------------------------ outbound
    async def send_to_twilio(self, item: Any) -> None:
        """Session ``send`` callback: audio chunks and JSON events -> Twilio."""

        if isinstance(item, (bytes, bytearray, memoryview)):
            await self._send_audio(bytes(item))
            return

        event_type = getattr(item, "type", None)
        if event_type is None:
            return
        data = json.loads(item.to_json()) if hasattr(item, "to_json") else dict(item)
        self._events.append(data)

        if event_type == "audio_clear":
            # Flush Twilio's playback buffer.
            await self._send_json({"event": "clear", "streamSid": self._stream_sid})
            return
        if event_type == "call_ended":
            await self._send_json(
                {
                    "event": "mark",
                    "streamSid": self._stream_sid,
                    "mark": {"name": "call_ended", "value": json.dumps(data)},
                }
            )
            return
        await self._send_json(
            {
                "event": "mark",
                "streamSid": self._stream_sid,
                "mark": {"name": str(event_type), "value": json.dumps(data)},
            }
        )

    async def _send_audio(self, chunk: bytes) -> None:
        if not chunk or self._closed:
            return
        if not self._tts_is_pcm16:
            # MP3 cannot be transcoded without ffmpeg; fail loudly instead of
            # streaming noise into a live phone call.
            raise ValueError(
                "telephony playback requires a PCM16 TTS engine "
                "(MP3 chunks cannot be transcoded without ffmpeg)"
            )
        if len(chunk) < 2:
            return
        resampled = resample_pcm16(chunk, self._tts_rate, self._output_rate)
        payload = base64.b64encode(pcm16_to_ulaw(resampled)).decode("ascii")
        await self._send_json(
            {"event": "media", "streamSid": self._stream_sid, "media": {"payload": payload}}
        )

    # ------------------------------------------------------------------- codecs
    def translate_inbound_media(self, mulaw: bytes) -> bytes:
        """mu-law 8kHz -> PCM16 16kHz for the engine."""

        pcm8 = ulaw_to_pcm16(mulaw)
        return resample_pcm16(pcm8, self._input_rate, self._engine_rate)

    def translate_outbound_audio(self, chunk: bytes) -> str:
        """PCM16 (TTS rate) -> base64 mu-law 8kHz for Twilio."""

        resampled = resample_pcm16(chunk, self._tts_rate, self._output_rate)
        return base64.b64encode(pcm16_to_ulaw(resampled)).decode("ascii")
