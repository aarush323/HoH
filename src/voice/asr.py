"""In-memory speech recognition for the streaming voice engine (LLD §7.3).

Zero disk I/O: the utterance PCM is wrapped in a WAV header inside an
``io.BytesIO`` buffer and uploaded from memory.

Two fixes over the legacy ``voice_agent/transcribe.py``:

1. **Fixed ``quality_check``** — single-word *valid intents* (``yes``, ``no``,
   ``ok``, ``haan``, ``nahi``, ``sure``, ``stop``, ``help``, ``transfer``, ...)
   are accepted instead of being rejected for having fewer than two words.
   Quality is instead driven by Whisper's own ``no_speech_prob`` /
   ``avg_logprob`` signals plus a small hallucination blocklist.
2. **No ``"PICT, Aarush, Rahul"`` demo prompt** — the transcribe prompt is gone
   (and configurable) so English and Hinglish are both auto-detected.

``transcribe_callable`` is injectable so unit tests never hit the network.
"""

from __future__ import annotations

import asyncio
import inspect
import io
import time
import wave
from dataclasses import dataclass, field
from typing import Any, Awaitable, Callable, Literal

from pydantic import BaseModel, ConfigDict, Field

from src.core.config import get_settings
from src.core.resilience import (
    CircuitBreaker,
    CircuitOpenError,
    get_circuit_breaker,
)

__all__ = [
    "ASRConfig",
    "TranscriptResult",
    "ASRError",
    "SINGLE_WORD_INTENTS",
    "HALLUCINATIONS",
    "quality_check",
    "pcm_to_wav_bytes",
    "GroqWhisperASR",
    "transcribe_pcm",
]

#: Single-word utterances that are perfectly valid turns in a confirmation flow.
SINGLE_WORD_INTENTS: frozenset[str] = frozenset(
    {
        "yes",
        "yeah",
        "yep",
        "no",
        "nope",
        "ok",
        "okay",
        "sure",
        "haan",
        "nahi",
        "stop",
        "help",
        "transfer",
    }
)

#: Whisper emits these on silence / background noise.
HALLUCINATIONS: frozenset[str] = frozenset(
    {
        "thank you",
        "thank you.",
        "thanks",
        "thanks.",
        "thanks for watching",
        "thanks for watching!",
        "please subscribe",
        "bye",
        "bye.",
        "bye bye",
        "bye bye.",
        "amém",
        "amen",
        "you",
        "so",
        ".",
        "...",
        "[music]",
        "(music)",
        "[silence]",
        "subtitles by the amara.org community",
    }
)

Quality = Literal["ok", "low"]


class ASRConfig(BaseModel):
    """Injectable ASR configuration."""

    model_config = ConfigDict(extra="forbid", frozen=True)

    model: str = Field(default_factory=lambda: get_settings().groq_asr_model)
    api_key: str | None = Field(default_factory=lambda: get_settings().groq_api_key)
    api_base: str = "https://api.groq.com/openai/v1"
    language: str | None = None  # None -> Whisper auto-detect (English + Hinglish)
    prompt: str | None = None  # deliberately no hardcoded demo prompt
    temperature: float = 0.0
    timeout_s: float = 8.0
    sample_rate: int = Field(default_factory=lambda: get_settings().voice_sample_rate_hz)
    demo_mode: bool = Field(default_factory=lambda: get_settings().demo_mode)
    demo_fallback_text: str = ""
    min_utterance_ms: int = 200
    max_no_speech_prob: float = 0.6
    min_avg_logprob: float = -1.0


@dataclass(frozen=True, slots=True)
class ASRError:
    """Structured, non-raising failure description."""

    code: str
    message: str
    recoverable: bool = True


@dataclass(slots=True)
class TranscriptResult:
    """Result of one transcription attempt."""

    text: str = ""
    quality: Quality = "low"
    language: str | None = None
    no_speech_prob: float | None = None
    avg_logprob: float | None = None
    duration_ms: float = 0.0
    engine: str = "groq-whisper"
    error: ASRError | None = None
    raw: dict[str, Any] = field(default_factory=dict)

    @property
    def usable(self) -> bool:
        return self.error is None and self.quality == "ok" and bool(self.text.strip())


def _normalize(text: str) -> str:
    return " ".join((text or "").strip().lower().split())


def quality_check(
    text: str,
    *,
    no_speech_prob: float | None = None,
    avg_logprob: float | None = None,
    max_no_speech_prob: float = 0.6,
    min_avg_logprob: float = -1.0,
) -> Quality:
    """Decide whether a transcript is usable.

    Single-word *valid intents* are explicitly allowlisted (the legacy
    ``len(words) < 2`` rejection is the bug being fixed) and confidence signals
    from Whisper take over from raw word count.
    """

    normalized = _normalize(text)
    if not normalized:
        return "low"

    stripped = normalized.strip(" .,!?;:\"'")
    if stripped in SINGLE_WORD_INTENTS:
        # A crisp "yes"/"haan" is a legitimate turn even with noisy acoustics,
        # unless Whisper itself is confident there was no speech at all.
        if no_speech_prob is not None and no_speech_prob > max(0.9, max_no_speech_prob):
            return "low"
        return "ok"

    if normalized in HALLUCINATIONS or stripped in HALLUCINATIONS:
        return "low"
    if no_speech_prob is not None and no_speech_prob > max_no_speech_prob:
        return "low"
    if avg_logprob is not None and avg_logprob < min_avg_logprob:
        return "low"
    if stripped in {"", "you", "so", "the", "a"}:
        return "low"
    return "ok"


def pcm_to_wav_bytes(
    pcm: bytes,
    *,
    sample_rate: int = 16_000,
    channels: int = 1,
    sample_width: int = 2,
) -> bytes:
    """Wrap raw PCM16 in a WAV container entirely in memory."""

    if not pcm:
        pcm = b"\x00\x00"
    if len(pcm) % 2:
        pcm = pcm + b"\x00"
    buffer = io.BytesIO()
    with wave.open(buffer, "wb") as wav:
        wav.setnchannels(channels)
        wav.setsampwidth(sample_width)
        wav.setframerate(sample_rate)
        wav.writeframes(pcm)
    return buffer.getvalue()


def _wav_duration_ms(pcm: bytes, sample_rate: int, sample_width: int = 2) -> float:
    frames = len(pcm) // max(1, sample_width)
    return frames / max(1, sample_rate) * 1000.0


#: ``transcribe_callable(pcm, sample_rate) -> TranscriptResult | dict | str``
TranscribeCallable = Callable[..., Awaitable[Any] | Any]


class GroqWhisperASR:
    """Async Groq ``whisper-large-v3-turbo`` client with structured failures."""

    def __init__(
        self,
        config: ASRConfig | None = None,
        *,
        transcribe_callable: TranscribeCallable | None = None,
        http_post: Callable[..., Awaitable[dict[str, Any]]] | None = None,
        circuit_breaker: CircuitBreaker | None = None,
    ) -> None:
        self._config = config or ASRConfig()
        self._transcribe_callable = transcribe_callable
        self._http_post = http_post
        self._circuit_breaker = circuit_breaker

    def _breaker(self) -> CircuitBreaker:
        if self._circuit_breaker is None:
            self._circuit_breaker = get_circuit_breaker(
                f"asr:{self._config.api_base.rstrip('/')}",
                settings=get_settings(),
            )
        return self._circuit_breaker

    @property
    def config(self) -> ASRConfig:
        return self._config

    @property
    def available(self) -> bool:
        return bool(self._transcribe_callable or self._config.api_key or self._config.demo_mode)

    async def transcribe(self, pcm: bytes, *, sample_rate: int | None = None) -> TranscriptResult:
        """Transcribe one utterance.  Never raises; failures are structured."""

        rate = sample_rate or self._config.sample_rate
        started = time.perf_counter()
        duration_ms = _wav_duration_ms(pcm, rate)

        if duration_ms < self._config.min_utterance_ms:
            return TranscriptResult(
                engine="skipped",
                duration_ms=0.0,
                error=ASRError("too_short", f"utterance was {duration_ms:.0f}ms"),
            )

        try:
            if self._transcribe_callable is not None:
                raw = self._transcribe_callable(pcm, rate)
                if inspect.isawaitable(raw):
                    raw = await raw
                return self._coerce(raw, started, engine="injected")

            if not self._config.api_key:
                return self._no_key_result()

            breaker = self._breaker()
            try:
                breaker.before_call()
            except CircuitOpenError as exc:
                return TranscriptResult(
                    engine="groq-whisper",
                    duration_ms=round((time.perf_counter() - started) * 1000.0, 2),
                    error=ASRError(
                        "circuit_open",
                        str(exc),
                        recoverable=True,
                    ),
                    raw={"circuit_open": True},
                )
            try:
                raw = await self._request(pcm, rate)
            except asyncio.CancelledError:
                breaker.release_probe()
                raise
            except Exception:
                breaker.record_failure()
                raise
            breaker.record_success()
            return self._coerce(raw, started, engine="groq-whisper")
        except asyncio.CancelledError:
            raise
        except Exception as exc:  # noqa: BLE001 - structured failure by contract
            return TranscriptResult(
                engine="groq-whisper",
                duration_ms=round((time.perf_counter() - started) * 1000.0, 2),
                error=ASRError("asr_request_failed", str(exc)),
            )

    # ------------------------------------------------------------------ helpers
    def _no_key_result(self) -> TranscriptResult:
        if self._config.demo_mode:
            text = self._config.demo_fallback_text or ""
            return TranscriptResult(
                text=text,
                quality=quality_check(
                    text,
                    max_no_speech_prob=self._config.max_no_speech_prob,
                    min_avg_logprob=self._config.min_avg_logprob,
                ),
                engine="demo_fallback",
                error=None if text else ASRError("asr_unavailable", "DEMO_MODE without demo transcript"),
            )
        return TranscriptResult(
            engine="unavailable",
            error=ASRError("asr_unavailable", "GROQ_API_KEY is not configured"),
        )

    async def _request(self, pcm: bytes, sample_rate: int) -> dict[str, Any]:
        wav_bytes = pcm_to_wav_bytes(pcm, sample_rate=sample_rate)
        if self._http_post is not None:
            return await self._http_post(wav_bytes)

        import httpx  # imported lazily so unit tests never touch the network

        data: dict[str, str] = {
            "model": self._config.model,
            "response_format": "verbose_json",
            "temperature": str(self._config.temperature),
        }
        if self._config.language:
            data["language"] = self._config.language
        if self._config.prompt:
            data["prompt"] = self._config.prompt

        headers = {"Authorization": f"Bearer {self._config.api_key}"}
        url = f"{self._config.api_base.rstrip('/')}/audio/transcriptions"
        timeout = httpx.Timeout(self._config.timeout_s)
        async with httpx.AsyncClient(timeout=timeout) as client:
            response = await client.post(
                url,
                headers=headers,
                data=data,
                files={"file": ("utterance.wav", wav_bytes, "audio/wav")},
            )
            response.raise_for_status()
            return response.json()

    def _coerce(self, raw: Any, started: float, *, engine: str) -> TranscriptResult:
        elapsed_ms = round((time.perf_counter() - started) * 1000.0, 2)

        if isinstance(raw, TranscriptResult):
            return raw
        if isinstance(raw, str):
            return TranscriptResult(
                text=raw,
                quality=quality_check(
                    raw,
                    max_no_speech_prob=self._config.max_no_speech_prob,
                    min_avg_logprob=self._config.min_avg_logprob,
                ),
                duration_ms=elapsed_ms,
                engine=engine,
            )
        if not isinstance(raw, dict):
            return TranscriptResult(
                duration_ms=elapsed_ms,
                engine=engine,
                error=ASRError("asr_bad_response", f"unexpected ASR payload: {type(raw)!r}"),
            )

        text = str(raw.get("text") or "")
        no_speech_prob = _as_float(raw.get("no_speech_prob"))
        avg_logprob = _as_float(raw.get("avg_logprob"))
        segments = raw.get("segments")
        if isinstance(segments, list) and segments:
            if no_speech_prob is None:
                no_speech_prob = _as_float(segments[0].get("no_speech_prob"))
            probs = [p for p in (_as_float(s.get("avg_logprob")) for s in segments) if p is not None]
            if avg_logprob is None and probs:
                avg_logprob = sum(probs) / len(probs)

        return TranscriptResult(
            text=text.strip(),
            quality=quality_check(
                text,
                no_speech_prob=no_speech_prob,
                avg_logprob=avg_logprob,
                max_no_speech_prob=self._config.max_no_speech_prob,
                min_avg_logprob=self._config.min_avg_logprob,
            ),
            language=raw.get("language"),
            no_speech_prob=no_speech_prob,
            avg_logprob=avg_logprob,
            duration_ms=elapsed_ms,
            engine=engine,
            raw=raw,
        )


def _as_float(value: Any) -> float | None:
    try:
        if value is None:
            return None
        return float(value)
    except (TypeError, ValueError):
        return None


async def transcribe_pcm(
    pcm: bytes,
    config: ASRConfig | None = None,
    *,
    sample_rate: int | None = None,
    **kwargs: Any,
) -> TranscriptResult:
    """Convenience one-shot helper."""

    return await GroqWhisperASR(config, **kwargs).transcribe(pcm, sample_rate=sample_rate)
