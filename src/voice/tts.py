"""Streaming, sentence-chunked TTS that never touches the disk (LLD §7.3).

Each agent reply is split into sentences.  Every sentence is synthesised as an
async stream and yielded to the caller as soon as bytes arrive, so the browser
can start playing while later sentences are still being synthesised.

Barge-in support: :meth:`StreamingTTS.speak` returns an ``asyncio.Task`` that the
session can cancel via :meth:`StreamingTTS.cancel`.  Cancellation is idempotent
and records ``cancelled=True`` for telemetry.

The default engine is ``edge-tts`` (in-memory MP3 chunks).  ``synthesizer`` is
injectable for tests, and a null engine keeps text-only dev mode working when
``edge-tts`` is not installed.
"""

from __future__ import annotations

import asyncio
import inspect
import re
import time
from dataclasses import dataclass
from typing import Any, AsyncIterator, Awaitable, Callable, Literal, Sequence, Union

from pydantic import BaseModel, ConfigDict, Field

from src.core.config import get_settings

__all__ = [
    "TTSConfig",
    "TTSStats",
    "TTSEngineUnavailable",
    "split_sentences",
    "StreamingTTS",
    "NullSynthesizer",
]

_SENTENCE_BOUNDARY = re.compile(r"(?<=[.!?\u2026])\s+|\n+")
_TINY_FRAGMENT_CHARS = 12

AudioChunk = bytes
Synthesizer = Callable[[str], Union[AsyncIterator[AudioChunk], Awaitable[Any], Sequence[AudioChunk], Any]]
ChunkSink = Callable[[bytes], Awaitable[None]]


class TTSEngineUnavailable(RuntimeError):
    """Raised when an explicitly requested TTS engine cannot be used."""


class TTSConfig(BaseModel):
    """Injectable TTS configuration."""

    model_config = ConfigDict(extra="forbid", frozen=True)

    engine: Literal["edge", "null"] = Field(default_factory=lambda: get_settings().tts_provider)
    voice: str = Field(default_factory=lambda: get_settings().tts_voice)
    rate: str = "+0%"
    pitch: str = "+0Hz"
    volume: str = "+0%"
    max_chunk_chars: int = 220
    sample_rate: int = 24_000  # edge-tts MP3 output sample rate
    first_byte_timeout_seconds: float = 5.0
    total_timeout_seconds: float = 20.0


@dataclass(slots=True)
class TTSStats:
    """Per-utterance telemetry returned once speaking finishes."""

    text: str = ""
    sentences: int = 0
    chunks: int = 0
    bytes_sent: int = 0
    first_byte_ms: float | None = None
    total_ms: float | None = None
    cancelled: bool = False
    engine: str = "edge"
    error: str | None = None

    def as_dict(self) -> dict[str, Any]:
        return {
            "sentences": self.sentences,
            "chunks": self.chunks,
            "bytes_sent": self.bytes_sent,
            "first_byte_ms": self.first_byte_ms,
            "total_ms": self.total_ms,
            "cancelled": self.cancelled,
            "engine": self.engine,
            "error": self.error,
        }


def split_sentences(text: str, *, max_chars: int = 220) -> list[str]:
    """Split text into TTS-sized chunks on sentence boundaries.

    Never returns empty strings.  Very long sentences are hard-wrapped on the
    last space before ``max_chars`` so a single stream never blocks playback.
    """

    cleaned = (text or "").strip()
    if not cleaned:
        return []

    parts = [part.strip() for part in _SENTENCE_BOUNDARY.split(cleaned) if part.strip()]
    wrapped: list[str] = []
    for part in parts:
        current = part
        while len(current) > max_chars > 0:
            cut = current.rfind(" ", 0, max_chars)
            if cut <= 0:
                cut = max_chars
            head = current[:cut].strip()
            if head:
                wrapped.append(head)
            current = current[cut:].strip()
        if current:
            wrapped.append(current)

    merged: list[str] = []
    for chunk in wrapped:
        if (
            merged
            and len(chunk) <= _TINY_FRAGMENT_CHARS
            and not chunk.endswith((".", "!", "?"))
        ):
            merged[-1] = f"{merged[-1]} {chunk}"
        else:
            merged.append(chunk)
    return merged


class NullSynthesizer:
    """Synthesises nothing (text-only mode: transcripts still stream)."""

    name = "null"

    def __call__(self, sentence: str) -> AsyncIterator[bytes]:
        return self._empty(sentence)

    @staticmethod
    async def _empty(sentence: str) -> AsyncIterator[bytes]:
        if False:  # pragma: no cover - makes this an async generator
            yield b""


class StreamingTTS:
    """Per-call streaming TTS controller.  Never shared between sessions."""

    def __init__(
        self,
        config: TTSConfig | None = None,
        *,
        synthesizer: Synthesizer | None = None,
        clock: Callable[[], float] = time.perf_counter,
    ) -> None:
        self._config = config or TTSConfig()
        self._clock = clock
        self._cancel_event = asyncio.Event()
        self._task: asyncio.Task[None] | None = None
        self._sink: ChunkSink | None = None
        self._stats = TTSStats(engine="injected" if synthesizer else self._config.engine)
        self._synthesizer = synthesizer or self._build_engine(self._config)

    # ------------------------------------------------------------------- intro
    @property
    def config(self) -> TTSConfig:
        return self._config

    @property
    def engine(self) -> str:
        return self._stats.engine

    @property
    def stats(self) -> TTSStats:
        return self._stats

    @property
    def task(self) -> asyncio.Task[None] | None:
        return self._task

    @property
    def first_byte_ms(self) -> float | None:
        return self._stats.first_byte_ms

    @property
    def cancelled(self) -> bool:
        return self._stats.cancelled

    @property
    def is_speaking(self) -> bool:
        return self._task is not None and not self._task.done()

    def reset(self) -> None:
        self._cancel_event = asyncio.Event()
        self._task = None
        self._sink = None
        self._stats = TTSStats(engine=self._stats.engine)

    # ------------------------------------------------------------------ engines
    def _build_engine(self, config: TTSConfig) -> Synthesizer:
        if config.engine == "null":
            return NullSynthesizer()
        try:  # pragma: no cover - optional dependency
            import edge_tts  # type: ignore[import-not-found]  # noqa: F401
        except ImportError:
            # Graceful degradation: text-only mode, still valid for dev/tests.
            self._stats.engine = "null"
            return NullSynthesizer()
        return self._edge_synthesizer(config)

    def _edge_synthesizer(self, config: TTSConfig) -> Synthesizer:  # pragma: no cover
        async def _synth(sentence: str) -> AsyncIterator[bytes]:
            import edge_tts  # type: ignore[import-not-found]

            communicate = edge_tts.Communicate(
                sentence,
                config.voice,
                rate=config.rate,
                pitch=config.pitch,
                volume=config.volume,
            )
            async for chunk in communicate.stream():
                if chunk.get("type") == "audio":
                    data = chunk.get("data")
                    if data:
                        yield bytes(data)

        return _synth

    async def _iter_synth(self, sentence: str) -> AsyncIterator[bytes]:
        result: Any = self._synthesizer(sentence)
        if inspect.isasyncgen(result) or hasattr(result, "__aiter__"):
            async for chunk in result:
                if chunk:
                    yield bytes(chunk)
            return
        if inspect.isawaitable(result):
            value = await result
            if isinstance(value, (bytes, bytearray, memoryview)):
                if value:
                    yield bytes(value)
                return
            if value is None:
                return
            if hasattr(value, "__aiter__"):
                async for chunk in value:
                    if chunk:
                        yield bytes(chunk)
                return
            for chunk in value:
                if chunk:
                    yield bytes(chunk)
            return
        if result is None:
            return
        for chunk in result:
            if chunk:
                yield bytes(chunk)

    # ------------------------------------------------------------------ streams
    async def stream(self, text: str) -> AsyncIterator[bytes]:
        """Yield audio chunks sentence by sentence, stopping on cancel."""

        sentences = split_sentences(text, max_chars=self._config.max_chunk_chars)
        for sentence in sentences:
            if self._cancel_event.is_set():
                return
            async for chunk in self._iter_synth(sentence):
                if self._cancel_event.is_set():
                    return
                yield chunk

    def speak(self, text: str, on_chunk: ChunkSink) -> asyncio.Task[None]:
        """Start streaming ``text`` to ``on_chunk``; returns a cancellable task."""

        if self.is_speaking:  # pragma: no cover - defensive, session serialises turns
            raise RuntimeError("StreamingTTS.speak called while already speaking")

        previous_engine = self._stats.engine
        self.reset()
        self._stats.engine = previous_engine
        self._stats.text = text
        self._sink = on_chunk
        self._task = asyncio.create_task(self._run(text), name="voice-tts-speak")
        return self._task

    async def _run(self, text: str) -> None:
        started = self._clock()
        self._stats.sentences = len(split_sentences(text, max_chars=self._config.max_chunk_chars))
        try:
            await asyncio.wait_for(
                self._run_stream(text, started),
                timeout=self._config.total_timeout_seconds,
            )
        except asyncio.CancelledError:
            self._stats.cancelled = True
            raise
        except asyncio.TimeoutError:
            self._stats.error = (
                f"TTS timed out after {self._config.total_timeout_seconds:g}s"
            )
        except Exception as exc:  # noqa: BLE001 - engine/network failure is telemetry
            self._stats.error = str(exc)
        finally:
            self._stats.total_ms = round((self._clock() - started) * 1000.0, 2)

    async def _run_stream(self, text: str, started: float) -> None:
        iterator = self.stream(text).__aiter__()
        try:
            while True:
                try:
                    if self._stats.first_byte_ms is None:
                        chunk = await asyncio.wait_for(
                            iterator.__anext__(),
                            timeout=self._config.first_byte_timeout_seconds,
                        )
                    else:
                        chunk = await iterator.__anext__()
                except StopAsyncIteration:
                    break
                if self._cancel_event.is_set():
                    break
                if self._sink is None:  # pragma: no cover - defensive
                    break
                if self._stats.first_byte_ms is None:
                    self._stats.first_byte_ms = round((self._clock() - started) * 1000.0, 2)
                self._stats.chunks += 1
                self._stats.bytes_sent += len(chunk)
                await self._sink(chunk)
        except asyncio.TimeoutError:
            self._stats.error = (
                f"TTS first byte timed out after {self._config.first_byte_timeout_seconds:g}s"
            )
        finally:
            aclose = getattr(iterator, "aclose", None)
            if callable(aclose):
                try:
                    await aclose()
                except Exception:  # noqa: BLE001 - cleanup must not mask the result
                    pass

    async def wait(self) -> TTSStats:
        """Await completion of the active utterance; never raises on cancel."""

        task = self._task
        if task is None:
            return self._stats
        await asyncio.gather(task, return_exceptions=True)
        return self._stats

    async def cancel(self) -> bool:
        """Cancel the active utterance for barge-in.  Idempotent."""

        self._cancel_event.set()
        task = self._task
        if task is None or task.done():
            if task is not None and task.cancelled():
                self._stats.cancelled = True
            return False
        task.cancel()
        await asyncio.gather(task, return_exceptions=True)
        self._stats.cancelled = True
        return True
