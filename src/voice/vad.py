"""Streaming voice activity detection over 16kHz PCM16 frames.

Defaults follow LLD §7.3:
    * 650ms of trailing silence ends the utterance (end-of-utterance),
    * 15s of uninterrupted silence raises a ``max_silence`` event; the session
      prompts once ("Are you still there?") and ends on the second occurrence.

Backends, in order of preference: Silero (needs torch), WebRTC VAD (needs
``webrtcvad``), then a pure Python/numpy energy detector.  The energy detector
is always available, so tests and local dev never depend on optional packages.
Timing is derived from *audio* duration (frame bytes), never wall clock, which
keeps behaviour deterministic and replayable.
"""

from __future__ import annotations

import math
import struct
from collections import deque
from dataclasses import dataclass
from enum import Enum
from typing import Literal, Protocol, runtime_checkable

from pydantic import BaseModel, ConfigDict, Field

from src.core.config import get_settings

__all__ = [
    "VADConfig",
    "VADEvent",
    "VADEventKind",
    "VADUnavailable",
    "SpeechBackend",
    "EnergyBackend",
    "WebRTCBackend",
    "SileroBackend",
    "VoiceActivityDetector",
    "create_backend",
    "pcm16_rms",
]


class VADUnavailable(RuntimeError):
    """Raised when an explicitly requested VAD backend cannot be loaded."""


class VADConfig(BaseModel):
    """Injectable VAD configuration."""

    model_config = ConfigDict(extra="forbid", frozen=True)

    sample_rate: int = Field(default_factory=lambda: get_settings().voice_sample_rate_hz)
    sample_width: int = 2

    # Energy detector tuning.
    energy_threshold: float = 300.0
    adaptive_noise_floor: bool = True
    noise_floor_initial: float = 40.0
    noise_floor_ceiling: float = 8_000.0
    noise_floor_alpha: float = 0.05
    noise_multiplier: float = 3.0

    # Segmentation.
    speech_start_frames: int = 2
    eou_silence_ms: int = Field(default_factory=lambda: get_settings().voice_eou_silence_ms)
    max_silence_ms: int = Field(
        default_factory=lambda: get_settings().voice_max_silence_seconds * 1000
    )
    min_speech_ms: int = 200
    pre_roll_ms: int = 200

    backend: Literal["auto", "energy", "webrtc", "silero"] = "auto"
    webrtc_aggressiveness: int = Field(default=2, ge=0, le=3)


class VADEventKind(str, Enum):
    SPEECH_START = "speech_start"
    SPEECH_END = "speech_end"
    MAX_SILENCE = "max_silence"


@dataclass(frozen=True, slots=True)
class VADEvent:
    """One detection event produced by :meth:`VoiceActivityDetector.feed`."""

    kind: VADEventKind
    audio: bytes = b""
    duration_ms: float = 0.0
    occurrence: int = 0


def pcm16_rms(frame: bytes) -> float:
    """Root-mean-square amplitude of a PCM16 little-endian frame."""

    if not frame:
        return 0.0
    try:  # numpy is a hard dependency of the project, but never assume it.
        import numpy as np

        samples = np.frombuffer(frame[: len(frame) - (len(frame) % 2)], dtype="<i2")
        if samples.size == 0:
            return 0.0
        return float(np.sqrt(np.mean(np.square(samples.astype(np.float64)))))
    except Exception:  # pragma: no cover - defensive pure Python path
        count = len(frame) // 2
        if count == 0:
            return 0.0
        total = 0
        for (sample,) in struct.iter_unpack("<h", frame[: count * 2]):
            total += sample * sample
        return math.sqrt(total / count)


@runtime_checkable
class SpeechBackend(Protocol):
    """Minimal backend contract consumed by :class:`VoiceActivityDetector`."""

    name: str
    supports_adaptive_threshold: bool

    def energy(self, frame: bytes) -> float: ...

    def is_speech(self, frame: bytes, threshold: float) -> bool: ...


class EnergyBackend:
    """Always-available RMS energy detector (numpy or pure Python)."""

    name = "energy"
    supports_adaptive_threshold = True

    def energy(self, frame: bytes) -> float:
        return pcm16_rms(frame)

    def is_speech(self, frame: bytes, threshold: float) -> bool:
        return self.energy(frame) > threshold


class WebRTCBackend:
    """Thin wrapper over ``webrtcvad`` (optional dependency)."""

    name = "webrtc"
    supports_adaptive_threshold = False

    def __init__(self, config: VADConfig) -> None:
        try:
            import webrtcvad  # type: ignore[import-not-found]
        except Exception as exc:  # pragma: no cover - optional dependency
            raise VADUnavailable(f"webrtcvad unavailable: {exc}") from exc
        self._sample_rate = config.sample_rate
        self._vad = webrtcvad.Vad(config.webrtc_aggressiveness)
        self._bytes_per_30ms = int(config.sample_rate * config.sample_width * 0.03)

    def energy(self, frame: bytes) -> float:
        return pcm16_rms(frame)

    def is_speech(self, frame: bytes, threshold: float) -> bool:
        # webrtcvad only accepts 10/20/30ms frames; degrade to energy otherwise.
        ok_lengths = {
            int(self._sample_rate * 2 * 0.01),
            int(self._sample_rate * 2 * 0.02),
            self._bytes_per_30ms,
        }
        if len(frame) not in ok_lengths:
            return self.energy(frame) > threshold
        try:
            return bool(self._vad.is_speech(frame, self._sample_rate))
        except Exception:  # pragma: no cover - defensive
            return self.energy(frame) > threshold


class SileroBackend:
    """Optional Silero VAD wrapper (requires ``torch``)."""

    name = "silero"
    supports_adaptive_threshold = False
    _WINDOW_SAMPLES = 512

    def __init__(self, config: VADConfig) -> None:
        try:  # pragma: no cover - requires torch + network on first use
            import torch  # type: ignore[import-not-found]

            model, _utils = torch.hub.load(
                repo_or_dir="snakers4/silero-vad",
                model="silero_vad",
                trust_repo=True,
            )
            model.eval()
        except Exception as exc:  # pragma: no cover - optional dependency
            raise VADUnavailable(f"silero-vad unavailable: {exc}") from exc
        self._torch = torch
        self._model = model
        self._sample_rate = config.sample_rate
        self._buffer = bytearray()
        self._last_probability = 0.0

    def energy(self, frame: bytes) -> float:
        return pcm16_rms(frame)

    def is_speech(self, frame: bytes, threshold: float) -> bool:  # pragma: no cover
        self._buffer.extend(frame)
        window_bytes = self._WINDOW_SAMPLES * 2
        while len(self._buffer) >= window_bytes:
            chunk = bytes(self._buffer[:window_bytes])
            del self._buffer[:window_bytes]
            samples = self._torch.frombuffer(chunk, dtype=self._torch.int16)
            audio = samples.to(self._torch.float32) / 32768.0
            self._last_probability = float(self._model(audio, self._sample_rate).item())
        return self._last_probability > 0.5


def create_backend(config: VADConfig) -> SpeechBackend:
    """Build the best available backend, honouring explicit requests."""

    order: list[str]
    if config.backend == "auto":
        order = ["webrtc", "energy"]
    else:
        order = [config.backend]

    for name in order:
        try:
            if name == "silero":
                return SileroBackend(config)
            if name == "webrtc":
                return WebRTCBackend(config)
            return EnergyBackend()
        except VADUnavailable:
            if config.backend != "auto":
                raise
            continue
    return EnergyBackend()


class VoiceActivityDetector:
    """Frame-driven VAD/segmenter.  One instance per call, never shared."""

    def __init__(
        self,
        config: VADConfig | None = None,
        *,
        backend: SpeechBackend | None = None,
    ) -> None:
        self._config = config or VADConfig()
        self._backend = backend or create_backend(self._config)
        self._pre_roll_max_bytes = (
            self._config.sample_rate * self._config.sample_width * self._config.pre_roll_ms // 1000
        )
        self.reset()

    # ---------------------------------------------------------------- ctor state
    def reset(self) -> None:
        cfg = self._config
        self._noise_floor = float(cfg.noise_floor_initial)
        self._pre_roll: deque[bytes] = deque()
        self._pre_roll_bytes = 0
        self._speaking = False
        self._speech_run = 0
        self._silence_ms = 0.0
        self._idle_silence_ms = 0.0
        self._utterance = bytearray()
        self._utterance_ms = 0.0
        self._voice_ms = 0.0
        self._max_silence_count = 0
        self._stream_ms = 0.0

    # ------------------------------------------------------------------- intros
    @property
    def config(self) -> VADConfig:
        return self._config

    @property
    def backend_name(self) -> str:
        return self._backend.name

    @property
    def noise_floor(self) -> float:
        return self._noise_floor

    @property
    def threshold(self) -> float:
        return self._threshold()

    @property
    def is_speaking(self) -> bool:
        return self._speaking

    @property
    def max_silence_occurrences(self) -> int:
        return self._max_silence_count

    @property
    def stream_ms(self) -> float:
        return self._stream_ms

    @property
    def pending_audio_ms(self) -> float:
        return self._utterance_ms

    # ------------------------------------------------------------------ internals
    def _frame_duration_ms(self, byte_count: int) -> float:
        bytes_per_ms = self._config.sample_rate * self._config.sample_width / 1000.0
        return byte_count / bytes_per_ms

    def _threshold(self) -> float:
        cfg = self._config
        base = cfg.energy_threshold
        if cfg.adaptive_noise_floor and self._backend.supports_adaptive_threshold:
            return max(base, min(cfg.noise_floor_ceiling, self._noise_floor) * cfg.noise_multiplier)
        return base

    def _adapt_floor(self, energy: float) -> None:
        cfg = self._config
        if not cfg.adaptive_noise_floor or not self._backend.supports_adaptive_threshold:
            return
        alpha = cfg.noise_floor_alpha
        updated = (1.0 - alpha) * self._noise_floor + alpha * energy
        self._noise_floor = max(0.0, min(cfg.noise_floor_ceiling, updated))

    def _push_pre_roll(self, frame: bytes) -> None:
        if self._pre_roll_max_bytes <= 0:
            return
        self._pre_roll.append(frame)
        self._pre_roll_bytes += len(frame)
        while self._pre_roll_bytes > self._pre_roll_max_bytes and self._pre_roll:
            dropped = self._pre_roll.popleft()
            self._pre_roll_bytes -= len(dropped)

    def _reset_utterance(self) -> None:
        self._speaking = False
        self._speech_run = 0
        self._silence_ms = 0.0
        self._idle_silence_ms = 0.0
        self._utterance = bytearray()
        self._utterance_ms = 0.0
        self._voice_ms = 0.0
        self._pre_roll.clear()
        self._pre_roll_bytes = 0

    # ---------------------------------------------------------------------- feed
    def feed(self, frame: bytes) -> list[VADEvent]:
        """Consume one PCM16 frame and return zero or more detection events."""

        if not frame:
            return []
        frame = bytes(frame)
        if len(frame) % 2:
            frame = frame[: len(frame) - 1]
        if not frame:
            return []

        events: list[VADEvent] = []
        duration_ms = self._frame_duration_ms(len(frame))
        self._stream_ms += duration_ms
        energy = self._backend.energy(frame)
        threshold = self._threshold()
        speech = self._backend.is_speech(frame, threshold)

        if not self._speaking:
            if not speech:
                self._speech_run = 0
                self._idle_silence_ms += duration_ms
                self._adapt_floor(energy)
                self._push_pre_roll(frame)
                if self._idle_silence_ms >= self._config.max_silence_ms:
                    self._max_silence_count += 1
                    self._idle_silence_ms = 0.0
                    self._pre_roll.clear()
                    self._pre_roll_bytes = 0
                    events.append(
                        VADEvent(
                            VADEventKind.MAX_SILENCE,
                            duration_ms=duration_ms,
                            occurrence=self._max_silence_count,
                        )
                    )
                return events

            self._speech_run += 1
            self._push_pre_roll(frame)
            if self._speech_run < max(1, self._config.speech_start_frames):
                return events

            pre_roll = b"".join(self._pre_roll)
            self._pre_roll.clear()
            self._pre_roll_bytes = 0
            self._speaking = True
            self._speech_run = 0
            self._max_silence_count = 0
            self._idle_silence_ms = 0.0
            self._silence_ms = 0.0
            self._utterance = bytearray(pre_roll)
            self._utterance_ms = self._frame_duration_ms(len(pre_roll))
            self._voice_ms = duration_ms
            events.append(VADEvent(VADEventKind.SPEECH_START, duration_ms=self._utterance_ms))
            return events

        # ---- already inside an utterance -------------------------------------
        self._utterance += frame
        self._utterance_ms += duration_ms
        if speech:
            self._silence_ms = 0.0
            self._voice_ms += duration_ms
        else:
            self._silence_ms += duration_ms

        if self._silence_ms >= self._config.eou_silence_ms:
            audio = bytes(self._utterance)
            total_ms = self._utterance_ms
            voice_ms = self._voice_ms
            self._reset_utterance()
            if voice_ms >= self._config.min_speech_ms:
                events.append(
                    VADEvent(VADEventKind.SPEECH_END, audio=audio, duration_ms=total_ms)
                )
            else:
                # A sub-200ms blip is noise, not an utterance: report it empty so
                # the session can ignore it without paying for an ASR round trip.
                events.append(
                    VADEvent(VADEventKind.SPEECH_END, audio=b"", duration_ms=total_ms)
                )
        return events

    def flush(self) -> VADEvent | None:
        """Force-close the current utterance (used on barge-in / hangup)."""

        if not self._speaking:
            return None
        audio = bytes(self._utterance)
        total_ms = self._utterance_ms
        voice_ms = self._voice_ms
        self._reset_utterance()
        if voice_ms < self._config.min_speech_ms:
            return None
        return VADEvent(VADEventKind.SPEECH_END, audio=audio, duration_ms=total_ms)
