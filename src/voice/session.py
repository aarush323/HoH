"""Per-call ``VoiceSession``: the browser-native streaming voice engine (LLD §7).

Design constraints:

* one instance per WebSocket connection — zero globals, zero module-level
  mutable state, zero temp files on disk;
* binary PCM16 frames in, chunked TTS audio + JSON events out, through a single
  injectable async ``send`` callback;
* barge-in cancels the active ``asyncio.Task`` inside :class:`StreamingTTS` and
  emits ``audio_clear`` so the browser flushes its playback queue;
* ``text_turn`` frames drive the *identical* state machine (accessibility and
  mic-less testing);
* ASR, TTS, LLM and the answer generator are all injectable so unit tests run
  fully offline.
"""

from __future__ import annotations

import asyncio
import inspect
import json
import time
from dataclasses import dataclass, field
from typing import Any, Awaitable, Callable, Sequence

from pydantic import BaseModel, ConfigDict, Field

from src.core.metrics import observe_voice_turn
from src.domain.enums import DEFAULT_MAX_VOICE_TURNS, VoiceOutcome
from .guardrails import (
    TRANSFER_TEXT,
    build_corrective_messages,
    check_response,
    render_prompt,
)
from .asr import GroqWhisperASR, TranscriptResult, quality_check
from .protocol import (
    AgentAudioEndEvent,
    AgentAudioStartEvent,
    AudioClearEvent,
    CallEndedEvent,
    ErrorEvent,
    IntentDetectedEvent,
    InvalidFrameError,
    MetricsEvent,
    SessionReadyEvent,
    UserTranscriptFinalEvent,
    parse_client_frame,
)
from .state_machine import (
    CallContext,
    TurnDecision,
    VoiceStage,
    VoiceStateMachine,
)
from .tts import StreamingTTS, TTSStats
from .vad import VADEventKind, VADEvent, VoiceActivityDetector

__all__ = ["VoiceSessionConfig", "VoiceSession", "SendCallable"]

#: ``send`` receives either a pydantic server event or a raw TTS audio chunk.
SendCallable = Callable[[Any], Awaitable[None]]
#: LLM contract: flattened prompt in, reply text out.
LLMCallable = Callable[[str], Awaitable[str]]

DEFAULT_UNGROUNDED_REPLY = (
    "That's a great question — a specialist can walk you through the details. "
    "Would you like me to arrange a call?"
)

_OUTCOMES = frozenset(outcome.value for outcome in VoiceOutcome)


class VoiceSessionConfig(BaseModel):
    """Injectable session behaviour knobs."""

    model_config = ConfigDict(extra="forbid", frozen=True)

    max_turns: int = Field(default=DEFAULT_MAX_VOICE_TURNS, ge=1, le=20)
    silence_prompt: str = "Are you still there?"
    max_consecutive_unclear: int = 2
    opening_ttfa_budget_ms: float = 600.0
    sentence_max_chars: int = 220


@dataclass(slots=True)
class TurnMetrics:
    """Latency telemetry for one turn (milliseconds)."""

    turn: int
    asr_ms: float = 0.0
    llm_ms: float = 0.0
    tts_first_byte_ms: float | None = None


@dataclass(slots=True)
class _SummaryState:
    asr_ms: list[float] = field(default_factory=list)
    llm_ms: list[float] = field(default_factory=list)
    tts_first_byte_ms: list[float] = field(default_factory=list)


class VoiceSession:
    """One live call.  Never share an instance between connections."""

    def __init__(
        self,
        session_id: str,
        context: CallContext,
        *,
        send: SendCallable,
        asr: GroqWhisperASR | Callable[..., Any] | None = None,
        tts: StreamingTTS | None = None,
        llm: LLMCallable | None = None,
        answerer: LLMCallable | None = None,
        vad: VoiceActivityDetector | None = None,
        config: VoiceSessionConfig | None = None,
        clock: Callable[[], float] = time.perf_counter,
    ) -> None:
        self.session_id = session_id
        self._context = context
        self._send = send
        self._asr = asr if asr is not None else GroqWhisperASR()
        self._tts = tts if tts is not None else StreamingTTS()
        self._llm = llm
        self._answerer = answerer
        self._vad = vad if vad is not None else VoiceActivityDetector()
        self._config = config or VoiceSessionConfig(max_turns=context.max_turns)
        self._clock = clock

        self._machine = VoiceStateMachine(context)
        self._lock = asyncio.Lock()
        self._started = False
        self._ended = False
        self._started_at: float | None = None
        self._finished_at: float | None = None

        self._opening_task: asyncio.Task[None] | None = None
        self._turn_task: asyncio.Task[None] | None = None
        self._prompt_task: asyncio.Task[None] | None = None

        self._opening_ttfa_ms: float | None = None
        self._consecutive_unclear = 0
        self._barge_ins = 0
        self._silence_timeouts = 0
        self._guardrail_regenerations = 0
        self._guardrail_transfers = 0
        self._turn_metrics: list[TurnMetrics] = []
        self._latency = _SummaryState()
        self._last_outcome: str | None = None
        self._last_escalate = False
        self._end_reason: str | None = None

    # ------------------------------------------------------------------ accessors
    @property
    def context(self) -> CallContext:
        return self._context

    @property
    def state(self) -> VoiceStateMachine:
        return self._machine

    @property
    def tts(self) -> StreamingTTS:
        return self._tts

    @property
    def vad(self) -> VoiceActivityDetector:
        return self._vad

    @property
    def started(self) -> bool:
        return self._started

    @property
    def ended(self) -> bool:
        return self._ended

    @property
    def turn(self) -> int:
        return self._machine.turn

    @property
    def stage(self) -> VoiceStage:
        return self._machine.stage

    @property
    def history(self) -> tuple[Any, ...]:
        return self._machine.history

    @property
    def active_tts_task(self) -> asyncio.Task[None] | None:
        return self._tts.task

    @property
    def opening_ttfa_ms(self) -> float | None:
        return self._opening_ttfa_ms

    @property
    def barge_in_count(self) -> int:
        return self._barge_ins

    @property
    def guardrail_regenerations(self) -> int:
        return self._guardrail_regenerations

    @property
    def guardrail_transfers(self) -> int:
        return self._guardrail_transfers

    # -------------------------------------------------------------------- plumbing
    async def _emit(self, event: Any) -> None:
        await self._send(event)

    async def _emit_audio(self, chunk: bytes) -> None:
        if chunk:
            await self._send(chunk)

    async def _emit_error(self, code: str, message: str, *, recoverable: bool = True) -> None:
        await self._emit(ErrorEvent(code=code, message=message, recoverable=recoverable))

    # ----------------------------------------------------------------------- start
    async def start(self) -> None:
        """Emit ``session_ready`` and begin the templated opening (no LLM wait)."""

        if self._started:
            return
        self._started = True
        self._started_at = self._clock()

        await self._emit(
            SessionReadyEvent(
                session_id=self.session_id,
                customer_name=self._context.customer_name,
                max_turns=self._config.max_turns,
                stage=self._machine.stage.value,
            )
        )

        turn = self._machine.begin_turn()
        opening = self._machine.opening()
        self._machine.add_agent(opening)
        await self._emit(AgentAudioStartEvent(turn=turn, text=opening))
        self._opening_task = asyncio.create_task(
            self._opening_sequence(turn, opening), name=f"voice-opening-{self.session_id}"
        )

    async def _opening_sequence(self, turn: int, text: str) -> None:
        stats = await self._play_agent_text(text)
        self._opening_ttfa_ms = stats.first_byte_ms
        if not self._ended:
            await self._emit(AgentAudioEndEvent(turn=turn))
            await self._emit(
                MetricsEvent(
                    turn=turn,
                    asr_ms=0,
                    llm_ms=0,
                    tts_first_byte_ms=_ms(stats.first_byte_ms),
                )
            )

    # ------------------------------------------------------------------- incoming
    async def handle_message(self, raw: Any) -> None:
        """Dispatch a raw WebSocket message (bytes or JSON text)."""

        if self._ended:
            return
        try:
            frame = parse_client_frame(raw)
        except InvalidFrameError as exc:
            await self._emit_error("invalid_frame", str(exc), recoverable=True)
            return

        if isinstance(frame, bytes):
            await self.handle_binary_frame(frame)
            return

        kind = getattr(frame, "type", None)
        if kind == "text_turn":
            await self.handle_text_turn(frame.text)  # type: ignore[union-attr]
        elif kind == "barge_in":
            await self.handle_barge_in()
        elif kind == "hangup":
            await self.handle_hangup()
        else:  # pragma: no cover - parse_client_frame rejects these
            await self._emit_error("unsupported_frame", f"unsupported frame: {kind!r}")

    async def handle_binary_frame(self, frame: bytes) -> None:
        """Feed one PCM16 16kHz frame into the VAD / barge-in path."""

        if self._ended or not frame:
            return
        if len(frame) % 2:
            frame = frame[: len(frame) - 1]
            if not frame:
                return

        for event in self._vad.feed(frame):
            if event.kind is VADEventKind.SPEECH_START:
                if self._tts.is_speaking or self._is_opening_playing():
                    await self._barge_in()
            elif event.kind is VADEventKind.SPEECH_END:
                if event.audio:
                    self._schedule_turn(event.audio)
            elif event.kind is VADEventKind.MAX_SILENCE:
                await self._on_max_silence(event)

    def _is_opening_playing(self) -> bool:
        return self._opening_task is not None and not self._opening_task.done()

    def _schedule_turn(self, pcm: bytes) -> None:
        if self._ended:
            return
        if self._turn_task is not None and not self._turn_task.done():
            return  # previous turn still finishing; drop this stale utterance
        self._turn_task = asyncio.create_task(
            self._transcribe_and_respond(pcm), name=f"voice-turn-{self.session_id}"
        )

    # ---------------------------------------------------------------- turn inputs
    async def handle_text_turn(self, text: str) -> None:
        """Mic-less turn: identical state machine, no ASR round trip."""

        if self._ended:
            return
        cleaned = " ".join((text or "").split())
        if not cleaned:
            return
        if self._tts.is_speaking or self._is_opening_playing():
            await self._barge_in()
        await self._process_user_turn(
            cleaned, asr_ms=0.0, quality=quality_check(cleaned), via="text"
        )

    async def handle_barge_in(self) -> None:
        if self._ended:
            return
        await self._barge_in()

    async def handle_hangup(self) -> None:
        if self._ended:
            return
        pending = self._vad.flush()
        if pending is not None and pending.audio and not self._ended:
            # Process the utterance that was cut off by the hangup.
            result, asr_ms = await self._transcribe(pending.audio)
            if result.text.strip() and result.quality == "ok" and not self._ended:
                await self._process_user_turn(
                    result.text, asr_ms=asr_ms, quality=result.quality, via="audio"
                )
        await self._finish(
            self._machine.infer_outcome() or "no_answer", self._machine.escalate, "hangup"
        )

    async def _barge_in(self) -> bool:
        cancelled = await self._tts.cancel()
        self._barge_ins += 1
        # Always tell the browser to flush, even if the task had just finished.
        await self._emit(AudioClearEvent())
        return cancelled

    async def _on_max_silence(self, event: VADEvent) -> None:
        if self._ended:
            return
        # Count per call: VAD occurrences reset whenever speech resumes, but the
        # "Are you still there?" prompt is only allowed once per call.
        self._silence_timeouts += 1
        if self._silence_timeouts <= 1:
            if self._prompt_task is not None and not self._prompt_task.done():
                return
            self._prompt_task = asyncio.create_task(
                self._still_there_prompt(), name=f"voice-prompt-{self.session_id}"
            )
            return
        await self._finish("no_answer", False, "max_silence")

    async def _still_there_prompt(self) -> None:
        turn = max(self._machine.turn, 1)
        text = self._config.silence_prompt
        self._machine.add_agent(text)
        await self._emit(AgentAudioStartEvent(turn=turn, text=text))
        stats = await self._play_agent_text(text)
        if self._ended:
            return
        await self._emit(AgentAudioEndEvent(turn=turn))
        await self._emit(
            MetricsEvent(turn=turn, asr_ms=0, llm_ms=0, tts_first_byte_ms=_ms(stats.first_byte_ms))
        )

    # ------------------------------------------------------------------ ASR path
    async def _transcribe(self, pcm: bytes) -> tuple[TranscriptResult, float]:
        started = self._clock()
        result = await self._call_asr(pcm)
        return result, (self._clock() - started) * 1000.0

    async def _call_asr(self, pcm: bytes) -> TranscriptResult:
        transcribe = getattr(self._asr, "transcribe", None)
        try:
            if transcribe is not None:
                value = transcribe(pcm, sample_rate=16_000)
            else:
                value = self._asr(pcm, 16_000)  # type: ignore[operator]
            if inspect.isawaitable(value):
                value = await value
        except Exception as exc:  # noqa: BLE001 - surface as structured error
            return TranscriptResult(error=None, engine="error", raw={"exception": str(exc)})
        if isinstance(value, TranscriptResult):
            return value
        if isinstance(value, str):
            return TranscriptResult(text=value, quality=quality_check(value))
        if isinstance(value, dict):
            text = str(value.get("text") or "")
            return TranscriptResult(
                text=text,
                quality=value.get("quality") or quality_check(text),
                error=None,
            )
        return TranscriptResult(engine="error", raw={"value": repr(value)})

    async def _transcribe_and_respond(self, pcm: bytes) -> None:
        result, asr_ms = await self._transcribe(pcm)
        if self._ended:
            return
        if result.error is not None:
            await self._emit_error(
                result.error.code,
                result.error.message,
                recoverable=result.error.recoverable,
            )
        if not result.text.strip() or result.quality == "low":
            await self._handle_unclear(asr_ms)
            return
        await self._process_user_turn(result.text, asr_ms=asr_ms, quality=result.quality, via="audio")

    async def _handle_unclear(self, asr_ms: float) -> None:
        async with self._lock:
            if self._ended:
                return
            self._consecutive_unclear += 1
            if self._consecutive_unclear >= self._config.max_consecutive_unclear:
                turn = max(self._machine.turn, 1)
                text = self._machine.closing_line()
                self._machine.add_agent(text)
                await self._emit(AgentAudioStartEvent(turn=turn, text=text))
                stats = await self._play_agent_text(text)
                await self._emit(AgentAudioEndEvent(turn=turn))
                await self._emit(
                    MetricsEvent(
                        turn=turn,
                        asr_ms=_ms(asr_ms),
                        llm_ms=0,
                        tts_first_byte_ms=_ms(stats.first_byte_ms),
                    )
                )
                await self._finish("escalated", True, "unclear_streak")
                return

            turn = max(self._machine.turn, 1)
            text = "Sorry, could you say that once more?"
            self._machine.add_agent(text)
            await self._emit(AgentAudioStartEvent(turn=turn, text=text))
            stats = await self._play_agent_text(text)
            await self._emit(AgentAudioEndEvent(turn=turn))
            await self._emit(
                MetricsEvent(
                    turn=turn,
                    asr_ms=_ms(asr_ms),
                    llm_ms=0,
                    tts_first_byte_ms=_ms(stats.first_byte_ms),
                )
            )

    # ------------------------------------------------------------- turn execution
    async def _process_user_turn(
        self, text: str, *, asr_ms: float, quality: str, via: str
    ) -> None:
        async with self._lock:
            if self._ended:
                return

            turn = self._machine.begin_turn()
            self._machine.add_user(text)
            await self._emit(
                UserTranscriptFinalEvent(
                    turn=turn,
                    text=text,
                    asr_ms=_ms(asr_ms),
                    quality="low" if quality == "low" else "ok",
                )
            )

            intent = await self._machine.classify_async(text)
            await self._emit(
                IntentDetectedEvent(turn=turn, intent=intent.value, stage=self._machine.stage.value)
            )
            decision = await self._machine.decide(intent)

            llm_ms = 0.0
            if decision.prompt is not None:
                started = self._clock()
                reply = await self._generate(decision.prompt, purpose="answer")
                llm_ms = (self._clock() - started) * 1000.0
            else:
                reply = decision.response or ""

            reply, decision = await self._apply_guardrails(reply, decision, turn)
            if decision.needs_clarification:
                self._consecutive_unclear += 1
            else:
                self._consecutive_unclear = 0

            self._machine.add_agent(reply)
            await self._emit(AgentAudioStartEvent(turn=turn, text=reply))
            stats = await self._play_agent_text(reply)
            await self._emit(AgentAudioEndEvent(turn=turn))
            await self._emit(
                MetricsEvent(
                    turn=turn,
                    asr_ms=_ms(asr_ms),
                    llm_ms=_ms(llm_ms),
                    tts_first_byte_ms=_ms(stats.first_byte_ms),
                )
            )
            self._record_metrics(turn, asr_ms, llm_ms, stats.first_byte_ms)

            if decision.terminal:
                await self._finish(
                    decision.outcome or self._machine.infer_outcome(),
                    decision.escalate,
                    decision.escalate_reason or decision.outcome or "terminal",
                )
                return

            if turn >= self._config.max_turns:
                await self._close_on_max_turns(turn)
                return

            if self._consecutive_unclear >= self._config.max_consecutive_unclear:
                await self._finish("escalated", True, "unclear_streak")

    async def _close_on_max_turns(self, turn: int) -> None:
        closing = self._machine.closing_line()
        self._machine.add_agent(closing)
        await self._emit(AgentAudioStartEvent(turn=turn, text=closing))
        await self._play_agent_text(closing)
        await self._emit(AgentAudioEndEvent(turn=turn))
        await self._finish(self._machine.infer_outcome(), self._machine.escalate, "max_turns")

    async def _play_agent_text(self, text: str) -> TTSStats:
        """Stream one agent reply.  ``agent_audio_start`` is emitted by the caller."""

        if not text:
            return TTSStats(engine=self._tts.engine)
        if self._tts.is_speaking:  # pragma: no cover - defensive, lock serialises
            await self._tts.cancel()
        self._tts.speak(text, self._send_chunk)
        stats = await self._tts.wait()
        if stats.error and stats.chunks == 0 and not self._ended:
            await self._emit_error("tts_unavailable", stats.error, recoverable=True)
        return stats

    async def _send_chunk(self, chunk: bytes) -> None:
        if not self._ended:
            await self._emit_audio(chunk)

    # ----------------------------------------------------------------------- LLM
    async def _generate(self, prompt: str, *, purpose: str) -> str:
        llm = self._llm
        if purpose == "answer" and self._answerer is not None:
            llm = self._answerer
        if llm is None:
            # Offline default: never invent facts, offer a specialist.
            return DEFAULT_UNGROUNDED_REPLY
        try:
            value = await llm(prompt)
        except asyncio.CancelledError:
            raise
        except Exception:  # noqa: BLE001 - the call must not die on a flaky LLM
            return TRANSFER_TEXT
        return str(value or "").strip()

    async def _apply_guardrails(
        self, reply: str, decision: TurnDecision, turn: int
    ) -> tuple[str, TurnDecision]:
        allowed = self._approved_facts()
        result = check_response(reply, allowed_facts=allowed)
        if result.ok:
            return reply, decision

        # One regeneration with a strict corrective prompt.
        self._guardrail_regenerations += 1
        corrective = build_corrective_messages(
            customer_name=self._context.customer_name,
            stage=self._machine.stage.value,
            approved_facts=allowed,
            violations=result.codes,
            previous_reply=reply,
        )
        strict_prompt = render_prompt(corrective)
        regenerated = await self._generate(strict_prompt, purpose="correct")
        strict_result = check_response(regenerated, allowed_facts=allowed)
        if strict_result.ok and regenerated:
            await self._emit_error(
                "guardrail_regenerated",
                f"regenerated once after: {result.summary()}",
                recoverable=True,
            )
            return regenerated, decision

        # Second failure: clean transfer, terminate the stage.
        self._guardrail_transfers += 1
        transfer_text = self._machine.force_transfer("guardrail_violation")
        terminal = TurnDecision(
            intent=decision.intent,
            stage=VoiceStage.CLOSING,
            response=transfer_text,
            terminal=True,
            outcome="escalated",
            escalate=True,
            escalate_reason="guardrail_violation",
        )
        await self._emit_error(
            "guardrail_transfer",
            f"clean transfer after: {strict_result.summary() or result.summary()}",
            recoverable=False,
        )
        return transfer_text, terminal

    def _approved_facts(self) -> list[str]:
        return list(self._machine.approved_facts())

    # --------------------------------------------------------------------- ending
    async def _finish(self, outcome: str, escalate: bool, reason: str) -> None:
        if self._ended:
            return
        self._ended = True
        self._finished_at = self._clock()
        if outcome not in _OUTCOMES:
            outcome = self._machine.infer_outcome()
        self._last_outcome = outcome
        self._last_escalate = bool(escalate)
        self._end_reason = reason
        duration = self._duration_sec()
        if self._prompt_task is not None and not self._prompt_task.done():
            self._prompt_task.cancel()
        await self._emit(
            CallEndedEvent(
                outcome=outcome,
                escalate=bool(escalate),
                turns_taken=self._machine.turn,
                duration_sec=duration,
            )
        )

    async def end(self, outcome: str | None = None, *, reason: str = "client") -> dict[str, Any]:
        """Externally close the call (WS disconnect, API timeout, ...)."""

        if self._ended:
            return self.summary()
        await self._finish(outcome or self._machine.infer_outcome(), self._machine.escalate, reason)
        return self.summary()

    def _duration_sec(self) -> float:
        start = self._started_at if self._started_at is not None else self._clock()
        end = self._finished_at if self._finished_at is not None else self._clock()
        return round(max(0.0, end - start), 3)

    # ---------------------------------------------------------------------- waits
    async def wait_idle(self, timeout: float | None = None) -> None:
        """Await opening / prompt / turn tasks (used by tests and graceful close)."""

        async def _drain() -> None:
            while True:
                pending = [
                    task
                    for task in (self._opening_task, self._turn_task, self._prompt_task)
                    if task is not None and not task.done()
                ]
                if not pending:
                    return
                await asyncio.gather(*pending, return_exceptions=True)

        if timeout is None:
            await _drain()
        else:
            try:
                await asyncio.wait_for(_drain(), timeout)
            except asyncio.TimeoutError:  # pragma: no cover - defensive
                return

    # -------------------------------------------------------------------- telemetry
    def _record_metrics(self, turn: int, asr_ms: float, llm_ms: float, tts_ms: float | None) -> None:
        self._turn_metrics.append(
            TurnMetrics(turn=turn, asr_ms=asr_ms, llm_ms=llm_ms, tts_first_byte_ms=tts_ms)
        )
        self._latency.asr_ms.append(asr_ms)
        self._latency.llm_ms.append(llm_ms)
        if tts_ms is not None:
            self._latency.tts_first_byte_ms.append(tts_ms)
        observe_voice_turn(
            asr_seconds=asr_ms / 1000.0,
            llm_seconds=llm_ms / 1000.0,
            tts_first_byte_seconds=None if tts_ms is None else tts_ms / 1000.0,
            outcome="ok",
        )

    def summary(self) -> dict[str, Any]:
        """Persistable call summary (LLD §7.1 voice_sessions row)."""

        base = self._machine.summary()
        avg = {
            "asr_ms": _avg(self._latency.asr_ms),
            "llm_ms": _avg(self._latency.llm_ms),
            "tts_first_byte_ms": _avg(self._latency.tts_first_byte_ms),
        }
        base.update(
            {
                "session_id": self.session_id,
                "customer_name": self._context.customer_name,
                "intervention_id": self._context.intervention_id,
                "outcome": self._last_outcome or base["outcome"],
                "escalate": self._last_escalate or base["escalate"],
                "turns_taken": self._machine.turn,
                "duration_sec": self._duration_sec(),
                "avg_latency_ms": avg,
                "turn_latency_ms": [
                    {
                        "turn": metric.turn,
                        "asr_ms": round(metric.asr_ms, 2),
                        "llm_ms": round(metric.llm_ms, 2),
                        "tts_first_byte_ms": None
                        if metric.tts_first_byte_ms is None
                        else round(metric.tts_first_byte_ms, 2),
                    }
                    for metric in self._turn_metrics
                ],
                "opening_ttfa_ms": self._opening_ttfa_ms,
                "barge_ins": self._barge_ins,
                "silence_timeouts": self._silence_timeouts,
                "guardrail_regenerations": self._guardrail_regenerations,
                "guardrail_transfers": self._guardrail_transfers,
                "end_reason": self._end_reason,
                "ended": self._ended,
            }
        )
        return base

    def to_json(self) -> str:
        return json.dumps(self.summary(), default=str)


def _ms(value: float | None) -> int | None:
    if value is None:
        return None
    return int(round(value))


def _avg(values: Sequence[float]) -> float | None:
    if not values:
        return None
    return round(sum(values) / len(values), 2)
