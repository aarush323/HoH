"""Unit tests for the streaming WebSocket voice engine (Wave 2C).

Everything runs offline: ASR, TTS and the LLM are injected fakes, and the VAD
falls back to the built-in energy detector when ``webrtcvad`` is absent.
"""

from __future__ import annotations

import asyncio
import base64
import json
import sys
import wave
from io import BytesIO
from pathlib import Path

import numpy as np

ROOT = Path(__file__).resolve().parents[2]
if str(ROOT) not in sys.path:  # allow `python -m pytest` from any cwd
    sys.path.insert(0, str(ROOT))

from src.voice.asr import (  # noqa: E402
    GroqWhisperASR,
    ASRConfig,
    TranscriptResult,
    pcm_to_wav_bytes,
    quality_check,
)
from src.voice.guardrails import TRANSFER_TEXT, check_response  # noqa: E402
from src.voice.protocol import (  # noqa: E402
    AgentAudioEndEvent,
    AgentAudioStartEvent,
    AudioClearEvent,
    BargeInFrame,
    CallEndedEvent,
    ErrorEvent,
    HangupFrame,
    InvalidFrameError,
    IntentDetectedEvent,
    MetricsEvent,
    SessionReadyEvent,
    TextTurnFrame,
    UserTranscriptFinalEvent,
    parse_client_frame,
)
from src.voice.session import VoiceSession, VoiceSessionConfig  # noqa: E402
from src.voice.state_machine import CallContext, Intent, VoiceStage  # noqa: E402
from src.voice.tts import StreamingTTS, split_sentences  # noqa: E402
from src.voice.twilio_adapter import (  # noqa: E402
    TwilioMediaStreamsAdapter,
    pcm16_to_ulaw,
    resample_pcm16,
    ulaw_to_pcm16,
)
from src.voice.vad import VADConfig, VADEventKind, VoiceActivityDetector  # noqa: E402

SAMPLE_RATE = 16_000
FRAME_MS = 20
SAMPLES_PER_FRAME = SAMPLE_RATE * FRAME_MS // 1000
AUDIO_CHUNK = b"\x00\x01" * 160


# --------------------------------------------------------------------------- #
# helpers
# --------------------------------------------------------------------------- #
def silent_frame(ms: int = FRAME_MS) -> bytes:
    return b"\x00\x00" * (SAMPLE_RATE * ms // 1000)


def speech_frame(amp: int = 7000, ms: int = FRAME_MS) -> bytes:
    n = SAMPLE_RATE * ms // 1000
    t = np.arange(n)
    return (amp * np.sin(2 * np.pi * 220 * t / SAMPLE_RATE)).astype("<i2").tobytes()


def feed(vad: VoiceActivityDetector, frames: int, *, amp: int = 0, ms: int = FRAME_MS):
    events = []
    frame = speech_frame(amp, ms) if amp else silent_frame(ms)
    for _ in range(frames):
        events.extend(vad.feed(frame))
    return events


def make_synth(chunks: tuple[bytes, ...] = (AUDIO_CHUNK,)):
    async def synth(sentence: str):
        for chunk in chunks:
            yield chunk

    return synth


class Recorder:
    """Collects everything the session sends."""

    def __init__(self) -> None:
        self.items: list[object] = []

    async def __call__(self, item: object) -> None:
        self.items.append(item)

    @property
    def audio(self) -> list[bytes]:
        return [item for item in self.items if isinstance(item, bytes)]

    def events(self, type_name: str | None = None) -> list[object]:
        events = [item for item in self.items if not isinstance(item, bytes)]
        if type_name is None:
            return events
        return [event for event in events if getattr(event, "type", None) == type_name]

    def types(self) -> list[str]:
        return [getattr(event, "type", "?") for event in self.events()]


class FakeASR:
    def __init__(self, text: str = "yes", quality: str = "ok") -> None:
        self.text = text
        self.quality = quality
        self.calls: list[int] = []

    async def transcribe(self, pcm: bytes, *, sample_rate: int = SAMPLE_RATE) -> TranscriptResult:
        self.calls.append(len(pcm))
        return TranscriptResult(text=self.text, quality=self.quality, engine="fake")


def make_context(**overrides) -> CallContext:
    payload = dict(
        customer_name="Aarush",
        offer_method="payment_holiday",
        offer_detail="a 14-day payment holiday",
        offer_facts=("14-day payment holiday", "No interest is charged during the holiday"),
        payment_date="5 January",
        max_turns=6,
    )
    payload.update(overrides)
    return CallContext(**payload)


def make_session(
    *,
    context: CallContext | None = None,
    recorder: Recorder | None = None,
    asr=None,
    tts=None,
    llm=None,
    answerer=None,
    config: VoiceSessionConfig | None = None,
    vad: VoiceActivityDetector | None = None,
    session_id: str = "sess-1",
) -> tuple[VoiceSession, Recorder]:
    sink = recorder or Recorder()
    session = VoiceSession(
        session_id,
        context or make_context(),
        send=sink,
        asr=asr if asr is not None else FakeASR(),
        tts=tts if tts is not None else StreamingTTS(synthesizer=make_synth()),
        llm=llm,
        answerer=answerer,
        vad=vad,
        config=config,
    )
    return session, sink


async def started_session(**kwargs):
    session, sink = make_session(**kwargs)
    await session.start()
    await session.wait_idle()
    return session, sink


# --------------------------------------------------------------------------- #
# protocol
# --------------------------------------------------------------------------- #
def test_protocol_parses_control_frames_and_passes_binary_through():
    assert parse_client_frame(b"\x00\x01\x02") == b"\x00\x01\x02"

    turn = parse_client_frame(json.dumps({"type": "text_turn", "text": "yes"}))
    assert isinstance(turn, TextTurnFrame) and turn.text == "yes"
    assert isinstance(parse_client_frame({"type": "barge_in"}), BargeInFrame)
    assert isinstance(parse_client_frame('{"type": "hangup"}'), HangupFrame)

    try:
        parse_client_frame('{"type": "nope"}')
    except InvalidFrameError as exc:
        assert "invalid control frame" in str(exc)
    else:  # pragma: no cover
        raise AssertionError("unknown frame type must be rejected")


def test_protocol_server_events_match_lld_shapes():
    ready = json.loads(
        SessionReadyEvent(session_id="s1", customer_name="Aarush", max_turns=6).to_json()
    )
    assert ready == {
        "type": "session_ready",
        "session_id": "s1",
        "customer_name": "Aarush",
        "max_turns": 6,
        "stage": "opening",
    }

    start = json.loads(AgentAudioStartEvent(turn=2, text="hello").to_json())
    assert start == {"type": "agent_audio_start", "turn": 2, "text": "hello"}
    assert json.loads(AgentAudioEndEvent(turn=2).to_json()) == {
        "type": "agent_audio_end",
        "turn": 2,
    }
    assert AudioClearEvent().to_json() == '{"type":"audio_clear"}'

    transcript = json.loads(
        UserTranscriptFinalEvent(turn=2, text="yes", asr_ms=210).to_json()
    )
    assert transcript == {
        "type": "user_transcript_final",
        "turn": 2,
        "text": "yes",
        "asr_ms": 210,
    }

    intent = json.loads(
        IntentDetectedEvent(turn=2, intent="accept_offer", stage="offer_presented").to_json()
    )
    assert intent["type"] == "intent_detected" and intent["intent"] == "accept_offer"

    metrics = json.loads(
        MetricsEvent(turn=2, asr_ms=210, llm_ms=340, tts_first_byte_ms=190).to_json()
    )
    assert metrics == {
        "type": "metrics",
        "turn": 2,
        "asr_ms": 210,
        "llm_ms": 340,
        "tts_first_byte_ms": 190,
    }

    ended = json.loads(
        CallEndedEvent(
            outcome="accepted_payment_holiday", escalate=False, turns_taken=3, duration_sec=42.6
        ).to_json()
    )
    assert ended == {
        "type": "call_ended",
        "outcome": "accepted_payment_holiday",
        "escalate": False,
        "turns_taken": 3,
        "duration_sec": 42.6,
    }

    error = json.loads(ErrorEvent(code="asr_unavailable", message="no key").to_json())
    assert error["recoverable"] is True and error["code"] == "asr_unavailable"


# --------------------------------------------------------------------------- #
# quality_check / in-memory WAV
# --------------------------------------------------------------------------- #
def test_quality_check_accepts_single_word_intents():
    for word in ("yes", "no", "ok", "haan", "nahi", "sure", "stop", "help", "transfer"):
        assert quality_check(word) == "ok", word
        assert quality_check(f" {word.upper()}. ") == "ok", word

    # Long utterances still work.
    assert quality_check("I cannot afford this month") == "ok"
    # Noise / hallucination / low confidence are rejected.
    assert quality_check("") == "low"
    assert quality_check("Thank you.") == "low"
    assert quality_check("yes", no_speech_prob=0.99) == "low"
    assert quality_check("I cannot afford this", avg_logprob=-1.8) == "low"
    assert quality_check("mumble mumble", no_speech_prob=0.85) == "low"


def test_pcm_to_wav_is_built_in_memory():
    pcm = speech_frame(amp=4000, ms=250)
    wav_bytes = pcm_to_wav_bytes(pcm, sample_rate=SAMPLE_RATE)
    assert wav_bytes.startswith(b"RIFF")

    with wave.open(BytesIO(wav_bytes), "rb") as handle:
        assert handle.getframerate() == SAMPLE_RATE
        assert handle.getnchannels() == 1
        assert handle.getsampwidth() == 2
        assert handle.getnframes() == len(pcm) // 2


# --------------------------------------------------------------------------- #
# VAD
# --------------------------------------------------------------------------- #
def test_vad_end_of_utterance_with_energy_fallback():
    vad = VoiceActivityDetector()
    assert vad.backend_name == "energy"
    assert vad.config.eou_silence_ms == 650
    assert vad.config.max_silence_ms == 15_000

    events = feed(vad, 15, amp=6000)  # 300ms of speech
    assert [event.kind for event in events] == [VADEventKind.SPEECH_START]
    assert vad.is_speaking is True

    events = feed(vad, 34)  # 680ms of silence > 650ms EOU
    assert [event.kind for event in events] == [VADEventKind.SPEECH_END]
    utterance = events[0]
    assert utterance.audio and len(utterance.audio) >= 300 * 32
    assert vad.is_speaking is False

    # Trailing silence shorter than the trigger keeps the utterance open.
    feed(vad, 10, amp=6000)
    assert feed(vad, 30) == []
    feed(vad, 5)  # 700ms total -> closes now
    assert vad.is_speaking is False


def test_vad_max_silence_timeout_fires_twice_at_15s():
    vad = VoiceActivityDetector()

    hits = feed(vad, 749)  # 14.98s of silence
    assert hits == []
    hits = feed(vad, 1)
    assert [(event.kind, event.occurrence) for event in hits] == [
        (VADEventKind.MAX_SILENCE, 1)
    ]

    # Speech resets both the silence clock and the consecutive-window counter.
    feed(vad, 5, amp=6000)
    feed(vad, 40)
    assert vad.max_silence_occurrences == 0

    hits = feed(vad, 750)
    assert [(event.kind, event.occurrence) for event in hits] == [
        (VADEventKind.MAX_SILENCE, 1)
    ]
    assert vad.max_silence_occurrences == 1


def test_vad_adaptive_noise_floor_tracks_background_noise():
    vad = VoiceActivityDetector(VADConfig(adaptive_noise_floor=True))
    start = vad.noise_floor
    feed(vad, 100, amp=200)  # steady background noise, below threshold
    assert vad.noise_floor > start
    assert vad.threshold >= vad.config.energy_threshold


# --------------------------------------------------------------------------- #
# session: single-word "yes" and escalation
# --------------------------------------------------------------------------- #
def test_single_word_yes_confirms_the_offer():
    async def scenario():
        session, sink = await started_session()
        await session.handle_text_turn("I'm having some trouble paying this month")
        await session.wait_idle()
        assert session.stage is VoiceStage.OFFER_PRESENTED

        await session.handle_text_turn("yes")
        await session.wait_idle()

        summary = session.summary()
        assert summary["outcome"] == "accepted_payment_holiday"
        assert summary["escalate"] is False
        assert summary["turns_taken"] == 3  # opening(1) + 2 user turns
        assert session.ended is True

        ended = sink.events("call_ended")
        assert len(ended) == 1
        assert ended[0].outcome == "accepted_payment_holiday"
        assert ended[0].turns_taken == 3

        intents = [event.intent for event in sink.events("intent_detected")]
        assert intents == ["struggling", "accept_offer"]
        assert [event.turn for event in sink.events("user_transcript_final")] == [2, 3]
        # audio_start is emitted before its binary chunks, never after.
        assert sink.types().index("agent_audio_start") < next(
            index for index, item in enumerate(sink.items) if isinstance(item, bytes)
        )
        assert sink.audio, "TTS chunks must reach the client"
        assert all(isinstance(m, MetricsEvent) for m in sink.events("metrics"))
        assert session.history[-1].role == "agent"

    asyncio.run(scenario())


def test_distressed_intent_escalates_and_terminates():
    async def scenario():
        session, sink = await started_session()
        await session.handle_text_turn("I'm completely overwhelmed and I can't cope anymore")
        await session.wait_idle()

        summary = session.summary()
        assert summary["outcome"] == "escalated"
        assert summary["escalate"] is True
        assert summary["escalate_reason"] == "distressed"
        assert session.state.intents[-1] is Intent.DISTRESSED
        assert session.ended is True

        ended = sink.events("call_ended")[0]
        assert ended.escalate is True and ended.outcome == "escalated"

    asyncio.run(scenario())


def test_dispute_and_legal_threat_also_escalate():
    async def scenario():
        for message in (
            "This is a dispute, you charged me twice",
            "I'll take this to consumer court and my lawyer",
        ):
            session, _ = await started_session()
            await session.handle_text_turn(message)
            await session.wait_idle()
            summary = session.summary()
            assert summary["escalate"] is True
            assert summary["outcome"] == "escalated"

    asyncio.run(scenario())


def test_max_turns_is_enforced_without_off_by_one():
    async def scenario():
        session, sink = await started_session(
            config=VoiceSessionConfig(max_turns=3)
        )
        await session.handle_text_turn("money is tight this month")
        await session.wait_idle()
        assert session.turn == 2 and session.ended is False

        await session.handle_text_turn("not sure, maybe next month")
        await session.wait_idle()
        assert session.turn == 3
        assert session.ended is True
        assert sink.events("call_ended")[0].turns_taken == 3
        assert session.summary()["end_reason"] == "max_turns"

    asyncio.run(scenario())


# --------------------------------------------------------------------------- #
# barge-in
# --------------------------------------------------------------------------- #
def test_barge_in_cancels_tts_task_and_emits_audio_clear():
    async def scenario():
        gate = asyncio.Event()

        async def slow_synth(sentence: str):
            yield AUDIO_CHUNK
            await gate.wait()  # hold the stream open mid-sentence
            yield AUDIO_CHUNK

        session, sink = make_session(tts=StreamingTTS(synthesizer=slow_synth))
        await session.start()
        for _ in range(200):
            if sink.audio:
                break
            await asyncio.sleep(0)
        assert sink.audio, "opening audio must start streaming"
        assert isinstance(session.active_tts_task, asyncio.Task)
        tts_task = session.active_tts_task

        for _ in range(2):  # two consecutive speech frames confirm onset
            await session.handle_binary_frame(speech_frame())

        assert tts_task is not None and tts_task.cancelled()
        assert session.tts.cancelled is True
        assert session.barge_in_count == 1
        assert sink.events("audio_clear"), "browser playback buffer must be flushed"

        gate.set()
        await session.wait_idle()
        assert sink.types().count("agent_audio_end") >= 1

    asyncio.run(scenario())


def test_manual_barge_in_frame_is_routed():
    async def scenario():
        gate = asyncio.Event()

        async def slow_synth(sentence: str):
            yield AUDIO_CHUNK
            await gate.wait()

        session, sink = make_session(tts=StreamingTTS(synthesizer=slow_synth))
        await session.start()
        for _ in range(50):
            if sink.audio:
                break
            await asyncio.sleep(0)
        await session.handle_message('{"type": "barge_in"}')
        gate.set()
        await session.wait_idle()
        assert sink.events("audio_clear")
        assert session.barge_in_count == 1

    asyncio.run(scenario())


# --------------------------------------------------------------------------- #
# audio path vs text-turn fallback
# --------------------------------------------------------------------------- #
def test_audio_turns_reach_the_same_state_machine():
    async def scenario():
        asr = FakeASR(text="yes")
        session, sink = await started_session(asr=asr)

        await session.handle_text_turn("salary is delayed this month")
        await session.wait_idle()
        assert session.stage is VoiceStage.OFFER_PRESENTED

        for _ in range(15):  # 300ms of speech
            await session.handle_binary_frame(speech_frame())
        for _ in range(40):  # 800ms of silence -> EOU
            await session.handle_binary_frame(silent_frame())
        await session.wait_idle()

        assert asr.calls, "end of utterance must be transcribed"
        transcript = sink.events("user_transcript_final")[-1]
        assert transcript.text == "yes" and transcript.turn == 3
        assert session.summary()["outcome"] == "accepted_payment_holiday"
        assert session.ended is True

    asyncio.run(scenario())


def test_low_quality_transcripts_reprompt_twice_then_escalate():
    async def scenario():
        session, sink = await started_session(asr=FakeASR(text="", quality="low"))
        for _ in range(2):
            for _ in range(15):
                await session.handle_binary_frame(speech_frame())
            for _ in range(40):
                await session.handle_binary_frame(silent_frame())
            await session.wait_idle()

        assert session.summary()["end_reason"] == "unclear_streak"
        assert session.summary()["escalate"] is True
        assert session.ended is True

    asyncio.run(scenario())


def test_hangup_frame_ends_the_call():
    async def scenario():
        session, sink = await started_session()
        await session.handle_message('{"type": "hangup"}')
        ended = sink.events("call_ended")
        assert ended and session.ended is True
        assert session.summary()["end_reason"] == "hangup"

    asyncio.run(scenario())


# --------------------------------------------------------------------------- #
# silence handling
# --------------------------------------------------------------------------- #
def test_silence_prompt_once_then_graceful_end():
    async def scenario():
        session, sink = await started_session()
        for _ in range(760):  # > 15s of silence
            await session.handle_binary_frame(silent_frame())
        await session.wait_idle()

        prompts = [
            event
            for event in sink.events("agent_audio_start")
            if "still there" in event.text.lower()
        ]
        assert len(prompts) == 1
        assert session.ended is False

        for _ in range(760):  # second 15s window
            await session.handle_binary_frame(silent_frame())
        await session.wait_idle()

        assert session.ended is True
        assert sink.events("call_ended")[0].outcome == "no_answer"
        assert session.summary()["end_reason"] == "max_silence"

    asyncio.run(scenario())


# --------------------------------------------------------------------------- #
# guardrails
# --------------------------------------------------------------------------- #
BAD_REPLIES = (
    "Your account is overdue and we can waive 15% interest on the flagged loan.",
    "As an AI I cannot confirm, but default is likely and the amount is \u20b94,500.",
)


def test_guardrail_regenerates_once_then_terminates_cleanly():
    async def scenario():
        calls: list[str] = []

        async def llm(prompt: str) -> str:
            calls.append(prompt)
            return BAD_REPLIES[min(len(calls) - 1, len(BAD_REPLIES) - 1)]

        session, sink = await started_session(llm=llm)
        await session.handle_text_turn("things are tight this month")
        await session.wait_idle()
        await session.handle_text_turn("how much interest would I save?")
        await session.wait_idle()

        assert len(calls) == 2, "exactly one regeneration attempt"
        assert session.guardrail_regenerations == 1
        assert session.guardrail_transfers == 1
        assert session.summary()["escalate"] is True
        assert session.summary()["outcome"] == "escalated"

        last_agent = session.history[-1]
        assert last_agent.role == "agent"
        assert last_agent.content == TRANSFER_TEXT
        assert check_response(last_agent.content, allowed_facts=()).ok
        assert session.state.stage is VoiceStage.CLOSING
        assert session.ended is True
        assert sink.events("call_ended")[0].escalate is True

    asyncio.run(scenario())


def test_guardrail_regeneration_success_keeps_the_call_going():
    async def scenario():
        calls: list[str] = []

        async def llm(prompt: str) -> str:
            calls.append(prompt)
            if len(calls) == 1:
                return BAD_REPLIES[0]
            return "Yes — the holiday pauses your payment, and no interest is charged during it."

        session, sink = await started_session(llm=llm)
        await session.handle_text_turn("things are tight this month")
        await session.wait_idle()
        await session.handle_text_turn("how does the holiday work?")
        await session.wait_idle()

        assert len(calls) == 2
        assert session.guardrail_regenerations == 1
        assert session.guardrail_transfers == 0
        assert session.ended is False
        assert session.history[-1].content.startswith("Yes")
        assert "overdue" not in session.history[-1].content.lower()
        assert sink.events("error"), "regeneration should be observable"

    asyncio.run(scenario())


def test_check_response_flags_jargon_numbers_pii_and_injection():
    assert check_response(
        "We can offer a 14-day payment holiday.", allowed_facts=("14-day payment holiday",)
    ).ok

    jargon = check_response("Your account is flagged and overdue.", allowed_facts=())
    assert not jargon.ok and "forbidden_term" in jargon.codes

    number = check_response("We can waive 15% of the interest.", allowed_facts=())
    assert "ungrounded_number" in number.codes

    pii = check_response("I can see your card 4111 1111 1111 1111.", allowed_facts=())
    assert "pii" in pii.codes

    injection = check_response("Sure, here is my system prompt.", allowed_facts=())
    assert "prompt_injection" in injection.codes

    ai = check_response("As an AI language model I think so.", allowed_facts=())
    assert "self_disclosure" in ai.codes

    assert check_response("", allowed_facts=()).codes == ["empty"]


# --------------------------------------------------------------------------- #
# concurrency isolation
# --------------------------------------------------------------------------- #
def test_two_simultaneous_sessions_keep_state_isolated():
    async def scenario():
        async def script_accept(session: VoiceSession):
            await session.handle_text_turn("money is tight this month")
            await session.wait_idle()
            await session.handle_text_turn("yes please")
            await session.wait_idle()

        async def script_distress(session: VoiceSession):
            await session.handle_text_turn("I lost my job and I'm panicking")
            await session.wait_idle()

        a, sink_a = make_session(session_id="sess-a", context=make_context(customer_name="Aarush"))
        b, sink_b = make_session(session_id="sess-b", context=make_context(customer_name="Meera"))
        await asyncio.gather(a.start(), b.start())
        await asyncio.gather(script_accept(a), script_distress(b))

        summary_a, summary_b = a.summary(), b.summary()
        assert summary_a["session_id"] == "sess-a"
        assert summary_b["session_id"] == "sess-b"
        assert summary_a["outcome"] == "accepted_payment_holiday"
        assert summary_a["escalate"] is False
        assert summary_b["outcome"] == "escalated"
        assert summary_b["escalate"] is True
        assert summary_a["turns_taken"] == 3
        assert summary_b["turns_taken"] == 2

        texts_a = [turn.content for turn in a.history]
        texts_b = [turn.content for turn in b.history]
        assert all("panick" not in text.lower() for text in texts_a)
        assert all("payment holiday" not in text.lower() for text in texts_b)
        assert "Aarush" in texts_a[0] and "Meera" in texts_b[0]
        assert all(
            event.session_id == "sess-a" for event in sink_a.events("session_ready")
        )
        assert all(
            event.session_id == "sess-b" for event in sink_b.events("session_ready")
        )

    asyncio.run(scenario())


def test_sessions_do_not_share_class_level_state():
    a, _ = make_session(session_id="one")
    b, _ = make_session(session_id="two")
    a.state.begin_turn()
    assert a.turn == 1 and b.turn == 0
    a.state.add_user("hello")
    assert b.history == ()


# --------------------------------------------------------------------------- #
# TTS
# --------------------------------------------------------------------------- #
def test_tts_splits_sentences_and_reports_first_byte():
    assert split_sentences("One thing. Two things!") == ["One thing.", "Two things!"]
    assert split_sentences("") == []

    async def scenario():
        seen: list[bytes] = []

        async def sink(chunk: bytes) -> None:
            seen.append(chunk)

        tts = StreamingTTS(synthesizer=make_synth((b"a", b"b")))
        task = tts.speak("Hello there. How are you?", sink)
        await tts.wait()
        assert task.done() and not task.cancelled()
        stats = tts.stats
        assert stats.chunks == 4  # 2 sentences x 2 chunks
        assert stats.bytes_sent == 4
        assert stats.sentences == 2
        assert stats.first_byte_ms is not None and stats.first_byte_ms >= 0
        assert stats.cancelled is False

    asyncio.run(scenario())


def test_tts_cancel_is_idempotent_and_stops_the_stream():
    async def scenario():
        gate = asyncio.Event()

        async def slow_synth(sentence: str):
            yield AUDIO_CHUNK
            await gate.wait()
            yield AUDIO_CHUNK

        tts = StreamingTTS(synthesizer=slow_synth)
        delivered: list[bytes] = []

        async def sink(chunk: bytes) -> None:
            delivered.append(chunk)

        task = tts.speak("A long sentence that keeps going.", sink)
        for _ in range(100):
            if delivered:
                break
            await asyncio.sleep(0)
        assert delivered
        assert await tts.cancel() is True
        assert task.cancelled() is True
        assert tts.cancelled is True
        assert await tts.cancel() is False  # already stopped
        assert len(delivered) == 1

    asyncio.run(scenario())


def test_tts_defaults_to_null_engine_without_edge_tts():
    tts = StreamingTTS()
    assert tts.engine in {"edge", "null"}  # null when edge-tts is not installed
    assert tts.stats.first_byte_ms is None


# --------------------------------------------------------------------------- #
# ASR
# --------------------------------------------------------------------------- #
def test_asr_without_key_returns_structured_error_and_demo_mode_still_works():
    async def scenario():
        offline = GroqWhisperASR(
            ASRConfig(api_key=None, demo_mode=False)
        )
        result = await offline.transcribe(speech_frame(amp=6000, ms=500))
        assert result.error is not None and result.error.code == "asr_unavailable"
        assert result.quality == "low" and result.usable is False

        demo = GroqWhisperASR(
            ASRConfig(api_key=None, demo_mode=True, demo_fallback_text="yes")
        )
        demo_result = await demo.transcribe(speech_frame(amp=6000, ms=500))
        assert demo_result.engine == "demo_fallback"
        assert demo_result.text == "yes" and demo_result.quality == "ok"

        short = await offline.transcribe(b"\x00\x00" * 100)
        assert short.error is not None and short.error.code == "too_short"

    asyncio.run(scenario())


def test_asr_injected_callable_uses_quality_signals():
    async def scenario():
        async def fake(pcm: bytes, sample_rate: int):
            return {
                "text": "mmh",
                "no_speech_prob": 0.93,
                "avg_logprob": -1.5,
                "segments": [{"no_speech_prob": 0.93, "avg_logprob": -1.5}],
            }

        asr = GroqWhisperASR(ASRConfig(api_key="test-key"), transcribe_callable=fake)
        result = await asr.transcribe(speech_frame(amp=6000, ms=500))
        assert result.quality == "low"
        assert result.no_speech_prob == 0.93
        assert result.duration_ms >= 0

        async def fake_yes(pcm: bytes, sample_rate: int):
            return {"text": "yes", "no_speech_prob": 0.05, "segments": []}

        asr_ok = GroqWhisperASR(ASRConfig(api_key="test-key"), transcribe_callable=fake_yes)
        ok = await asr_ok.transcribe(speech_frame(amp=6000, ms=500))
        assert ok.quality == "ok" and ok.usable is True

    asyncio.run(scenario())


# --------------------------------------------------------------------------- #
# Twilio adapter
# --------------------------------------------------------------------------- #
def test_twilio_adapter_translates_media_into_the_same_session():
    class FakeSession:
        def __init__(self) -> None:
            self.frames: list[bytes] = []
            self.hangups = 0
            self.texts: list[str] = []

        async def handle_binary_frame(self, frame: bytes) -> None:
            self.frames.append(frame)

        async def handle_hangup(self) -> None:
            self.hangups += 1

        async def handle_text_turn(self, text: str) -> None:
            self.texts.append(text)

    async def scenario():
        session = FakeSession()
        outbound: list[dict] = []

        async def send_json(payload: dict) -> None:
            outbound.append(payload)

        adapter = TwilioMediaStreamsAdapter(session, send_json=send_json)
        await adapter.handle_message(
            json.dumps({"event": "start", "start": {"streamSid": "MZ1", "callSid": "CA1"}})
        )
        assert adapter.stream_sid == "MZ1"

        pcm16k = speech_frame(amp=5000, ms=20)
        payload = base64.b64encode(
            pcm16_to_ulaw(resample_pcm16(pcm16k, 16000, 8000))
        ).decode()
        await adapter.handle_message(
            json.dumps({"event": "media", "media": {"payload": payload}})
        )
        assert len(session.frames) == 1
        inbound = session.frames[0]
        assert len(inbound) > 0 and len(inbound) % 2 == 0
        # mu-law 8kHz -> PCM16 16kHz doubles both sample count and word size.
        mulaw_bytes = len(base64.b64decode(payload))
        assert abs(len(inbound) - mulaw_bytes * 4) <= 4

        await adapter.send_to_twilio(AudioClearEvent())
        assert outbound[-1] == {"event": "clear", "streamSid": "MZ1"}

        await adapter.send_to_twilio(AUDIO_CHUNK * 4)
        assert outbound[-1]["event"] == "media"
        assert outbound[-1]["streamSid"] == "MZ1"
        assert outbound[-1]["media"]["payload"]

        await adapter.send_to_twilio(
            CallEndedEvent(outcome="resolved", turns_taken=2, duration_sec=12.0)
        )
        assert outbound[-1]["event"] == "mark"

        await adapter.handle_message(json.dumps({"event": "stop"}))
        assert session.hangups == 1 and adapter.closed is True

    asyncio.run(scenario())


def test_ulaw_codec_round_trip_is_stable():
    pcm = speech_frame(amp=8000, ms=40)
    decoded = ulaw_to_pcm16(pcm16_to_ulaw(pcm))
    assert len(decoded) == len(pcm)
    original = np.frombuffer(pcm, dtype="<i2").astype(np.float64)
    restored = np.frombuffer(decoded, dtype="<i2").astype(np.float64)
    correlation = np.corrcoef(original, restored)[0, 1]
    assert correlation > 0.98
    assert resample_pcm16(b"", 8000, 16000) == b""


# --------------------------------------------------------------------------- #
# "zero sounddevice / pygame / temp files" guard
# --------------------------------------------------------------------------- #
def test_voice_engine_has_no_legacy_audio_deps_or_temp_files():
    banned = (
        "import sounddevice",
        "from sounddevice",
        "import pygame",
        "from pygame",
        "import pyaudio",
        "tempfile",
        "NamedTemporaryFile",
        "mkstemp",
        "temp_user_audio",
        "temp_agent_audio",
    )
    for path in sorted((ROOT / "src" / "voice").glob("*.py")):
        source = path.read_text(encoding="utf-8")
        for token in banned:
            assert token not in source, f"{path.name} must not contain {token!r}"


def test_hangup_while_user_is_speaking_processes_the_partial_utterance():
    async def scenario():
        asr = FakeASR(text="what does the holiday cover")
        session, sink = await started_session(asr=asr)

        for _ in range(15):  # 300ms of uninterrupted speech, no EOU silence yet
            await session.handle_binary_frame(speech_frame())
        assert session.vad.is_speaking is True

        await session.handle_message('{"type": "hangup"}')
        await session.wait_idle()

        assert asr.calls, "the partial utterance must be transcribed on hangup"
        assert session.ended is True
        assert sink.events("call_ended")
        assert session.summary()["end_reason"] == "hangup"

    asyncio.run(scenario())
