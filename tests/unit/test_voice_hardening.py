"""Regression tests for voice call hardening (context, grounding, TTS bounds)."""

from __future__ import annotations

import asyncio
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

from src.api.routes import voice as voice_route  # noqa: E402
from src.api.routes.voice import _build_context  # noqa: E402
from src.voice.guardrails import check_response  # noqa: E402
from src.voice.state_machine import (  # noqa: E402
    CallContext,
    Intent,
    VoiceStateMachine,
)
from src.voice.tts import StreamingTTS, TTSConfig  # noqa: E402


def test_build_context_uses_spoken_offer_not_raw_outreach_template() -> None:
    context = _build_context(
        session_id="s1",
        session_row={},
        intervention={
            "id": 22,
            "recommended_method": "rm_call",
            "eligible_methods": ["rm_call", "payment_holiday", "financial_counseling"],
            "observation_week": "2023-01-09",
            "outreach_message": "Hello, this is your bank's Early Signal team. Reply to speak with our team.",
        },
        customer={"full_name": "Demo Customer C00006"},
        max_turns=4,
    )
    assert context.customer_name == "Demo Customer C00006"
    assert context.offer_detail == "a callback with our relationship manager"
    assert "Early Signal team" not in context.offer_detail
    assert "rm_call" not in context.offer_detail
    assert context.offer_facts == ()
    assert context.payment_date == "9 January 2023"
    assert context.max_turns == 4


def test_deterministic_replies_pass_guardrails_with_payment_date() -> None:
    context = CallContext(
        customer_name="Demo Customer C00006",
        offer_method="rm_call",
        offer_detail="a callback with our relationship manager",
        payment_date="9 January 2023",
    )
    machine = VoiceStateMachine(context)
    decision = asyncio.run(machine.decide(Intent.DOING_FINE))
    assert decision.response
    result = check_response(decision.response, allowed_facts=machine.approved_facts())
    assert result.ok, result.summary()
    assert "9 January 2023" in decision.response


def test_offer_pitch_is_concise_and_grounded() -> None:
    context = CallContext(
        customer_name="Demo Customer C00006",
        offer_method="payment_holiday",
        offer_detail="a short payment holiday on your next EMI",
        offer_facts=("a short payment holiday on your next EMI", "no penalty applies"),
        payment_date="9 January 2023",
    )
    machine = VoiceStateMachine(context)
    decision = asyncio.run(machine.decide(Intent.STRUGGLING))
    assert decision.response
    assert "We can offer a short payment holiday on your next EMI." in decision.response
    assert "payment_holiday" not in decision.response
    assert "Hello, this is your bank" not in decision.response
    result = check_response(decision.response, allowed_facts=machine.approved_facts())
    assert result.ok, result.summary()


def test_websocket_context_resolves_lazy_repositories(monkeypatch) -> None:
    sentinel = object()
    calls: list[str] = []

    class App:
        class state:  # noqa: N801 - mimics FastAPI app.state namespace
            pass

    websocket = type("WebSocket", (), {"app": App()})()
    monkeypatch.setattr(
        voice_route,
        "resolve",
        lambda _owner, name: calls.append(name) or sentinel,
    )

    assert voice_route._resolve_collaborator(websocket, "customers_repo") is sentinel
    assert calls == ["customers_repo"]

    App.state.customers_repo = "cached"
    assert voice_route._resolve_collaborator(websocket, "customers_repo") == "cached"
    assert calls == ["customers_repo"]


def test_default_tts_voice_is_neerja() -> None:
    assert TTSConfig().voice == "en-IN-NeerjaNeural"


def test_tts_first_byte_timeout_is_bounded_and_reported() -> None:
    async def stalled_synth(sentence: str):
        await asyncio.sleep(10)
        yield b"late-audio"

    async def scenario() -> None:
        tts = StreamingTTS(
            TTSConfig(first_byte_timeout_seconds=0.05, total_timeout_seconds=0.5),
            synthesizer=stalled_synth,
        )
        chunks: list[bytes] = []

        async def sink(chunk: bytes) -> None:
            chunks.append(chunk)

        tts.speak("Hello there.", sink)
        stats = await asyncio.wait_for(tts.wait(), timeout=1.0)
        assert stats.chunks == 0
        assert chunks == []
        assert stats.error and "timed out" in stats.error.lower()
        assert not tts.is_speaking

    asyncio.run(scenario())
