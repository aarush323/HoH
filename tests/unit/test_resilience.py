"""Batch 023 resilience, MLOps and AIOps unit contracts.

Pure in-process tests covering circuit breaker state transitions, bounded
connector retries/idempotency, LLM/provider fail-fast, shared ASR outage state,
bounded LangGraph runs/node metrics, and bounded EWS inference wrappers.
"""

from __future__ import annotations

import asyncio
import threading
import time
from typing import Any

import pytest
from prometheus_client import REGISTRY
from pydantic import BaseModel

from src.agentic.executors.email import EmailExecutor
from src.agentic.executors.whatsapp import TwilioWhatsAppExecutor
from src.agentic.graph import (
    AgenticCaseWorkflow,
    WorkflowDeps,
    WorkflowTimeoutError,
    _instrument_node,
)
from src.agentic.llm_gateway import LLMUnavailableError, LLMGateway
from src.agentic.tools import AgenticToolkit
from src.core.metrics import (
    AGENT_WORKFLOW_NODE_DURATION_SECONDS,
    AGENT_WORKFLOW_NODE_FAILURES_TOTAL,
    AGENT_WORKFLOW_RUNS_TOTAL,
    CIRCUIT_BREAKER_REJECTIONS_TOTAL,
    CIRCUIT_BREAKER_STATE,
    CIRCUIT_BREAKER_TRANSITIONS_TOTAL,
    INFERENCE_REQUESTS_TOTAL,
    LLM_FALLBACKS_TOTAL,
)
from src.core.resilience import (
    CLOSED,
    HALF_OPEN,
    OPEN,
    CircuitBreaker,
    CircuitOpenError,
    compute_backoff,
    get_circuit_breaker,
    is_retryable_http_status,
    reset_circuit_breakers,
)
from src.ml.service import InferenceOverloadedError, ScorerService
from src.voice.asr import ASRConfig, GroqWhisperASR


def _pcm(ms: int = 300) -> bytes:
    return b"\x00\x00" * (16_000 * ms // 1000)


# ---------------------------------------------------------------------------
# Circuit breaker primitives
# ---------------------------------------------------------------------------


def test_circuit_breaker_transitions_half_open_and_metrics() -> None:
    name = "test:breaker:lifecycle"
    clock = [100.0]
    breaker = CircuitBreaker(
        name,
        failure_threshold=2,
        recovery_timeout_seconds=10.0,
        half_open_max_calls=1,
        clock=lambda: clock[0],
    )
    rejections_before = CIRCUIT_BREAKER_REJECTIONS_TOTAL.labels(breaker=name)._value.get()
    closed_before = CIRCUIT_BREAKER_TRANSITIONS_TOTAL.labels(
        breaker=name, to_state=CLOSED
    )._value.get()

    assert breaker.state == CLOSED
    assert CIRCUIT_BREAKER_STATE.labels(breaker=name)._value.get() == 0
    breaker.record_failure()
    assert breaker.state == CLOSED and breaker.failures == 1
    breaker.record_failure()
    assert breaker.state == OPEN and breaker.failures == 2
    assert CIRCUIT_BREAKER_STATE.labels(breaker=name)._value.get() == 1

    with pytest.raises(CircuitOpenError) as exc_info:
        breaker.before_call()
    assert exc_info.value.state == OPEN
    assert exc_info.value.retry_after_seconds == pytest.approx(10.0)
    assert (
        CIRCUIT_BREAKER_REJECTIONS_TOTAL.labels(breaker=name)._value.get()
        == rejections_before + 1
    )

    clock[0] += 10.0
    breaker.before_call()  # transitions to half-open and consumes the probe slot
    assert breaker.state == HALF_OPEN
    assert CIRCUIT_BREAKER_STATE.labels(breaker=name)._value.get() == 2
    with pytest.raises(CircuitOpenError) as half_open_exc:
        breaker.before_call()
    assert half_open_exc.value.state == HALF_OPEN
    assert (
        CIRCUIT_BREAKER_REJECTIONS_TOTAL.labels(breaker=name)._value.get()
        == rejections_before + 2
    )

    breaker.record_failure()
    assert breaker.state == OPEN
    clock[0] += 10.0
    breaker.before_call()
    breaker.record_success()
    assert breaker.state == CLOSED and breaker.failures == 0
    assert CIRCUIT_BREAKER_STATE.labels(breaker=name)._value.get() == 0
    assert (
        CIRCUIT_BREAKER_TRANSITIONS_TOTAL.labels(
            breaker=name, to_state=CLOSED
        )._value.get()
        == closed_before + 1
    )
    snapshot = breaker.snapshot()
    assert snapshot["state"] == CLOSED
    assert snapshot["failure_threshold"] == 2


async def test_circuit_breaker_call_and_acall_record_outcomes() -> None:
    breaker = CircuitBreaker(
        "test:breaker:call", failure_threshold=1, recovery_timeout_seconds=5.0
    )
    assert breaker.call(lambda x: x + 1, 1) == 2
    assert breaker.state == CLOSED

    async def _boom() -> None:
        raise RuntimeError("dependency down")

    with pytest.raises(RuntimeError, match="dependency down"):
        await breaker.acall(_boom)
    assert breaker.state == OPEN

    async def _never() -> None:
        raise AssertionError("must not be invoked when open")

    with pytest.raises(CircuitOpenError):
        await breaker.acall(_never)


async def test_circuit_breaker_releases_half_open_probe_on_cancellation() -> None:
    clock = [10.0]
    breaker = CircuitBreaker(
        "test:breaker:cancel",
        failure_threshold=1,
        recovery_timeout_seconds=5.0,
        half_open_max_calls=1,
        clock=lambda: clock[0],
    )
    breaker.record_failure()
    clock[0] += 5.0

    async def _cancelled() -> None:
        raise asyncio.CancelledError()

    with pytest.raises(asyncio.CancelledError):
        await breaker.acall(_cancelled)
    assert breaker.state == HALF_OPEN
    assert breaker.snapshot()["half_open_in_flight"] == 0
    breaker.before_call()
    breaker.record_success()
    assert breaker.state == CLOSED


def test_backoff_and_retryable_status_helpers() -> None:
    assert compute_backoff(0, 0.25, 2.0, jitter=0.0, random_fn=lambda: 0.5) == 0.25
    assert compute_backoff(1, 0.25, 2.0, jitter=0.0, random_fn=lambda: 0.5) == 0.5
    assert compute_backoff(10, 0.25, 2.0, jitter=0.0, random_fn=lambda: 0.5) == 2.0
    jittered = compute_backoff(
        0, 1.0, 5.0, jitter=0.2, random_fn=lambda lo, hi: (lo + hi) / 2
    )
    assert jittered == pytest.approx(1.1)
    for status in (408, 425, 429, 500, 502, 503, 504):
        assert is_retryable_http_status(status)
    for status in (200, 201, 400, 401, 403, 404, 422):
        assert not is_retryable_http_status(status)


def test_process_breaker_registry_is_shared_and_resettable() -> None:
    reset_circuit_breakers()
    try:
        first = get_circuit_breaker(
            "test:registry", failure_threshold=1, recovery_timeout_seconds=5.0
        )
        second = get_circuit_breaker("test:registry")
        assert first is second
    finally:
        reset_circuit_breakers()
    assert (
        get_circuit_breaker(
            "test:registry", failure_threshold=1, recovery_timeout_seconds=5.0
        )
        is not first
    )


# ---------------------------------------------------------------------------
# LLM provider circuit breaking
# ---------------------------------------------------------------------------


class _Draft(BaseModel):
    message: str


class _AlwaysFailModel:
    def __init__(self) -> None:
        self.calls = 0

    def with_structured_output(self, schema: type[BaseModel]) -> Any:
        self.schema = schema
        return self

    async def ainvoke(self, messages: list[tuple[str, str]]) -> Any:
        self.calls += 1
        raise RuntimeError("provider outage")


class _HealthyModel:
    def __init__(self, text: str = "ok") -> None:
        self.text = text
        self.calls = 0

    def with_structured_output(self, schema: type[BaseModel]) -> Any:
        self.schema = schema
        return self

    async def ainvoke(self, messages: list[tuple[str, str]]) -> Any:
        self.calls += 1
        return {"message": self.text}


async def test_gateway_opens_provider_breaker_and_fails_over_without_retry_storm() -> None:
    failing = _AlwaysFailModel()
    healthy = _HealthyModel("first")
    breaker = CircuitBreaker(
        "test:llm:groq", failure_threshold=1, recovery_timeout_seconds=60.0
    )
    gateway = LLMGateway(
        groq_api_key="k",
        cerebras_api_key="k",
        timeout_seconds=0.5,
        max_retries=3,
        backoff_base_seconds=0.0,
        clients={"groq": failing, "cerebras": healthy},
        breakers={"groq": breaker},
    )
    fallback_before = LLM_FALLBACKS_TOTAL.labels(
        provider="groq", reason="circuit_open"
    )._value.get()

    result, provider = await gateway.structured(
        _Draft, prompt="hello", providers=["groq", "cerebras"]
    )
    assert provider == "cerebras"
    assert result.message == "first"
    assert failing.calls == 1, "breaker should short-circuit the remaining retries"
    assert breaker.state == OPEN
    assert (
        LLM_FALLBACKS_TOTAL.labels(provider="groq", reason="circuit_open")._value.get()
        == fallback_before + 1
    )

    result2, provider2 = await gateway.structured(
        _Draft, prompt="hello again", providers=["groq", "cerebras"]
    )
    assert provider2 == "cerebras"
    assert result2.message == "first"
    assert failing.calls == 1, "open breaker must not call the provider again"

    with pytest.raises(LLMUnavailableError):
        await gateway.structured(_Draft, prompt="hello", providers=["groq"])

    template, template_provider = await gateway.structured(
        _Draft,
        prompt="hello",
        providers=["groq"],
        fallback=lambda: _Draft(message="deterministic"),
    )
    assert template_provider == "template_fallback"
    assert template.message == "deterministic"
    assert failing.calls == 1


# ---------------------------------------------------------------------------
# Connector retries, idempotency and breaker integration
# ---------------------------------------------------------------------------


async def test_whatsapp_retries_retryable_status_and_recovers() -> None:
    calls = 0

    async def _transport(url: str, auth: tuple[str, str], data: dict[str, str]):
        nonlocal calls
        calls += 1
        if calls == 1:
            return 503, {"message": "temporarily unavailable"}
        return 201, {"sid": "SM123"}

    executor = TwilioWhatsAppExecutor(
        account_sid="AC123",
        auth_token="token",
        from_number="+14155550100",
        transport=_transport,
        timeout_seconds=0.5,
        max_retries=2,
        backoff_base_seconds=0.0,
        backoff_max_seconds=0.0,
        circuit_breaker=CircuitBreaker(
            "test:whatsapp:retry", failure_threshold=5, recovery_timeout_seconds=10.0
        ),
    )
    result = await executor.execute(
        intervention_id=1,
        customer_id="C00001",
        recipient="+919999999999",
        message="hi",
        idempotency_key="fixed-key",
    )
    assert result.executed is True
    assert result.status == "EXECUTED"
    assert result.provider_message_id == "SM123"
    assert result.idempotency_key == "fixed-key"
    assert calls == 2


async def test_whatsapp_does_not_retry_4xx_and_opens_breaker_on_timeouts() -> None:
    calls = 0

    async def _reject(url: str, auth: tuple[str, str], data: dict[str, str]):
        nonlocal calls
        calls += 1
        return 400, {"message": "bad number"}

    executor = TwilioWhatsAppExecutor(
        account_sid="AC123",
        auth_token="token",
        from_number="+14155550100",
        transport=_reject,
        timeout_seconds=0.5,
        max_retries=3,
        backoff_base_seconds=0.0,
        backoff_max_seconds=0.0,
        circuit_breaker=CircuitBreaker(
            "test:whatsapp:4xx", failure_threshold=3, recovery_timeout_seconds=10.0
        ),
    )
    rejected = await executor.execute(
        intervention_id=1, customer_id="C1", recipient="+91", message="hi"
    )
    assert rejected.executed is False
    assert rejected.status == "FAILED"
    assert "bad number" in (rejected.error or "")
    assert calls == 1

    clock = [50.0]
    slow_calls = 0

    async def _slow(url: str, auth: tuple[str, str], data: dict[str, str]):
        nonlocal slow_calls
        slow_calls += 1
        await asyncio.sleep(0.2)
        return 201, {"sid": "late"}

    breaker = CircuitBreaker(
        "test:whatsapp:slow",
        failure_threshold=1,
        recovery_timeout_seconds=10.0,
        clock=lambda: clock[0],
    )
    slow_executor = TwilioWhatsAppExecutor(
        account_sid="AC123",
        auth_token="token",
        from_number="+14155550100",
        transport=_slow,
        timeout_seconds=0.01,
        max_retries=0,
        circuit_breaker=breaker,
    )
    timed_out = await slow_executor.execute(
        intervention_id=1, customer_id="C1", recipient="+91", message="hi"
    )
    assert timed_out.status == "FAILED"
    assert "timed out" in (timed_out.error or "")
    assert slow_calls == 1
    assert breaker.state == OPEN

    fast_fail = await slow_executor.execute(
        intervention_id=1, customer_id="C1", recipient="+91", message="hi"
    )
    assert fast_fail.status == "FAILED"
    assert "circuit breaker open" in (fast_fail.error or "")
    assert slow_calls == 1

    clock[0] += 10.0
    recovered = await slow_executor.execute(
        intervention_id=1, customer_id="C1", recipient="+91", message="hi"
    )
    assert recovered.status == "FAILED"  # still slow, but probe ran
    assert slow_calls == 2


async def test_email_resend_retries_429_sends_idempotency_header_and_stops_on_4xx() -> None:
    seen_headers: list[dict[str, str]] = []

    async def _resend(url: str, headers: dict[str, str], payload: dict[str, Any]):
        seen_headers.append(dict(headers))
        if len(seen_headers) == 1:
            return 429, {"message": "rate limited"}
        return 200, {"id": "email_1"}

    executor = EmailExecutor(
        resend_api_key="re_test",
        http_transport=_resend,
        timeout_seconds=0.5,
        max_retries=2,
        backoff_base_seconds=0.0,
        backoff_max_seconds=0.0,
        circuit_breaker=CircuitBreaker(
            "test:email:resend", failure_threshold=5, recovery_timeout_seconds=10.0
        ),
    )
    result = await executor.execute(
        intervention_id=2,
        customer_id="C1",
        recipient="borrower@example.test",
        message="hello",
        idempotency_key="email-key",
    )
    assert result.executed is True and result.provider_message_id == "email_1"
    assert len(seen_headers) == 2
    assert all(item["Idempotency-Key"] == "email-key" for item in seen_headers)

    calls = 0

    async def _bad_request(url: str, headers: dict[str, str], payload: dict[str, Any]):
        nonlocal calls
        calls += 1
        return 422, {"message": "invalid recipient"}

    rejecting = EmailExecutor(
        resend_api_key="re_test",
        http_transport=_bad_request,
        timeout_seconds=0.5,
        max_retries=3,
        backoff_base_seconds=0.0,
        backoff_max_seconds=0.0,
        circuit_breaker=CircuitBreaker(
            "test:email:reject", failure_threshold=5, recovery_timeout_seconds=10.0
        ),
    )
    rejected = await rejecting.execute(
        intervention_id=2,
        customer_id="C1",
        recipient="borrower@example.test",
        message="hello",
    )
    assert rejected.status == "FAILED"
    assert "HTTP 422" in (rejected.error or "")
    assert calls == 1


async def test_email_smtp_retries_transient_failure_and_breaker_fast_fails() -> None:
    attempts = 0

    async def _smtp(
        host: str,
        port: int,
        username: str,
        password: str,
        from_addr: str,
        to_addr: str,
        subject: str,
        message: str,
    ) -> None:
        nonlocal attempts
        attempts += 1
        if attempts == 1:
            raise ConnectionError("smtp connection reset")

    executor = EmailExecutor(
        smtp_host="smtp.example.test",
        smtp_port=587,
        from_address="alerts@example.test",
        smtp_transport=_smtp,
        timeout_seconds=0.5,
        max_retries=2,
        backoff_base_seconds=0.0,
        backoff_max_seconds=0.0,
        circuit_breaker=CircuitBreaker(
            "test:email:smtp", failure_threshold=5, recovery_timeout_seconds=10.0
        ),
    )
    result = await executor.execute(
        intervention_id=3,
        customer_id="C1",
        recipient="borrower@example.test",
        message="hello",
    )
    assert result.executed is True and result.status == "EXECUTED"
    assert attempts == 2

    breaker = CircuitBreaker(
        "test:email:smtp:open", failure_threshold=1, recovery_timeout_seconds=60.0
    )
    breaker.record_failure()
    blocked_calls = 0

    async def _should_not_run(*args: Any) -> None:
        nonlocal blocked_calls
        blocked_calls += 1

    blocked = EmailExecutor(
        smtp_host="smtp.example.test",
        smtp_port=587,
        from_address="alerts@example.test",
        smtp_transport=_should_not_run,
        max_retries=0,
        circuit_breaker=breaker,
    )
    failed = await blocked.execute(
        intervention_id=3,
        customer_id="C1",
        recipient="borrower@example.test",
        message="hello",
    )
    assert failed.status == "FAILED"
    assert "circuit breaker open" in (failed.error or "")
    assert blocked_calls == 0


# ---------------------------------------------------------------------------
# ASR shared circuit breaker
# ---------------------------------------------------------------------------


async def test_asr_external_failure_opens_shared_breaker() -> None:
    reset_circuit_breakers()
    try:
        config = ASRConfig(
            api_key="test-key",
            api_base="https://asr.example.test/v1",
            demo_mode=False,
            sample_rate=16_000,
            min_utterance_ms=200,
        )
        calls = 0

        async def _down(wav: bytes) -> dict[str, Any]:
            nonlocal calls
            calls += 1
            raise RuntimeError("whisper outage")

        first_client = GroqWhisperASR(config=config, http_post=_down)
        second_client = GroqWhisperASR(config=config, http_post=_down)
        assert first_client._breaker() is second_client._breaker()
        threshold = first_client._breaker().failure_threshold

        for _ in range(threshold):
            failed = await first_client.transcribe(_pcm())
            assert failed.error is not None
            assert failed.error.code == "asr_request_failed"
        assert calls == threshold
        assert first_client._breaker().state == OPEN

        second = await second_client.transcribe(_pcm())
        assert second.error is not None
        assert second.error.code == "circuit_open"
        assert second.raw.get("circuit_open") is True
        assert calls == threshold
    finally:
        reset_circuit_breakers()


# ---------------------------------------------------------------------------
# LangGraph workflow deadlines and node instrumentation
# ---------------------------------------------------------------------------


class _SlowGraph:
    def __init__(self, delay: float = 0.2) -> None:
        self.delay = delay

    async def ainvoke(self, payload: Any, config: Any = None) -> dict[str, Any]:
        await asyncio.sleep(self.delay)
        return {"status": "APPROVED", "__interrupt__": ("ignored",)}


class _ImmediateGraph:
    async def ainvoke(self, payload: Any, config: Any = None) -> dict[str, Any]:
        return {"status": "APPROVED", "__interrupt__": ("ignored",)}


async def test_workflow_timeout_raises_and_records_timeout_metric() -> None:
    workflow = AgenticCaseWorkflow(
        deps=WorkflowDeps(toolkit=AgenticToolkit()), checkpointer=object(), timeout_seconds=0.01
    )
    workflow._graph = _SlowGraph(delay=0.2)
    before = AGENT_WORKFLOW_RUNS_TOTAL.labels(
        workflow="agent_case", operation="run", outcome="timeout"
    )._value.get()

    with pytest.raises(WorkflowTimeoutError) as exc_info:
        await workflow.run_case({"customer_id": "C1", "observation_week": "2026-W01"})
    assert exc_info.value.operation == "run"
    assert exc_info.value.timeout_seconds == pytest.approx(0.01)
    assert (
        AGENT_WORKFLOW_RUNS_TOTAL.labels(
            workflow="agent_case", operation="run", outcome="timeout"
        )._value.get()
        == before + 1
    )


async def test_workflow_success_records_run_and_strips_interrupt_marker() -> None:
    workflow = AgenticCaseWorkflow(
        deps=WorkflowDeps(toolkit=AgenticToolkit()), checkpointer=object(), timeout_seconds=1.0
    )
    workflow._graph = _ImmediateGraph()
    before = AGENT_WORKFLOW_RUNS_TOTAL.labels(
        workflow="agent_case", operation="run", outcome="ok"
    )._value.get()
    result = await workflow.run_case(
        {"customer_id": "C1", "observation_week": "2026-W01"}
    )
    assert result["status"] == "APPROVED"
    assert "__interrupt__" not in result
    assert (
        AGENT_WORKFLOW_RUNS_TOTAL.labels(
            workflow="agent_case", operation="run", outcome="ok"
        )._value.get()
        == before + 1
    )
    with pytest.raises(ValueError, match="timeout_seconds"):
        AgenticCaseWorkflow(deps=WorkflowDeps(toolkit=AgenticToolkit()), timeout_seconds=0.0)


async def test_instrument_node_metrics_success_error_and_interrupt() -> None:
    async def _ok(state: dict[str, Any]) -> dict[str, Any]:
        return {"status": "ok"}

    ok_node = _instrument_node("test_ok_node", _ok)
    labels = {
        "workflow": "agent_case",
        "node": "test_ok_node",
        "outcome": "ok",
    }
    metric_name = (
        f"{AGENT_WORKFLOW_NODE_DURATION_SECONDS._name}_count"
    )
    before_ok = REGISTRY.get_sample_value(metric_name, labels) or 0.0
    assert await ok_node({}) == {"status": "ok"}
    assert REGISTRY.get_sample_value(metric_name, labels) == before_ok + 1

    async def _error(state: dict[str, Any]) -> dict[str, Any]:
        raise RuntimeError("node failed")

    error_node = _instrument_node("test_error_node", _error)
    failures_before = AGENT_WORKFLOW_NODE_FAILURES_TOTAL.labels(
        workflow="agent_case",
        node="test_error_node",
        error_type="RuntimeError",
    )._value.get()
    with pytest.raises(RuntimeError, match="node failed"):
        await error_node({})
    assert (
        AGENT_WORKFLOW_NODE_FAILURES_TOTAL.labels(
            workflow="agent_case",
            node="test_error_node",
            error_type="RuntimeError",
        )._value.get()
        == failures_before + 1
    )

    class GraphInterrupt(Exception):
        pass

    async def _interrupt(state: dict[str, Any]) -> dict[str, Any]:
        raise GraphInterrupt("awaiting approval")

    interrupt_node = _instrument_node("test_interrupt_node", _interrupt)
    failures_before_interrupt = AGENT_WORKFLOW_NODE_FAILURES_TOTAL.labels(
        workflow="agent_case",
        node="test_interrupt_node",
        error_type="GraphInterrupt",
    )._value.get()
    with pytest.raises(GraphInterrupt):
        await interrupt_node({})
    assert (
        AGENT_WORKFLOW_NODE_FAILURES_TOTAL.labels(
            workflow="agent_case",
            node="test_interrupt_node",
            error_type="GraphInterrupt",
        )._value.get()
        == failures_before_interrupt
    )


# ---------------------------------------------------------------------------
# Bounded EWS inference wrappers
# ---------------------------------------------------------------------------


def _bare_scorer(*, max_concurrency: int = 1, acquire_timeout: float = 0.01) -> ScorerService:
    scorer = ScorerService.__new__(ScorerService)
    scorer._load_error = None
    scorer._inference_max_concurrency = max_concurrency
    scorer._inference_acquire_timeout_seconds = acquire_timeout
    scorer._inference_slots = threading.BoundedSemaphore(max_concurrency)
    return scorer


def test_inference_overload_fails_fast_and_records_metric() -> None:
    scorer = _bare_scorer(max_concurrency=1, acquire_timeout=0.01)
    scorer._inference_slots.acquire()
    before = INFERENCE_REQUESTS_TOTAL.labels(
        operation="score", outcome="overloaded"
    )._value.get()
    try:
        started = time.perf_counter()
        with pytest.raises(InferenceOverloadedError, match="overloaded"):
            scorer.score_raw(None)  # type: ignore[arg-type]
        assert time.perf_counter() - started < 1.0
        assert (
            INFERENCE_REQUESTS_TOTAL.labels(
                operation="score", outcome="overloaded"
            )._value.get()
            == before + 1
        )
    finally:
        scorer._inference_slots.release()
    assert scorer._inference_slots.acquire(blocking=False)
    scorer._inference_slots.release()


def test_inference_wrappers_record_outcomes_and_preserve_results() -> None:
    scorer = _bare_scorer(max_concurrency=2, acquire_timeout=0.1)
    scorer._score_raw_impl = lambda *args, **kwargs: {"risk": 0.42}  # type: ignore[method-assign]
    before_ok = INFERENCE_REQUESTS_TOTAL.labels(operation="score", outcome="ok")._value.get()

    assert scorer.score_raw(None)["risk"] == 0.42  # type: ignore[arg-type]
    assert (
        INFERENCE_REQUESTS_TOTAL.labels(operation="score", outcome="ok")._value.get()
        == before_ok + 1
    )

    def _boom(*args: Any, **kwargs: Any) -> dict[str, Any]:
        raise RuntimeError("inference failure")

    scorer._score_raw_impl = _boom  # type: ignore[method-assign]
    before_err = INFERENCE_REQUESTS_TOTAL.labels(
        operation="score", outcome="error"
    )._value.get()
    with pytest.raises(RuntimeError, match="inference failure"):
        scorer.score_raw(None)  # type: ignore[arg-type]
    assert (
        INFERENCE_REQUESTS_TOTAL.labels(
            operation="score", outcome="error"
        )._value.get()
        == before_err + 1
    )

    scorer._simulate_relief_impl = lambda *args, **kwargs: {"method": "payment_holiday"}  # type: ignore[method-assign]
    relief_ok_before = INFERENCE_REQUESTS_TOTAL.labels(
        operation="simulate_relief", outcome="ok"
    )._value.get()
    assert scorer.simulate_relief(None, "payment_holiday")["method"] == "payment_holiday"  # type: ignore[arg-type]
    assert (
        INFERENCE_REQUESTS_TOTAL.labels(
            operation="simulate_relief", outcome="ok"
        )._value.get()
        == relief_ok_before + 1
    )

    scorer._simulate_relief_impl = _boom  # type: ignore[method-assign]
    relief_err_before = INFERENCE_REQUESTS_TOTAL.labels(
        operation="simulate_relief", outcome="error"
    )._value.get()
    with pytest.raises(RuntimeError, match="inference failure"):
        scorer.simulate_relief(None, "payment_holiday")  # type: ignore[arg-type]
    assert (
        INFERENCE_REQUESTS_TOTAL.labels(
            operation="simulate_relief", outcome="error"
        )._value.get()
        == relief_err_before + 1
    )
