"""Observability contracts (Batch 012 / OBS-001).

Covers the single observability source: opaque correlation tokens preserved in
logs/context and mapped deterministically at UUID boundaries, structured JSON
logging, unhandled API error correlation, LLM attempt metric ordering, and SSE
slow-subscriber drop metrics.
"""

from __future__ import annotations

import io
import json
import logging
import sys
import uuid
from contextlib import contextmanager
from types import SimpleNamespace
from typing import Any, Iterator

import structlog
from pydantic import BaseModel

from src.agentic.llm_gateway import LLMGateway
from src.api import errors as errors_module
from src.api.sse import SSEHub
from src.core import logging as logging_module
from src.core.logging import (
    bind_correlation_id_token,
    clear_correlation_id,
    configure_logging,
    correlation_context,
    ensure_correlation_id,
    get_correlation_id,
    get_logger,
    normalize_correlation_id,
    reset_correlation_id,
)
from src.core.metrics import (
    LLM_CALLS_TOTAL,
    SSE_CLIENTS,
    SSE_EVENTS_DROPPED_TOTAL,
)
from src.core.utils import uuid_or_none


@contextmanager
def _captured_json_logs() -> Iterator[io.StringIO]:
    root = logging.getLogger()
    old_handlers = list(root.handlers)
    old_level = root.level
    old_config = structlog.get_config()
    old_configured = logging_module._CONFIGURED
    old_service = logging_module._service_name.get()
    old_stdout = sys.stdout
    buffer = io.StringIO()
    sys.stdout = buffer
    try:
        configure_logging(
            level="INFO", json_logs=True, service_name="obs-test", force=True
        )
        yield buffer
    finally:
        sys.stdout = old_stdout
        root.handlers[:] = old_handlers
        root.setLevel(old_level)
        logging_module._CONFIGURED = old_configured
        logging_module._service_name.set(old_service)
        structlog.configure(**old_config)


def _json_lines(buffer: io.StringIO) -> list[dict[str, Any]]:
    lines = []
    for raw in buffer.getvalue().splitlines():
        raw = raw.strip()
        if not raw:
            continue
        lines.append(json.loads(raw))
    return lines


def test_normalize_correlation_id_preserves_opaque_tokens_and_canonicalizes_uuids() -> None:
    assert normalize_correlation_id("  opaque/trace:42  ") == "opaque/trace:42"
    assert normalize_correlation_id(
        "AAAAAAAA-AAAA-4AAA-8AAA-AAAAAAAAAAAA"
    ) == "aaaaaaaa-aaaa-4aaa-8aaa-aaaaaaaaaaaa"
    long_token = "x" * 200
    assert normalize_correlation_id(long_token) == "x" * 128
    assert normalize_correlation_id(None) is None
    assert normalize_correlation_id("   ") is None

    generated = ensure_correlation_id(None)
    assert uuid.UUID(generated)
    assert uuid.UUID(ensure_correlation_id("   "))
    assert ensure_correlation_id("opaque/trace:42") == "opaque/trace:42"


def test_correlation_context_and_reset_token_bind_stdlib_and_structlog_context() -> None:
    clear_correlation_id()
    assert get_correlation_id() is None

    with correlation_context("  opaque/trace:42  ") as cid:
        assert cid == "opaque/trace:42"
        assert get_correlation_id() == "opaque/trace:42"
        assert structlog.contextvars.get_contextvars()["correlation_id"] == "opaque/trace:42"

    assert get_correlation_id() is None
    assert "correlation_id" not in structlog.contextvars.get_contextvars()

    bound_id, token = bind_correlation_id_token("raw-token")
    try:
        assert bound_id == "raw-token"
        assert get_correlation_id() == "raw-token"
        assert structlog.contextvars.get_contextvars()["correlation_id"] == "raw-token"
    finally:
        reset_correlation_id(token)
    assert get_correlation_id() is None
    assert "correlation_id" not in structlog.contextvars.get_contextvars()


def test_uuid_or_none_skips_blank_and_maps_opaque_tokens_deterministically() -> None:
    assert uuid_or_none(None) is None
    assert uuid_or_none("") is None
    assert uuid_or_none("   ") is None

    explicit = uuid_or_none("11111111-1111-4111-8111-111111111111")
    assert explicit == uuid.UUID("11111111-1111-4111-8111-111111111111")

    first = uuid_or_none("opaque/trace:42")
    second = uuid_or_none("opaque/trace:42")
    assert first is not None
    assert first == second
    assert first != uuid_or_none("opaque/trace:43")


def test_json_logging_emits_service_and_opaque_correlation_id() -> None:
    with _captured_json_logs() as buffer:
        with correlation_context("opaque/log-trace/42"):
            get_logger("test.observability").info("observability_probe", value=7)
        payload = _json_lines(buffer)

    assert payload, "expected a JSON log line"
    line = payload[-1]
    assert line["event"] == "observability_probe"
    assert line["service"] == "obs-test"
    assert line["correlation_id"] == "opaque/log-trace/42"
    assert line["value"] == 7
    assert line["level"] == "info"


def test_unhandled_error_response_logs_and_envelopes_bound_correlation(
    monkeypatch: Any,
) -> None:
    seen: dict[str, Any] = {}

    class _ProbeLogger:
        def exception(self, event: str, **kwargs: Any) -> None:
            seen["event"] = event
            seen["correlation_id"] = get_correlation_id()
            seen["kwargs"] = kwargs

    monkeypatch.setattr(errors_module, "_log", _ProbeLogger())
    request = SimpleNamespace(
        url=SimpleNamespace(path="/api/_boom"),
        state=SimpleNamespace(correlation_id="opaque-trace/42"),
    )
    with correlation_context("opaque-trace/42"):
        response = errors_module.unhandled_error_response(
            request, RuntimeError("boom")
        )

    assert response.status_code == 500
    body = json.loads(response.body.decode())
    assert body["error"]["code"] == "internal_error"
    assert body["error"]["detail"]["type"] == "RuntimeError"
    assert body["correlation_id"] == "opaque-trace/42"
    assert seen["event"] == "unhandled_api_exception"
    assert seen["correlation_id"] == "opaque-trace/42"
    assert seen["kwargs"]["path"] == "/api/_boom"
    assert "RuntimeError" in seen["kwargs"]["error"]


async def test_llm_validation_failure_is_not_counted_as_success() -> None:
    class _Draft(BaseModel):
        message: str

    class _FlakyStructuredModel:
        def __init__(self) -> None:
            self.calls = 0

        def with_structured_output(self, schema: type[BaseModel]) -> Any:
            self.schema = schema
            return self

        async def ainvoke(self, messages: list[tuple[str, str]]) -> Any:
            self.calls += 1
            if self.calls == 1:
                return object()
            return {"message": "ok"}

    client = _FlakyStructuredModel()
    gateway = LLMGateway(
        groq_api_key="test-key",
        cerebras_api_key=None,
        timeout_seconds=1.0,
        max_retries=1,
        backoff_base_seconds=0.0,
        clients={"groq": client},
    )
    errors_before = LLM_CALLS_TOTAL.labels(provider="groq", outcome="error")._value.get()
    successes_before = LLM_CALLS_TOTAL.labels(
        provider="groq", outcome="success"
    )._value.get()

    result, provider = await gateway.structured(
        _Draft, prompt="write", providers=["groq"]
    )

    assert provider == "groq"
    assert result.message == "ok"
    assert client.calls == 2
    assert (
        LLM_CALLS_TOTAL.labels(provider="groq", outcome="error")._value.get()
        == errors_before + 1
    )
    assert (
        LLM_CALLS_TOTAL.labels(provider="groq", outcome="success")._value.get()
        == successes_before + 1
    )


async def test_sse_slow_subscriber_drop_updates_metric_and_gauge() -> None:
    hub = SSEHub(redis_client=None, queue_size=4)
    client = hub.register()
    drops_before = SSE_EVENTS_DROPPED_TOTAL.labels(reason="queue_full")._value.get()
    try:
        assert SSE_CLIENTS._value.get() == 1
        for index in range(6):
            hub.broadcast({"index": index})
        assert client.dropped == 2
        assert (
            SSE_EVENTS_DROPPED_TOTAL.labels(reason="queue_full")._value.get()
            == drops_before + 2
        )
    finally:
        hub.unregister(client)
    assert SSE_CLIENTS._value.get() == 0


def test_intervention_transition_metrics_flush_only_after_commit() -> None:
    from sqlalchemy import create_engine
    from sqlalchemy.orm import Session

    from src.core.metrics import INTERVENTIONS_TOTAL
    from src.storage.postgres.repos import interventions as interventions_repo

    engine = create_engine("sqlite://")
    try:
        with Session(engine) as session:
            before = INTERVENTIONS_TOTAL.labels(
                status="APPROVED", channel="email"
            )._value.get()
            interventions_repo._queue_transition_metric(
                session, {"status": "APPROVED", "channel": "Email"}
            )
            assert (
                INTERVENTIONS_TOTAL.labels(
                    status="APPROVED", channel="email"
                )._value.get()
                == before
            )
            session.commit()
            assert (
                INTERVENTIONS_TOTAL.labels(
                    status="APPROVED", channel="email"
                )._value.get()
                == before + 1
            )

        with Session(engine) as session:
            before = INTERVENTIONS_TOTAL.labels(
                status="REJECTED", channel="email"
            )._value.get()
            interventions_repo._queue_transition_metric(
                session, {"status": "REJECTED", "channel": "email"}
            )
            session.rollback()
            assert (
                INTERVENTIONS_TOTAL.labels(
                    status="REJECTED", channel="email"
                )._value.get()
                == before
            )
    finally:
        engine.dispose()


def test_voice_session_gauge_keeps_external_metric_name() -> None:
    from src.core.metrics import VOICE_SESSIONS_ACTIVE

    assert VOICE_SESSIONS_ACTIVE._name == "early_signal_voice_ws_sessions"
