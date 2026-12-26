"""Prometheus instrumentation for every Early Signal tier.

One module, one default registry: the API exposes ``/metrics`` and each worker
exposes its own port (9101–9103 in compose).  Metric names are prefixed with
``early_signal_`` and labels are low-cardinality only — **never** customer ids
or correlation ids.

Helpers never raise: if a worker is started without Prometheus enabled, callers
can still import and call them safely.
"""

from __future__ import annotations

import time
from contextlib import contextmanager
from typing import Iterator

from prometheus_client import (
    CONTENT_TYPE_LATEST,
    Counter,
    Gauge,
    Histogram,
    generate_latest,
)

__all__ = [
    # metrics
    "SCORING_DURATION_SECONDS",
    "SCORING_JOBS_TOTAL",
    "DLQ_EVENTS_TOTAL",
    "WORKER_RETRIES_TOTAL",
    "LLM_CALLS_TOTAL",
    "LLM_CALL_DURATION_SECONDS",
    "LLM_FALLBACKS_TOTAL",
    "VOICE_SESSIONS_ACTIVE",
    "VOICE_TURNS_TOTAL",
    "VOICE_TURN_ASR_SECONDS",
    "VOICE_TURN_LLM_SECONDS",
    "VOICE_TURN_TTS_SECONDS",
    "KAFKA_MESSAGES_CONSUMED_TOTAL",
    "KAFKA_MESSAGES_PRODUCED_TOTAL",
    "POLICY_DECISIONS_TOTAL",
    "INTERVENTIONS_TOTAL",
    # helpers
    "observe_scoring_duration",
    "record_scoring_job",
    "record_dlq_event",
    "record_retry",
    "record_llm_call",
    "record_llm_fallback",
    "voice_session_started",
    "voice_session_finished",
    "observe_voice_turn",
    "record_kafka_consumed",
    "record_kafka_produced",
    "record_policy_decision",
    "record_intervention_transition",
    "scoring_timer",
    "metrics_payload",
    "metrics_content_type",
]

PREFIX = "early_signal"

# ---------------------------------------------------------------------------
# Scoring
# ---------------------------------------------------------------------------
SCORING_DURATION_SECONDS = Histogram(
    f"{PREFIX}_scoring_duration_seconds",
    "End-to-end scoring-worker duration per customer-week.",
    labelnames=("stage",),
    buckets=(0.005, 0.01, 0.02, 0.03, 0.05, 0.065, 0.08, 0.1, 0.14, 0.2, 0.5, 1.0, 5.0),
)

SCORING_JOBS_TOTAL = Counter(
    f"{PREFIX}_scoring_jobs_total",
    "Scoring jobs completed, labelled by outcome.",
    labelnames=("status", "risk_tier"),
)


@contextmanager
def scoring_timer(stage: str = "total") -> Iterator[None]:
    """Time a pipeline stage into :data:`SCORING_DURATION_SECONDS`."""
    started = time.perf_counter()
    try:
        yield
    finally:
        SCORING_DURATION_SECONDS.labels(stage=stage).observe(time.perf_counter() - started)


def observe_scoring_duration(seconds: float, *, stage: str = "total") -> None:
    """Record a pre-measured stage duration in seconds."""
    SCORING_DURATION_SECONDS.labels(stage=stage).observe(max(seconds, 0.0))


def record_scoring_job(*, status: str, risk_tier: str) -> None:
    """Increment the completed-scoring counter."""
    SCORING_JOBS_TOTAL.labels(status=status, risk_tier=risk_tier).inc()


# ---------------------------------------------------------------------------
# Reliability: DLQ + retries
# ---------------------------------------------------------------------------
DLQ_EVENTS_TOTAL = Counter(
    f"{PREFIX}_dlq_events_total",
    "Envelopes routed to predelinquency.dlq.",
    labelnames=("source_topic", "error_type"),
)

WORKER_RETRIES_TOTAL = Counter(
    f"{PREFIX}_worker_retries_total",
    "Retry attempts performed by Kafka workers.",
    labelnames=("topic", "attempt"),
)


def record_dlq_event(*, source_topic: str, error_type: str) -> None:
    """Increment the dead-letter counter."""
    DLQ_EVENTS_TOTAL.labels(
        source_topic=source_topic, error_type=error_type[:120]
    ).inc()


def record_retry(*, topic: str, attempt: int) -> None:
    """Increment the worker retry counter."""
    WORKER_RETRIES_TOTAL.labels(topic=topic, attempt=str(attempt)).inc()


# ---------------------------------------------------------------------------
# LLM gateway
# ---------------------------------------------------------------------------
LLM_CALLS_TOTAL = Counter(
    f"{PREFIX}_llm_calls_total",
    "Structured-output LLM calls by provider and outcome.",
    labelnames=("provider", "outcome"),
)

LLM_CALL_DURATION_SECONDS = Histogram(
    f"{PREFIX}_llm_call_duration_seconds",
    "LLM gateway latency.",
    labelnames=("provider",),
    buckets=(0.1, 0.25, 0.5, 0.75, 1.0, 1.5, 2.0, 3.0, 5.0, 8.0, 12.0, 30.0),
)

LLM_FALLBACKS_TOTAL = Counter(
    f"{PREFIX}_llm_fallbacks_total",
    "LLM gateway failovers (Groq -> Cerebras -> template).",
    labelnames=("provider", "reason"),
)

_PROVIDER_TO_LABEL = {
    "groq": "groq",
    "cerebras": "cerebras",
    "template": "template_fallback",
    "template_fallback": "template_fallback",
}


def record_llm_call(*, provider: str, outcome: str, seconds: float | None = None) -> None:
    """Record one gateway attempt (outcome: success | error | timeout | fallback)."""
    label = _PROVIDER_TO_LABEL.get(provider.lower(), provider.lower())
    LLM_CALLS_TOTAL.labels(provider=label, outcome=outcome).inc()
    if seconds is not None:
        LLM_CALL_DURATION_SECONDS.labels(provider=label).observe(max(seconds, 0.0))


def record_llm_fallback(*, provider: str, reason: str) -> None:
    """Record a provider failover (e.g. ``groq`` -> ``rate_limit``)."""
    label = _PROVIDER_TO_LABEL.get(provider.lower(), provider.lower())
    LLM_FALLBACKS_TOTAL.labels(provider=label, reason=reason[:120]).inc()


# ---------------------------------------------------------------------------
# Voice
# ---------------------------------------------------------------------------
VOICE_SESSIONS_ACTIVE = Gauge(
    f"{PREFIX}_voice_sessions_active",
    "Currently open WebSocket voice sessions.",
)

VOICE_TURNS_TOTAL = Counter(
    f"{PREFIX}_voice_turns_total",
    "Completed dialogue turns.",
    labelnames=("outcome",),
)

VOICE_TURN_ASR_SECONDS = Histogram(
    f"{PREFIX}_voice_turn_asr_seconds",
    "ASR (Whisper) latency per turn.",
    buckets=(0.05, 0.1, 0.15, 0.2, 0.3, 0.5, 0.75, 1.0, 2.0),
)

VOICE_TURN_LLM_SECONDS = Histogram(
    f"{PREFIX}_voice_turn_llm_seconds",
    "Dialogue LLM latency per turn.",
    buckets=(0.05, 0.1, 0.2, 0.3, 0.5, 0.75, 1.0, 1.5, 2.0, 4.0),
)

VOICE_TURN_TTS_SECONDS = Histogram(
    f"{PREFIX}_voice_turn_tts_seconds",
    "Time-to-first-TTS-byte per turn.",
    buckets=(0.05, 0.1, 0.15, 0.19, 0.25, 0.4, 0.6, 1.0, 2.0),
)


def voice_session_started() -> None:
    """Increment the active voice-session gauge."""
    VOICE_SESSIONS_ACTIVE.inc()


def voice_session_finished() -> None:
    """Decrement the active voice-session gauge (never below zero)."""
    try:
        VOICE_SESSIONS_ACTIVE.dec()
    except ValueError:  # pragma: no cover - gauge cannot go below 0
        VOICE_SESSIONS_ACTIVE.set(0)


def observe_voice_turn(
    *,
    asr_seconds: float | None = None,
    llm_seconds: float | None = None,
    tts_first_byte_seconds: float | None = None,
    outcome: str = "ok",
) -> None:
    """Record per-turn ASR / LLM / TTS latency and the turn counter."""
    if asr_seconds is not None:
        VOICE_TURN_ASR_SECONDS.observe(max(asr_seconds, 0.0))
    if llm_seconds is not None:
        VOICE_TURN_LLM_SECONDS.observe(max(llm_seconds, 0.0))
    if tts_first_byte_seconds is not None:
        VOICE_TURN_TTS_SECONDS.observe(max(tts_first_byte_seconds, 0.0))
    VOICE_TURNS_TOTAL.labels(outcome=outcome).inc()


# ---------------------------------------------------------------------------
# Kafka
# ---------------------------------------------------------------------------
KAFKA_MESSAGES_CONSUMED_TOTAL = Counter(
    f"{PREFIX}_kafka_messages_consumed_total",
    "Messages consumed by workers.",
    labelnames=("topic", "status"),
)

KAFKA_MESSAGES_PRODUCED_TOTAL = Counter(
    f"{PREFIX}_kafka_messages_produced_total",
    "Messages produced to Kafka.",
    labelnames=("topic",),
)


def record_kafka_consumed(*, topic: str, status: str = "ok") -> None:
    """Count one consumed message (status: ok | retry | dlq | skipped)."""
    KAFKA_MESSAGES_CONSUMED_TOTAL.labels(topic=topic, status=status).inc()


def record_kafka_produced(*, topic: str) -> None:
    """Count one produced message."""
    KAFKA_MESSAGES_PRODUCED_TOTAL.labels(topic=topic).inc()


# ---------------------------------------------------------------------------
# Policy / interventions
# ---------------------------------------------------------------------------
POLICY_DECISIONS_TOTAL = Counter(
    f"{PREFIX}_policy_decisions_total",
    "Deterministic policy decisions.",
    labelnames=("channel", "severity", "hard_stop"),
)

INTERVENTIONS_TOTAL = Counter(
    f"{PREFIX}_interventions_total",
    "Intervention state transitions persisted.",
    labelnames=("status", "channel"),
)


def record_policy_decision(*, channel: str, severity: str, hard_stop: bool) -> None:
    """Count one policy decision."""
    POLICY_DECISIONS_TOTAL.labels(
        channel=channel, severity=severity, hard_stop=str(bool(hard_stop)).lower()
    ).inc()


def record_intervention_transition(*, status: str, channel: str) -> None:
    """Count one persisted intervention transition."""
    INTERVENTIONS_TOTAL.labels(status=status, channel=channel).inc()


# ---------------------------------------------------------------------------
# Exposition
# ---------------------------------------------------------------------------
def metrics_payload() -> bytes:
    """Render the default Prometheus registry."""
    return generate_latest()


def metrics_content_type() -> str:
    """Content type for the ``/metrics`` response."""
    return CONTENT_TYPE_LATEST
