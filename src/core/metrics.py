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
    "CIRCUIT_BREAKER_STATE",
    "CIRCUIT_BREAKER_TRANSITIONS_TOTAL",
    "CIRCUIT_BREAKER_REJECTIONS_TOTAL",
    "VOICE_SESSIONS_ACTIVE",
    "VOICE_TURNS_TOTAL",
    "VOICE_TURN_ASR_SECONDS",
    "VOICE_TURN_LLM_SECONDS",
    "VOICE_TURN_TTS_SECONDS",
    "KAFKA_MESSAGES_CONSUMED_TOTAL",
    "KAFKA_MESSAGES_PRODUCED_TOTAL",
    "KAFKA_PROCESSING_DURATION_SECONDS",
    "KAFKA_HANDLER_FAILURES_TOTAL",
    "KAFKA_COMMIT_FAILURES_TOTAL",
    "KAFKA_DLQ_PUBLISH_FAILURES_TOTAL",
    "KAFKA_POLL_FAILURES_TOTAL",
    "KAFKA_CONSUMER_RECONNECTS_TOTAL",
    "SSE_PUBLISH_FAILURES_TOTAL",
    "SSE_CLIENTS",
    "SSE_EVENTS_DROPPED_TOTAL",
    "API_REQUESTS_TOTAL",
    "API_ERRORS_TOTAL",
    "API_REQUEST_DURATION_SECONDS",
    "AGENT_CASES_TOTAL",
    "AGENT_WORKFLOW_RUNS_TOTAL",
    "AGENT_WORKFLOW_RUN_DURATION_SECONDS",
    "AGENT_WORKFLOW_NODE_DURATION_SECONDS",
    "AGENT_WORKFLOW_NODE_FAILURES_TOTAL",
    "INFERENCE_REQUESTS_TOTAL",
    "INFERENCE_DURATION_SECONDS",
    "INFERENCE_STAGE_DURATION_SECONDS",
    "INFERENCE_IN_FLIGHT",
    "MODEL_INFO",
    "DISPATCH_OUTCOMES_TOTAL",
    "POLICY_DECISIONS_TOTAL",
    "INTERVENTIONS_TOTAL",
    # helpers
    "observe_scoring_duration",
    "record_scoring_job",
    "record_dlq_event",
    "record_retry",
    "record_llm_call",
    "record_llm_fallback",
    "record_circuit_transition",
    "record_circuit_rejection",
    "voice_session_started",
    "voice_session_finished",
    "observe_voice_turn",
    "record_kafka_consumed",
    "record_kafka_produced",
    "observe_kafka_processing",
    "record_kafka_handler_failure",
    "record_kafka_commit_failure",
    "record_kafka_dlq_publish_failure",
    "record_kafka_poll_failure",
    "record_kafka_consumer_reconnect",
    "record_sse_publish_failure",
    "record_sse_drop",
    "set_sse_clients",
    "record_api_request",
    "observe_api_request",
    "record_api_error",
    "record_agent_case",
    "record_agent_workflow_run",
    "observe_agent_workflow_node",
    "record_agent_workflow_node_failure",
    "record_inference_call",
    "observe_inference_stage",
    "inference_in_flight_inc",
    "inference_in_flight_dec",
    "set_model_info",
    "record_dispatch_outcome",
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
# Circuit breakers
# ---------------------------------------------------------------------------
CIRCUIT_BREAKER_STATE = Gauge(
    f"{PREFIX}_circuit_breaker_state",
    "Circuit breaker state (0=closed, 1=open, 2=half_open).",
    labelnames=("breaker",),
)

CIRCUIT_BREAKER_TRANSITIONS_TOTAL = Counter(
    f"{PREFIX}_circuit_breaker_transitions_total",
    "Circuit breaker state transitions.",
    labelnames=("breaker", "to_state"),
)

CIRCUIT_BREAKER_REJECTIONS_TOTAL = Counter(
    f"{PREFIX}_circuit_breaker_rejections_total",
    "Calls rejected fast because the circuit breaker was open.",
    labelnames=("breaker",),
)


def record_circuit_transition(*, breaker: str, to_state: str) -> None:
    """Record a breaker transition and publish its current numeric state."""
    labels = (breaker[:120],)
    CIRCUIT_BREAKER_TRANSITIONS_TOTAL.labels(breaker=labels[0], to_state=to_state).inc()
    CIRCUIT_BREAKER_STATE.labels(breaker=labels[0]).set({"closed": 0, "open": 1, "half_open": 2}.get(to_state, 0))


def record_circuit_rejection(*, breaker: str) -> None:
    """Count one fail-fast rejection from an open or probe-saturated breaker."""
    CIRCUIT_BREAKER_REJECTIONS_TOTAL.labels(breaker=breaker[:120]).inc()


# ---------------------------------------------------------------------------
# Voice
# ---------------------------------------------------------------------------
# Keep the established external metric name used by dashboards/alerts.
VOICE_SESSIONS_ACTIVE = Gauge(
    f"{PREFIX}_voice_ws_sessions",
    "Active voice WebSocket sessions.",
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

KAFKA_PROCESSING_DURATION_SECONDS = Histogram(
    f"{PREFIX}_kafka_processing_seconds",
    "Kafka worker message processing duration.",
    labelnames=("worker", "topic"),
    buckets=(0.001, 0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1.0, 2.5, 5.0, 15.0),
)

KAFKA_HANDLER_FAILURES_TOTAL = Counter(
    f"{PREFIX}_kafka_handler_failures_total",
    "Kafka worker handler failures by error type.",
    labelnames=("worker", "topic", "error_type"),
)

KAFKA_COMMIT_FAILURES_TOTAL = Counter(
    f"{PREFIX}_kafka_commit_failures_total",
    "Kafka worker offset commit failures.",
    labelnames=("worker",),
)

KAFKA_DLQ_PUBLISH_FAILURES_TOTAL = Counter(
    f"{PREFIX}_kafka_dlq_publish_failures_total",
    "Kafka worker dead-letter publish failures.",
    labelnames=("worker", "topic"),
)

KAFKA_POLL_FAILURES_TOTAL = Counter(
    f"{PREFIX}_kafka_poll_failures_total",
    "Kafka worker poll/getmany failures by error type.",
    labelnames=("worker", "error_type"),
)

KAFKA_CONSUMER_RECONNECTS_TOTAL = Counter(
    f"{PREFIX}_kafka_consumer_reconnects_total",
    "Kafka worker consumer reconnect attempts by outcome.",
    labelnames=("worker", "outcome"),
)

SSE_PUBLISH_FAILURES_TOTAL = Counter(
    f"{PREFIX}_sse_publish_failures_total",
    "Best-effort SSE publication failures.",
    labelnames=("worker",),
)

SSE_CLIENTS = Gauge(
    f"{PREFIX}_sse_clients",
    "Currently connected SSE dashboard clients.",
)

SSE_EVENTS_DROPPED_TOTAL = Counter(
    f"{PREFIX}_sse_events_dropped_total",
    "SSE frames dropped to protect slow subscribers.",
    labelnames=("reason",),
)

API_REQUESTS_TOTAL = Counter(
    f"{PREFIX}_api_requests_total",
    "HTTP requests handled by the API tier.",
    labelnames=("method", "path", "status"),
)

API_ERRORS_TOTAL = Counter(
    f"{PREFIX}_api_errors_total",
    "HTTP error responses by status.",
    labelnames=("status",),
)

API_REQUEST_DURATION_SECONDS = Histogram(
    f"{PREFIX}_api_request_duration_seconds",
    "HTTP request latency.",
    labelnames=("method", "path"),
    buckets=(0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1.0, 2.5, 5.0),
)

AGENT_CASES_TOTAL = Counter(
    f"{PREFIX}_agent_cases_total",
    "Agentic case outcomes by disposition and risk tier.",
    labelnames=("outcome", "tier"),
)

AGENT_WORKFLOW_RUNS_TOTAL = Counter(
    f"{PREFIX}_agent_workflow_runs_total",
    "LangGraph workflow runs by operation and outcome.",
    labelnames=("workflow", "operation", "outcome"),
)

AGENT_WORKFLOW_RUN_DURATION_SECONDS = Histogram(
    f"{PREFIX}_agent_workflow_run_duration_seconds",
    "LangGraph workflow run latency.",
    labelnames=("workflow", "operation", "outcome"),
    buckets=(0.05, 0.1, 0.25, 0.5, 1.0, 2.0, 4.0, 8.0, 15.0, 30.0, 60.0),
)

AGENT_WORKFLOW_NODE_DURATION_SECONDS = Histogram(
    f"{PREFIX}_agent_workflow_node_duration_seconds",
    "LangGraph node latency.",
    labelnames=("workflow", "node", "outcome"),
    buckets=(0.001, 0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1.0, 2.0, 5.0, 12.0),
)

AGENT_WORKFLOW_NODE_FAILURES_TOTAL = Counter(
    f"{PREFIX}_agent_workflow_node_failures_total",
    "LangGraph node failures by error type.",
    labelnames=("workflow", "node", "error_type"),
)

INFERENCE_REQUESTS_TOTAL = Counter(
    f"{PREFIX}_inference_requests_total",
    "EWS inference requests by operation and outcome.",
    labelnames=("operation", "outcome"),
)

INFERENCE_DURATION_SECONDS = Histogram(
    f"{PREFIX}_inference_duration_seconds",
    "EWS inference latency per operation.",
    labelnames=("operation",),
    buckets=(0.002, 0.005, 0.01, 0.02, 0.03, 0.05, 0.08, 0.1, 0.2, 0.5, 1.0, 5.0),
)

INFERENCE_STAGE_DURATION_SECONDS = Histogram(
    f"{PREFIX}_inference_stage_duration_seconds",
    "EWS scoring stage duration for the 11-stage pipeline.",
    labelnames=("stage",),
    buckets=(0.0005, 0.001, 0.0025, 0.005, 0.01, 0.02, 0.04, 0.08, 0.15, 0.3, 1.0),
)

INFERENCE_IN_FLIGHT = Gauge(
    f"{PREFIX}_inference_in_flight",
    "EWS scoring operations currently executing.",
)

MODEL_INFO = Gauge(
    f"{PREFIX}_model_info",
    "Loaded EWS model identity (always 1; label carries version + digest).",
    labelnames=("model_version", "artifact_digest"),
)

DISPATCH_OUTCOMES_TOTAL = Counter(
    f"{PREFIX}_dispatch_outcomes_total",
    "Dispatch worker outcomes by disposition and channel.",
    labelnames=("outcome", "channel"),
)


def record_kafka_consumed(*, topic: str, status: str = "ok") -> None:
    """Count one consumed message (status: ok | retry | dlq | poison | skipped)."""
    KAFKA_MESSAGES_CONSUMED_TOTAL.labels(topic=topic, status=status).inc()


def record_kafka_produced(*, topic: str) -> None:
    """Count one produced message."""
    KAFKA_MESSAGES_PRODUCED_TOTAL.labels(topic=topic).inc()


def observe_kafka_processing(seconds: float, *, worker: str, topic: str) -> None:
    """Record one message's handler duration in seconds."""
    KAFKA_PROCESSING_DURATION_SECONDS.labels(worker=worker, topic=topic).observe(
        max(seconds, 0.0)
    )


def record_kafka_handler_failure(*, worker: str, topic: str, error_type: str) -> None:
    """Count one handler failure."""
    KAFKA_HANDLER_FAILURES_TOTAL.labels(
        worker=worker, topic=topic, error_type=error_type[:120]
    ).inc()


def record_kafka_commit_failure(*, worker: str) -> None:
    """Count one offset commit failure."""
    KAFKA_COMMIT_FAILURES_TOTAL.labels(worker=worker).inc()


def record_kafka_dlq_publish_failure(*, worker: str, topic: str) -> None:
    """Count one DLQ publication failure."""
    KAFKA_DLQ_PUBLISH_FAILURES_TOTAL.labels(worker=worker, topic=topic).inc()


def record_kafka_poll_failure(*, worker: str, error_type: str) -> None:
    """Count one Kafka poll/getmany failure."""
    KAFKA_POLL_FAILURES_TOTAL.labels(
        worker=worker, error_type=error_type[:120]
    ).inc()


def record_kafka_consumer_reconnect(*, worker: str, outcome: str = "ok") -> None:
    """Count one Kafka consumer reconnect attempt."""
    KAFKA_CONSUMER_RECONNECTS_TOTAL.labels(worker=worker, outcome=outcome).inc()


def record_sse_publish_failure(*, worker: str) -> None:
    """Count one best-effort SSE publish failure."""
    SSE_PUBLISH_FAILURES_TOTAL.labels(worker=worker).inc()


def record_sse_drop(*, reason: str = "queue_full") -> None:
    """Count one SSE frame dropped for a slow subscriber."""
    SSE_EVENTS_DROPPED_TOTAL.labels(reason=reason).inc()


def set_sse_clients(count: int) -> None:
    """Set the current number of connected SSE subscribers."""
    SSE_CLIENTS.set(max(0, int(count)))


def record_api_request(*, method: str, path: str, status: int | str) -> None:
    """Count one handled HTTP request."""
    API_REQUESTS_TOTAL.labels(
        method=method.upper(), path=path, status=str(status)
    ).inc()


def observe_api_request(seconds: float, *, method: str, path: str) -> None:
    """Record one HTTP request duration in seconds."""
    API_REQUEST_DURATION_SECONDS.labels(
        method=method.upper(), path=path
    ).observe(max(seconds, 0.0))


def record_api_error(*, status: int | str) -> None:
    """Count one HTTP error response."""
    API_ERRORS_TOTAL.labels(status=str(status)).inc()


def record_agent_case(*, outcome: str, tier: str) -> None:
    """Count one agentic case outcome."""
    AGENT_CASES_TOTAL.labels(outcome=outcome, tier=tier).inc()


def record_agent_workflow_run(
    *, workflow: str, operation: str, outcome: str, seconds: float
) -> None:
    """Record one workflow run duration and outcome."""
    AGENT_WORKFLOW_RUNS_TOTAL.labels(
        workflow=workflow, operation=operation, outcome=outcome
    ).inc()
    AGENT_WORKFLOW_RUN_DURATION_SECONDS.labels(
        workflow=workflow, operation=operation, outcome=outcome
    ).observe(max(seconds, 0.0))


def observe_agent_workflow_node(
    *, workflow: str, node: str, outcome: str, seconds: float
) -> None:
    """Record one workflow node duration and outcome."""
    AGENT_WORKFLOW_NODE_DURATION_SECONDS.labels(
        workflow=workflow, node=node, outcome=outcome
    ).observe(max(seconds, 0.0))


def record_agent_workflow_node_failure(
    *, workflow: str, node: str, error_type: str
) -> None:
    """Count one workflow node failure."""
    AGENT_WORKFLOW_NODE_FAILURES_TOTAL.labels(
        workflow=workflow, node=node, error_type=error_type[:120]
    ).inc()


def record_inference_call(*, operation: str, outcome: str, seconds: float) -> None:
    """Record one inference request latency and outcome."""
    INFERENCE_REQUESTS_TOTAL.labels(operation=operation, outcome=outcome).inc()
    INFERENCE_DURATION_SECONDS.labels(operation=operation).observe(max(seconds, 0.0))


def observe_inference_stage(*, stage: str, seconds: float) -> None:
    """Record one of the 11 scoring stage durations."""
    INFERENCE_STAGE_DURATION_SECONDS.labels(stage=stage).observe(max(seconds, 0.0))


def inference_in_flight_inc() -> None:
    INFERENCE_IN_FLIGHT.inc()


def inference_in_flight_dec() -> None:
    try:
        INFERENCE_IN_FLIGHT.dec()
    except ValueError:  # pragma: no cover - gauge cannot go below 0
        INFERENCE_IN_FLIGHT.set(0)


def set_model_info(*, model_version: str, artifact_digest: str) -> None:
    """Publish the loaded model identity; clears stale label sets."""
    MODEL_INFO.clear()
    MODEL_INFO.labels(
        model_version=model_version or "unknown",
        artifact_digest=(artifact_digest or "unknown")[:64],
    ).set(1)


def record_dispatch_outcome(*, outcome: str, channel: str) -> None:
    """Count one dispatch worker outcome."""
    DISPATCH_OUTCOMES_TOTAL.labels(outcome=outcome, channel=channel).inc()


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
