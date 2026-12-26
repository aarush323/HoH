"""Prometheus metrics for the API tier (module-level: one registry per process).

Kept in its own module so both :mod:`.main` (HTTP middleware) and the route
modules (active voice sessions) can import the same instruments without a
circular import.  Every helper is a no-op when ``prometheus_client`` is absent
or a label is wrong — metrics must never break a request.
"""

from __future__ import annotations

from typing import Any

__all__ = [
    "API_ERRORS",
    "API_LATENCY",
    "API_REQUESTS",
    "SSE_CLIENTS",
    "WS_VOICE_SESSIONS",
    "inc",
    "observe",
    "set_gauge",
]

try:  # prometheus_client is a hard dependency of the deployment image
    from prometheus_client import Counter, Gauge, Histogram

    API_REQUESTS: Any = Counter(
        "early_signal_api_requests_total",
        "HTTP requests handled by the API tier",
        ["method", "path", "status"],
    )
    API_ERRORS: Any = Counter(
        "early_signal_api_errors_total",
        "HTTP error responses by status",
        ["status"],
    )
    API_LATENCY: Any = Histogram(
        "early_signal_api_request_duration_seconds",
        "HTTP request latency",
        ["method", "path"],
        buckets=(0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1.0, 2.5, 5.0),
    )
    SSE_CLIENTS: Any = Gauge(
        "early_signal_sse_clients",
        "Currently connected SSE dashboard clients",
    )
    WS_VOICE_SESSIONS: Any = Gauge(
        "early_signal_voice_ws_sessions",
        "Active voice WebSocket sessions",
    )
except Exception:  # pragma: no cover
    API_REQUESTS = API_ERRORS = API_LATENCY = SSE_CLIENTS = WS_VOICE_SESSIONS = None


def inc(metric: Any, **labels: Any) -> None:
    if metric is None:
        return
    try:
        (metric.labels(**labels) if labels else metric).inc()
    except Exception:  # pragma: no cover
        pass


def observe(metric: Any, value: float, **labels: Any) -> None:
    if metric is None:
        return
    try:
        (metric.labels(**labels) if labels else metric).observe(value)
    except Exception:  # pragma: no cover
        pass


def set_gauge(metric: Any, value: float, **labels: Any) -> None:
    if metric is None:
        return
    try:
        (metric.labels(**labels) if labels else metric).set(value)
    except Exception:  # pragma: no cover
        pass
