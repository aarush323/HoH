"""Lazy dependency helpers for the Early Signal streaming worker tier.

The workers are implemented strictly against the contracts in ``docs/LLD.md``.
Sibling packages (``src.core``, ``src.domain``, ``src.storage``, ``src.ml``,
``src.agentic``) are built by other workers in the same repository, so every
import here is lazy and defensive:

* when the real package exists it is always preferred;
* when it does not exist yet, a minimal, contract-compatible shim keeps the
  worker modules importable and unit-testable.

Shims never fabricate production data. Storage, ML and agentic dependencies are
injected through the protocols in :mod:`src.streaming.ports`; production wiring
(:mod:`src.streaming.wiring`) fails loudly when a real dependency is missing.
"""

from __future__ import annotations

import asyncio
import inspect
import json
import math
import os
import uuid
from contextlib import suppress
from contextvars import ContextVar
from dataclasses import dataclass, fields
from datetime import date, datetime, timezone
from decimal import Decimal
from enum import Enum
from types import SimpleNamespace
from typing import Any, Awaitable, Callable, Iterable, Mapping, MutableMapping, Sequence

# --- Canonical topic / channel names (docs/LLD.md section 2.2) --------------
TOPIC_TELEMETRY = "telemetry.weekly.raw"
TOPIC_RISK_SCORED = "risk.scored"
TOPIC_INTERVENTIONS = "interventions.events"
TOPIC_DLQ = "predelinquency.dlq"
CHANNEL_SSE_LIVE = "sse:live"
SCHEMA_VERSION = "1.0"

EVENT_NAMES: tuple[str, ...] = (
    "TelemetryEvent",
    "RiskScoredEvent",
    "InterventionEvent",
    "DLQEnvelope",
)

_CORRELATION_ID: ContextVar[str | None] = ContextVar(
    "early_signal_correlation_id", default=None
)


# ---------------------------------------------------------------------------
# Small utilities
# ---------------------------------------------------------------------------
def utcnow() -> datetime:
    """Timezone-aware UTC timestamp."""
    return datetime.now(timezone.utc)


def new_id() -> str:
    return str(uuid.uuid4())


_UUID_NAMESPACE = uuid.uuid5(uuid.NAMESPACE_URL, "https://earlysignal.hoh/streaming")


def ensure_uuid(value: Any) -> str:
    """Return a canonical UUID string for the domain envelope contracts.

    Kafka headers may carry external correlation tokens; the canonical domain
    envelopes (``src.domain.events``) require UUIDs. Valid UUIDs pass through
    unchanged; anything else is deterministically mapped with UUIDv5 so the same
    token always produces the same traceable id.
    """
    if isinstance(value, uuid.UUID):
        return str(value)
    if value is None:
        return str(uuid.uuid4())
    text = str(value).strip()
    try:
        return str(uuid.UUID(text))
    except (ValueError, AttributeError, TypeError):
        return str(uuid.uuid5(_UUID_NAMESPACE, text))


def uuid_or_none(value: Any) -> uuid.UUID | None:
    if value is None:
        return None
    try:
        return value if isinstance(value, uuid.UUID) else uuid.UUID(str(value))
    except (ValueError, AttributeError, TypeError):
        return uuid.UUID(ensure_uuid(value))


def as_str(value: Any) -> str | None:
    """Stringify enums/values while preserving ``None``."""
    if value is None:
        return None
    if isinstance(value, Enum):
        return str(value.value)
    return str(value)


def normalize_token(value: Any) -> str:
    """Lowercase, trimmed token used for status/channel/tier comparisons."""
    return (as_str(value) or "").strip().lower()


def canonical_tier(value: Any) -> str:
    """Normalise ``High``/``HIGH``/``RiskTier.HIGH`` to the display value."""
    token = normalize_token(value)
    return {"high": "High", "medium": "Medium", "low": "Low"}.get(
        token, as_str(value) or "Low"
    )


def tier_requires_case(tier: Any, fired_rules: Sequence[Any] | None = None) -> bool:
    """Agentic worker trigger rule: HIGH/MEDIUM tier or fired warning rules."""
    return normalize_token(tier) in {"high", "medium"} or bool(fired_rules)


def parse_date(value: Any) -> date | None:
    """Parse ``date``/``datetime``/ISO string/``YYYY-MM-DD`` robustly."""
    if value is None:
        return None
    if isinstance(value, datetime):
        return value.date()
    if isinstance(value, date):
        return value
    if isinstance(value, str):
        text = value.strip()
        if not text:
            return None
        try:
            return date.fromisoformat(text[:10])
        except ValueError:
            parsed = datetime.fromisoformat(text.replace("Z", "+00:00"))
            return parsed.date()
    if hasattr(value, "date") and callable(getattr(value, "date")):
        with suppress(Exception):
            parsed = value.date()  # pandas.Timestamp
            if isinstance(parsed, datetime):
                return parsed.date()
            if isinstance(parsed, date):
                return parsed
    raise ValueError(f"cannot parse date from {value!r}")


def jsonable(value: Any) -> Any:
    """Recursively convert domain objects into JSON-safe primitives."""
    if value is None or isinstance(value, (str, bool, int)):
        return value
    if isinstance(value, float):
        return value if math.isfinite(value) else None
    if isinstance(value, Enum):
        return jsonable(value.value)
    if isinstance(value, Decimal):
        return jsonable(float(value))
    if isinstance(value, (datetime, date)):
        return value.isoformat()
    if isinstance(value, Mapping):
        return {str(k): jsonable(v) for k, v in value.items()}
    if isinstance(value, (list, tuple, set, frozenset)):
        return [jsonable(v) for v in value]
    if hasattr(value, "model_dump"):
        return jsonable(value.model_dump())
    if hasattr(value, "item"):  # numpy scalars
        with suppress(Exception):
            return jsonable(value.item())
    if hasattr(value, "isoformat"):
        with suppress(Exception):
            return value.isoformat()
    return str(value)


def json_dumps(value: Any) -> str:
    return json.dumps(jsonable(value), ensure_ascii=False, separators=(",", ":"))


def to_mapping(value: Any) -> dict[str, Any]:
    """Best-effort mapping view over dicts, Pydantic models and objects."""
    if value is None:
        return {}
    if isinstance(value, Mapping):
        return dict(value)
    if hasattr(value, "model_dump"):
        with suppress(Exception):
            dumped = value.model_dump()
            if isinstance(dumped, Mapping):
                return dict(dumped)
    if hasattr(value, "dict"):
        with suppress(Exception):
            dumped = value.dict()  # type: ignore[attr-defined]
            if isinstance(dumped, Mapping):
                return dict(dumped)
    if hasattr(value, "__dict__"):
        return {
            key: val
            for key, val in vars(value).items()
            if not key.startswith("_")
        }
    return {"value": value}


def pick(mapping: Mapping[str, Any], *names: str, default: Any = None) -> Any:
    """First non-``None`` value among ``names``."""
    for name in names:
        if name in mapping and mapping[name] is not None:
            return mapping[name]
    return default


def coerce_int(value: Any, default: int = 0) -> int:
    try:
        return int(value)
    except (TypeError, ValueError):
        return default


def coerce_float(value: Any, default: float | None = None) -> float | None:
    try:
        number = float(value)
    except (TypeError, ValueError):
        return default
    return number if math.isfinite(number) else default


async def await_maybe(value: Any) -> Any:
    """Await ``value`` when it is awaitable, otherwise return it unchanged."""
    if inspect.isawaitable(value):
        return await value
    return value


async def call_maybe_async(
    fn: Callable[..., Any],
    /,
    *args: Any,
    offload: bool = True,
    **kwargs: Any,
) -> Any:
    """Invoke a sync or async dependency without blocking the event loop.

    Synchronous callables (LightGBM scorer, cassandra-driver methods, ...) are
    executed in a worker thread via :func:`asyncio.to_thread`; coroutine
    functions are awaited directly. Callables that return an awaitable are
    awaited as well.
    """
    if inspect.iscoroutinefunction(fn):
        return await fn(*args, **kwargs)
    if offload:
        result = await asyncio.to_thread(fn, *args, **kwargs)
    else:
        result = fn(*args, **kwargs)
    return await await_maybe(result)


def call_with_supported_kwargs(
    fn: Callable[..., Any], /, *args: Any, **kwargs: Any
) -> Any:
    """Call ``fn`` filtering ``kwargs`` down to its accepted parameter names.

    Used by the production wiring to adapt to documented storage/agentic
    repository functions whose exact parameter names may differ slightly.
    Functions declaring ``**kwargs`` receive everything.
    """
    try:
        signature = inspect.signature(fn)
    except (TypeError, ValueError):
        return fn(*args, **kwargs)
    params = signature.parameters
    if any(p.kind is inspect.Parameter.VAR_KEYWORD for p in params.values()):
        return fn(*args, **kwargs)
    allowed = {
        name
        for name, param in params.items()
        if param.kind
        in (inspect.Parameter.POSITIONAL_OR_KEYWORD, inspect.Parameter.KEYWORD_ONLY)
    }
    filtered = {key: value for key, value in kwargs.items() if key in allowed}
    if not filtered and not args and kwargs:
        required = [
            p
            for p in params.values()
            if p.default is inspect.Parameter.empty
            and p.kind is inspect.Parameter.POSITIONAL_OR_KEYWORD
        ]
        if len(required) == 1:
            return fn(kwargs[next(iter(kwargs))])
    return fn(*args, **filtered)


# ---------------------------------------------------------------------------
# Correlation id + structured logging
# ---------------------------------------------------------------------------
def current_correlation_id() -> str | None:
    return _CORRELATION_ID.get()


def bind_correlation_id(correlation_id: str | None) -> Any:
    token = _CORRELATION_ID.set(correlation_id)
    with suppress(Exception):
        import structlog

        structlog.contextvars.bind_contextvars(correlation_id=correlation_id)
    return token


def release_correlation_id(token: Any) -> None:
    with suppress(Exception):
        _CORRELATION_ID.reset(token)
    with suppress(Exception):
        import structlog

        structlog.contextvars.unbind_contextvars("correlation_id")


_LOGGING_CONFIGURED = False


def _configure_structlog() -> None:
    global _LOGGING_CONFIGURED
    if _LOGGING_CONFIGURED:
        return
    import structlog

    use_json = normalize_token(os.getenv("LOG_FORMAT", "json")) != "console"
    renderer = (
        structlog.processors.JSONRenderer()
        if use_json
        else structlog.dev.ConsoleRenderer()
    )
    structlog.configure(
        processors=[
            structlog.contextvars.merge_contextvars,
            structlog.processors.add_log_level,
            structlog.processors.TimeStamper(fmt="iso", utc=True),
            structlog.processors.StackInfoRenderer(),
            structlog.processors.format_exc_info,
            renderer,
        ],
        wrapper_class=structlog.make_filtering_bound_logger(20),  # INFO
        logger_factory=structlog.PrintLoggerFactory(),
        cache_logger_on_first_use=True,
    )
    _LOGGING_CONFIGURED = True


class _StdlibLoggerAdapter:
    """Fallback with the same ``log.info(event, **fields)`` surface."""

    def __init__(self, name: str) -> None:
        import logging

        self._logger = logging.getLogger(name)

    def _log(self, level: int, event: str, **fields: Any) -> None:
        if fields:
            self._logger.log(level, "%s %s", event, json_dumps(fields))
        else:
            self._logger.log(level, "%s", event)

    def debug(self, event: str, **fields: Any) -> None:
        self._log(10, event, **fields)

    def info(self, event: str, **fields: Any) -> None:
        self._log(20, event, **fields)

    def warning(self, event: str, **fields: Any) -> None:
        self._log(30, event, **fields)

    def error(self, event: str, **fields: Any) -> None:
        self._log(40, event, **fields)

    def exception(self, event: str, **fields: Any) -> None:
        self._log(40, event, **fields)


def get_logger(name: str = "early_signal.streaming") -> Any:
    """Prefer ``src.core.logging.get_logger``; fall back to local structlog."""
    with suppress(Exception):
        from src.core.logging import get_logger as core_get_logger

        return core_get_logger(name)
    try:
        import structlog

        _configure_structlog()
        return structlog.get_logger(name)
    except Exception:  # pragma: no cover - structlog is a declared dependency
        return _StdlibLoggerAdapter(name)


# ---------------------------------------------------------------------------
# Prometheus metrics (src.core.metrics when available, else local/no-op)
# ---------------------------------------------------------------------------
class _NoopMetrics:
    def inc(self, name: str, labels: Mapping[str, Any] | None = None, amount: float = 1) -> None:
        return None

    def observe(
        self, name: str, value: float, labels: Mapping[str, Any] | None = None
    ) -> None:
        return None

    def render(self) -> str:
        return ""


class _CoreMetricsAdapter:
    """Routes streaming metrics to the canonical ``src.core.metrics`` helpers."""

    def __init__(self, module: Any) -> None:
        self._module = module
        self._fallback = _PrometheusMetrics()

    def inc(self, name: str, labels: Mapping[str, Any] | None = None, amount: float = 1) -> None:
        labels = dict(labels or {})
        module = self._module
        try:
            if name == "hoh_kafka_messages_total" and hasattr(module, "record_kafka_consumed"):
                module.record_kafka_consumed(
                    topic=labels.get("topic", "unknown"),
                    status=labels.get("status", "ok"),
                )
                return
            if name == "hoh_kafka_dlq_total" and hasattr(module, "record_dlq_event"):
                module.record_dlq_event(
                    source_topic=labels.get("topic", "unknown"),
                    error_type=labels.get("error_type", "unknown"),
                )
                return
            if name == "hoh_kafka_handler_failures_total" and hasattr(module, "record_retry"):
                module.record_retry(
                    topic=labels.get("topic", "unknown"),
                    attempt=int(labels.get("attempt", 0)),
                )
                return
            if name == "hoh_scoring_events_total" and hasattr(module, "record_scoring_job"):
                module.record_scoring_job(
                    status=labels.get("outcome", "scored"),
                    risk_tier=labels.get("risk_tier", "Low"),
                )
                return
            if name == "hoh_dispatch_total" and hasattr(
                module, "record_intervention_transition"
            ):
                status = {
                    "executed": "EXECUTED",
                    "failed": "FAILED",
                }.get(labels.get("outcome", ""), labels.get("outcome", "skipped"))
                module.record_intervention_transition(
                    status=status.upper(), channel=labels.get("channel", "none")
                )
                return
        except Exception:
            pass
        self._fallback.inc(name, labels, amount)

    def observe(
        self, name: str, value: float, labels: Mapping[str, Any] | None = None
    ) -> None:
        labels = dict(labels or {})
        if name == "hoh_scoring_duration_seconds" and hasattr(
            self._module, "observe_scoring_duration"
        ):
            with suppress(Exception):
                self._module.observe_scoring_duration(value)
                return
        self._fallback.observe(name, value, labels)

    def render(self) -> str:
        if hasattr(self._module, "metrics_payload"):
            with suppress(Exception):
                payload = self._module.metrics_payload()
                return payload.decode("utf-8", "replace") if isinstance(payload, bytes) else str(payload)
        return self._fallback.render()


class _PrometheusMetrics:
    """Local Prometheus collectors used when ``src.core.metrics`` is absent."""

    def __init__(self) -> None:
        self._collectors: dict[tuple[str, str], Any] = {}

    def _collector(self, name: str, kind: str, labels: Mapping[str, Any] | None) -> Any:
        from prometheus_client import REGISTRY, Counter, Gauge, Histogram

        labelnames = tuple(sorted(labels or {}))
        key = (name, kind, labelnames)
        existing = self._collectors.get(key)
        if existing is not None:
            return existing
        factory = {"counter": Counter, "gauge": Gauge, "histogram": Histogram}[kind]
        try:
            collector = factory(name, name.replace("_", " "), list(labelnames))
        except ValueError:
            collector = REGISTRY._names_to_collectors.get(name)
            if collector is None:
                collector = _NoopMetrics()
        self._collectors[key] = collector
        return collector

    def inc(self, name: str, labels: Mapping[str, Any] | None = None, amount: float = 1) -> None:
        with suppress(Exception):
            collector = self._collector(name, "counter", labels)
            if isinstance(collector, _NoopMetrics):
                return
            if labels:
                collector.labels(**{k: str(v) for k, v in labels.items()}).inc(amount)
            else:
                collector.inc(amount)

    def observe(
        self, name: str, value: float, labels: Mapping[str, Any] | None = None
    ) -> None:
        with suppress(Exception):
            collector = self._collector(name, "histogram", labels)
            if isinstance(collector, _NoopMetrics):
                return
            if labels:
                collector.labels(**{k: str(v) for k, v in labels.items()}).observe(value)
            else:
                collector.observe(value)

    def render(self) -> str:
        with suppress(Exception):
            from prometheus_client import generate_latest

            return generate_latest().decode("utf-8", "replace")
        return ""


_METRICS: Any | None = None


def get_metrics() -> Any:
    """Return the process-wide metrics facade (cached)."""
    global _METRICS
    if _METRICS is not None:
        return _METRICS
    try:
        from src.core import metrics as core_metrics  # type: ignore

        if hasattr(core_metrics, "record_kafka_consumed") or hasattr(
            core_metrics, "metrics_payload"
        ):
            _METRICS = _CoreMetricsAdapter(core_metrics)
            return _METRICS
    except Exception:
        pass
    try:
        import prometheus_client  # noqa: F401

        _METRICS = _PrometheusMetrics()
    except Exception:
        _METRICS = _NoopMetrics()
    return _METRICS


# ---------------------------------------------------------------------------
# Domain event shims (only used until src.domain.events exists)
# ---------------------------------------------------------------------------
try:  # pragma: no cover - depends on sibling package
    from pydantic import BaseModel, ConfigDict, Field

    class _FallbackEvent(BaseModel):
        model_config = ConfigDict(extra="allow", populate_by_name=True)

    class TelemetryEvent(_FallbackEvent):
        event_id: str = Field(default_factory=new_id)
        correlation_id: str = Field(default_factory=new_id)
        ingested_at: datetime = Field(default_factory=utcnow)
        record: dict[str, Any] = Field(default_factory=dict)

    class RiskScoredEvent(_FallbackEvent):
        event_id: str = Field(default_factory=new_id)
        correlation_id: str = Field(default_factory=new_id)
        scored_at: datetime = Field(default_factory=utcnow)
        prediction_id: int | str | None = None
        customer_id: str
        observation_week: str | None = None
        week_idx: int = 0
        risk_score: float = 0.0
        risk_tier: str = "Low"
        lgb_prob: float | None = None
        gru_prob: float | None = None
        model_version: str = "unknown"
        top_factors: list[Any] = Field(default_factory=list)
        fired_rules: list[Any] = Field(default_factory=list)

    class InterventionEvent(_FallbackEvent):
        event_id: str = Field(default_factory=new_id)
        correlation_id: str = Field(default_factory=new_id)
        occurred_at: datetime = Field(default_factory=utcnow)
        intervention_id: int | str | None = None
        customer_id: str
        observation_week: str | None = None
        status: str = "PENDING_APPROVAL"
        channel: str = "none"
        method: str | None = None
        actor_id: str | None = None
        idempotency_key: str | None = None

    class DLQEnvelope(_FallbackEvent):
        event_id: str = Field(default_factory=new_id)
        correlation_id: str = Field(default_factory=new_id)
        failed_at: datetime = Field(default_factory=utcnow)
        source_topic: str = ""
        partition: int = 0
        offset: int = 0
        retry_count: int = 0
        error_type: str = "Exception"
        error_message: str = ""
        raw_payload: str = ""

    _FALLBACK_EVENTS = SimpleNamespace(
        TelemetryEvent=TelemetryEvent,
        RiskScoredEvent=RiskScoredEvent,
        InterventionEvent=InterventionEvent,
        DLQEnvelope=DLQEnvelope,
    )
except Exception:  # pragma: no cover - pydantic is a declared dependency
    _FALLBACK_EVENTS = SimpleNamespace()


def get_events_module() -> Any:
    """Return ``src.domain.events`` when complete, else the local shim."""
    try:
        from src.domain import events as domain_events  # type: ignore

        if all(hasattr(domain_events, name) for name in EVENT_NAMES):
            return domain_events
    except Exception:
        pass
    return _FALLBACK_EVENTS


def validate_event(model_name: str, payload: Any) -> Any:
    """Validate ``payload`` with the canonical model (identity when absent)."""
    model = getattr(get_events_module(), model_name, None)
    if model is None or payload is None or isinstance(payload, model):
        return payload
    if hasattr(model, "model_validate"):
        return model.model_validate(payload)
    return model(**payload)  # type: ignore[operator]


def build_event(model_name: str, fields: Mapping[str, Any]) -> Any:
    """Construct a canonical event using the single source of truth.

    When ``src.domain.events`` exists its model is authoritative and validation
    errors propagate (the worker runtime dead-letters contract violations
    instead of emitting malformed payloads). The local shim is only used while
    the domain package is absent.
    """
    model = getattr(get_events_module(), model_name, None)
    if model is not None:
        return model(**dict(fields))
    fallback = getattr(_FALLBACK_EVENTS, model_name, None)
    if fallback is not None:
        return fallback(**dict(fields))
    return dict(fields)


# ---------------------------------------------------------------------------
# Worker settings (env first, optional src.core.config overlay)
# ---------------------------------------------------------------------------
def _env(name: str, default: str | None = None) -> str | None:
    value = os.getenv(name)
    return value if value not in (None, "") else default


def _env_int(name: str, default: int) -> int:
    raw = _env(name)
    try:
        return int(raw) if raw is not None else default
    except ValueError:
        return default


def _env_float(name: str, default: float) -> float:
    raw = _env(name)
    try:
        return float(raw) if raw is not None else default
    except ValueError:
        return default


@dataclass(frozen=True)
class StreamingSettings:
    """Runtime configuration for the Kafka worker tier."""

    kafka_bootstrap_servers: str = "localhost:9093"
    telemetry_topic: str = TOPIC_TELEMETRY
    risk_scored_topic: str = TOPIC_RISK_SCORED
    interventions_topic: str = TOPIC_INTERVENTIONS
    dlq_topic: str = TOPIC_DLQ
    sse_channel: str = CHANNEL_SSE_LIVE
    redis_url: str = "redis://localhost:6379/0"
    scoring_group_id: str = "scoring-worker"
    agent_group_id: str = "agent-worker"
    dispatch_group_id: str = "dispatch-worker"
    retry_attempts: int = 3
    retry_base_delay: float = 0.5
    retry_max_delay: float = 5.0
    poll_timeout_ms: int = 1000
    max_poll_records: int = 200
    producer_linger_ms: int = 10
    scoring_health_port: int = 9101
    agent_health_port: int = 9102
    dispatch_health_port: int = 9103
    schema_version: str = SCHEMA_VERSION

    @classmethod
    def from_env(cls) -> "StreamingSettings":
        bootstrap = _env("KAFKA_BOOTSTRAP_SERVERS")
        redis_url = _env("REDIS_URL")
        if bootstrap is None or redis_url is None:
            with suppress(Exception):
                from src.core.config import settings as core_settings  # type: ignore

                if bootstrap is None:
                    bootstrap = getattr(core_settings, "kafka_bootstrap_servers", None)
                if redis_url is None:
                    redis_url = getattr(core_settings, "redis_url", None)
        values: dict[str, Any] = {
            "kafka_bootstrap_servers": bootstrap or cls.kafka_bootstrap_servers,
            "telemetry_topic": _env("KAFKA_TELEMETRY_TOPIC", cls.telemetry_topic),
            "risk_scored_topic": _env("KAFKA_RISK_SCORED_TOPIC", cls.risk_scored_topic),
            "interventions_topic": _env(
                "KAFKA_INTERVENTIONS_TOPIC", cls.interventions_topic
            ),
            "dlq_topic": _env("KAFKA_DLQ_TOPIC", cls.dlq_topic),
            "sse_channel": _env("SSE_CHANNEL", cls.sse_channel),
            "redis_url": redis_url or cls.redis_url,
            "scoring_group_id": _env("KAFKA_SCORING_GROUP_ID", cls.scoring_group_id),
            "agent_group_id": _env("KAFKA_AGENT_GROUP_ID", cls.agent_group_id),
            "dispatch_group_id": _env(
                "KAFKA_DISPATCH_GROUP_ID", cls.dispatch_group_id
            ),
            "retry_attempts": _env_int("KAFKA_RETRY_ATTEMPTS", cls.retry_attempts),
            "retry_base_delay": _env_float(
                "KAFKA_RETRY_BASE_DELAY", cls.retry_base_delay
            ),
            "retry_max_delay": _env_float("KAFKA_RETRY_MAX_DELAY", cls.retry_max_delay),
            "poll_timeout_ms": _env_int("KAFKA_POLL_TIMEOUT_MS", cls.poll_timeout_ms),
            "max_poll_records": _env_int(
                "KAFKA_MAX_POLL_RECORDS", cls.max_poll_records
            ),
            "producer_linger_ms": _env_int(
                "KAFKA_PRODUCER_LINGER_MS", cls.producer_linger_ms
            ),
            "scoring_health_port": _env_int(
                "SCORING_WORKER_HEALTH_PORT",
                _env_int("SCORING_WORKER_METRICS_PORT", cls.scoring_health_port),
            ),
            "agent_health_port": _env_int(
                "AGENT_WORKER_HEALTH_PORT",
                _env_int("AGENT_WORKER_METRICS_PORT", cls.agent_health_port),
            ),
            "dispatch_health_port": _env_int(
                "DISPATCH_WORKER_HEALTH_PORT",
                _env_int("DISPATCH_WORKER_METRICS_PORT", cls.dispatch_health_port),
            ),
            "schema_version": _env("KAFKA_SCHEMA_VERSION", cls.schema_version),
        }
        return cls(**values)

    def with_overrides(self, **overrides: Any) -> "StreamingSettings":
        unknown = set(overrides) - {f.name for f in fields(self)}
        if unknown:
            raise TypeError(f"unknown settings fields: {sorted(unknown)}")
        return StreamingSettings(**{**self.__dict__, **overrides})


def get_settings() -> StreamingSettings:
    return StreamingSettings.from_env()
