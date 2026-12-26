"""Dependency injection for the API tier.

Every collaborator the routes touch (repos, Cassandra store, EWS scorer, Kafka
producer, LangGraph workflow, Redis, replay controller, txn intelligence, voice
sessions) is resolved here from, in order:

1. ``app.state.<name>``           — explicit instance (tests / custom wiring)
2. ``app.state.<name>_factory``   — zero-arg factory, result cached on state
3. an API-side adapter over the storage tier (see :mod:`.adapters`)
4. the canonical sibling provider — explicit lazy import, cached on state
5. ``503 Service Unavailable``    — never a fake success

Because every collaborator is a DI seam, integration tests can replace one
without a database, and a partially-deployed stack degrades endpoint by endpoint
instead of failing to boot.
"""

from __future__ import annotations

from typing import Any, Callable

from fastapi import Request

from ..core.config import Settings, get_settings
from .adapters import build_default
from .errors import ServiceUnavailable

__all__ = [
    "build_collaborator",
    "get_app_settings",
    "get_audit_repo",
    "get_cassandra",
    "get_customers_repo",
    "get_dashboard_repo",
    "get_graph",
    "get_interventions_repo",
    "get_kafka_producer",
    "get_predictions_repo",
    "get_redis_client",
    "get_replay_controller",
    "get_scorer",
    "get_sse_hub",
    "get_txn_intelligence",
    "get_users_repo",
    "get_users_repo_optional",
    "get_voice_repo",
    "get_voice_session_factory",
    "resolve",
]

_HINTS: dict[str, str] = {
    "users_repo": "users repository",
    "customers_repo": "customers repository",
    "predictions_repo": "predictions repository",
    "interventions_repo": "interventions repository",
    "voice_repo": "voice sessions repository",
    "dashboard_repo": "dashboard repository",
    "audit_repo": "audit repository",
    "cassandra": "Cassandra feature store",
    "redis_client": "Redis client",
    "scorer": "EWS scorer bundle",
    "graph": "LangGraph case workflow",
    "kafka_producer": "Kafka producer",
    "txn_intelligence": "transaction intelligence service",
}


def get_app_settings(request: Request) -> Settings:
    """Settings bound to the running app (falls back to process settings)."""

    settings = getattr(request.app.state, "settings", None)
    return settings if isinstance(settings, Settings) else get_settings()


def _hint(name: str) -> str:
    return _HINTS.get(name, name)


def _build_cassandra() -> Any:
    try:
        from ..storage.cassandra.store import get_cassandra_store
    except ImportError as exc:
        raise ServiceUnavailable(
            "Cassandra feature store is not available",
            detail={"provider": "cassandra", "error": repr(exc)},
        ) from exc
    try:
        return get_cassandra_store()
    except Exception as exc:  # noqa: BLE001 - construction failed (missing config)
        raise ServiceUnavailable(
            "Cassandra feature store is not initialised",
            detail={"provider": "cassandra", "error": repr(exc)},
        ) from exc


def _build_scorer() -> Any:
    try:
        from ..ml.service import ScorerService
    except ImportError as exc:
        raise ServiceUnavailable(
            "EWS scorer bundle is not available",
            detail={"provider": "scorer", "error": repr(exc)},
        ) from exc
    try:
        return ScorerService()
    except Exception as exc:  # noqa: BLE001 - missing/corrupt bundle
        raise ServiceUnavailable(
            "EWS scorer bundle is not initialised",
            detail={"provider": "scorer", "error": repr(exc)},
        ) from exc


def _build_redis() -> Any:
    try:
        from ..storage.redis.client import get_redis
    except ImportError as exc:
        raise ServiceUnavailable(
            "Redis client is not available",
            detail={"provider": "redis_client", "error": repr(exc)},
        ) from exc
    try:
        return get_redis()
    except Exception as exc:  # noqa: BLE001 - client construction failed
        raise ServiceUnavailable(
            "Redis client is not initialised",
            detail={"provider": "redis_client", "error": repr(exc)},
        ) from exc


def _build_kafka_producer() -> Any:
    try:
        from ..streaming.kafka_base import get_producer
    except ImportError as exc:
        raise ServiceUnavailable(
            "Kafka producer is not available",
            detail={"provider": "kafka_producer", "error": repr(exc)},
        ) from exc
    try:
        return get_producer()
    except Exception as exc:  # noqa: BLE001 - producer construction failed
        raise ServiceUnavailable(
            "Kafka producer is not initialised",
            detail={"provider": "kafka_producer", "error": repr(exc)},
        ) from exc


def build_collaborator(name: str) -> Any:
    """Construct the default collaborator for ``name`` (no request state)."""

    adapter = build_default(name)
    if adapter is not None:
        return adapter
    if name == "kafka_producer":
        return _build_kafka_producer()
    if name == "txn_intelligence":
        from .adapters import TxnIntelligenceAdapter

        return TxnIntelligenceAdapter()
    if name == "graph":
        from .adapters import GraphAdapter

        return GraphAdapter()
    if name == "cassandra":
        return _build_cassandra()
    if name == "scorer":
        return _build_scorer()
    if name == "redis_client":
        return _build_redis()
    raise ServiceUnavailable(f"{_hint(name)} is not available", detail={"provider": name})


def resolve(request: Request, name: str) -> Any:
    """Resolve a collaborator for ``request`` (see module docstring ordering)."""

    state = request.app.state
    existing = getattr(state, name, None)
    if existing is not None:
        return existing
    factory: Callable[[], Any] | None = getattr(state, f"{name}_factory", None)
    if factory is not None:
        value = factory()
        if value is None:
            raise ServiceUnavailable(f"{_hint(name)} is not initialised")
        setattr(state, name, value)
        return value
    value = build_collaborator(name)
    setattr(state, name, value)
    return value


# ---------------------------------------------------------------------------
# Thin, overridable FastAPI dependencies
# ---------------------------------------------------------------------------


def get_users_repo(request: Request) -> Any:
    return resolve(request, "users_repo")


def get_users_repo_optional(request: Request) -> Any | None:
    """Users repository, or ``None`` so dev-seed login always works."""

    try:
        return resolve(request, "users_repo")
    except ServiceUnavailable:
        return None


def get_customers_repo(request: Request) -> Any:
    return resolve(request, "customers_repo")


def get_predictions_repo(request: Request) -> Any:
    return resolve(request, "predictions_repo")


def get_interventions_repo(request: Request) -> Any:
    return resolve(request, "interventions_repo")


def get_voice_repo(request: Request) -> Any:
    return resolve(request, "voice_repo")


def get_dashboard_repo(request: Request) -> Any:
    return resolve(request, "dashboard_repo")


def get_audit_repo(request: Request) -> Any:
    return resolve(request, "audit_repo")


def get_cassandra(request: Request) -> Any:
    return resolve(request, "cassandra")


def get_scorer(request: Request) -> Any:
    return resolve(request, "scorer")


def get_graph(request: Request) -> Any:
    return resolve(request, "graph")


def get_kafka_producer(request: Request) -> Any:
    return resolve(request, "kafka_producer")


def get_txn_intelligence(request: Request) -> Any:
    return resolve(request, "txn_intelligence")


def get_redis_client(request: Request) -> Any:
    """Redis is optional: callers must tolerate ``None`` (SSE degrades)."""

    state = request.app.state
    if hasattr(state, "redis_client"):
        return getattr(state, "redis_client")
    if getattr(state, "redis_client_unavailable", False):
        return None
    try:
        client = _build_redis()
    except ServiceUnavailable:
        state.redis_client_unavailable = True
        state.redis_client = None
        return None
    state.redis_client = client
    return client


def get_sse_hub(request: Request) -> Any:
    from .sse import SSEHub

    state = request.app.state
    hub = getattr(state, "sse_hub", None)
    if hub is not None:
        return hub
    settings = get_app_settings(request)
    hub = SSEHub(
        redis_client=get_redis_client(request),
        channel=settings.redis_sse_channel,
        heartbeat_seconds=settings.sse_keepalive_seconds,
        max_clients=settings.sse_max_clients,
    )
    state.sse_hub = hub
    return hub


def get_replay_controller(request: Request) -> Any:
    from .replay import ReplayController

    state = request.app.state
    controller = getattr(state, "replay_controller", None)
    if controller is not None:
        return controller
    controller = ReplayController(get_app_settings(request))
    state.replay_controller = controller
    return controller


def get_voice_session_factory(request: Any) -> Callable[..., Any] | None:
    """Factory building an isolated ``VoiceSession`` for one WebSocket call."""

    factory = getattr(request.app.state, "voice_session_factory", None)
    if factory is not None:
        return factory
    try:
        from ..voice.session import VoiceSession
    except ImportError:
        return None
    return VoiceSession
