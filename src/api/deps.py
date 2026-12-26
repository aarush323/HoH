"""Dependency injection for the API tier.

Everything the routes touch (repos, Cassandra store, EWS scorer, Kafka producer,
LangGraph graph, Redis, replay controller, txn intelligence, voice sessions) is
resolved here from, in order:

1. ``app.state.<name>``           — explicit instance (tests / custom wiring)
2. ``app.state.<name>_factory``   — zero-arg factory, result cached on state
3. an API-side adapter over the storage tier (see :mod:`.adapters`)
4. the sibling worker module      — lazy import, cached on state
5. ``503 Service Unavailable``    — never a fake success

Because every collaborator is a DI seam, integration tests can replace one
without a database, and a partially-deployed stack degrades endpoint by endpoint
instead of failing to boot.
"""

from __future__ import annotations

import importlib
from typing import Any, Callable

from fastapi import Request

from ..core.config import Settings, get_settings
from .adapters import build_default
from .errors import ServiceUnavailable

__all__ = [
    "MODULE_PROVIDERS",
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

# name -> (module path, attribute candidates) for collaborators that are not
# Postgres-backed adapters.
MODULE_PROVIDERS: dict[str, tuple[str, tuple[str, ...]]] = {
    "cassandra": (
        "src.storage.cassandra.store",
        ("get_cassandra_store", "get_store", "get_session", "cassandra_store", "CassandraStore"),
    ),
    "scorer": (
        "src.ml.service",
        ("get_scorer", "get_service", "scorer_service", "scorer", "ScorerService"),
    ),
    "redis_client": (
        "src.storage.redis.client",
        ("get_redis", "get_instance", "RedisClient"),
    ),
}

_FACTORY_ATTRS = {
    "get_cassandra_store",
    "get_store",
    "get_session",
    "get_scorer",
    "get_service",
    "get_client",
    "get_redis",
}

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


def _import_module(module_path: str) -> Any | None:
    try:
        return importlib.import_module(module_path)
    except ImportError:
        return None


def _build_from_module(name: str) -> Any:
    module_path, attrs = MODULE_PROVIDERS[name]
    module = _import_module(module_path)
    if module is None:
        raise ServiceUnavailable(
            f"{_hint(name)} is not available",
            detail={"provider": name, "expected_module": module_path},
        )
    for attr in attrs:
        candidate = getattr(module, attr, None)
        if candidate is None:
            continue
        try:
            if attr in _FACTORY_ATTRS or isinstance(candidate, type):
                value = candidate()
            else:
                value = candidate
        except Exception as exc:  # construction failed (missing infra/config)
            raise ServiceUnavailable(
                f"{_hint(name)} is not initialised",
                detail={"provider": name, "expected_module": module_path, "error": repr(exc)},
            ) from exc
        if value is not None:
            return value
    raise ServiceUnavailable(
        f"{_hint(name)} is not available",
        detail={"provider": name, "expected_module": module_path},
    )


def _build_kafka_producer() -> Any:
    module = _import_module("src.streaming.kafka_base")
    if module is None:
        raise ServiceUnavailable(
            "Kafka producer is not available",
            detail={"expected_module": "src.streaming.kafka_base"},
        )
    for attr in ("get_producer", "producer_singleton", "get_kafka_producer"):
        candidate = getattr(module, attr, None)
        if callable(candidate):
            return candidate()
    producer_cls = getattr(module, "IdempotentProducer", None)
    if producer_cls is not None:
        try:
            return producer_cls()
        except Exception as exc:  # noqa: BLE001
            raise ServiceUnavailable(
                "Kafka producer is not initialised", detail={"error": repr(exc)}
            ) from exc
    raise ServiceUnavailable("Kafka producer is not available")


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
    if name in MODULE_PROVIDERS:
        return _build_from_module(name)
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
    module = _import_module("src.storage.redis.client")
    client = None
    if module is not None:
        for attr in ("get_redis", "get_client", "get_instance", "RedisClient"):
            candidate = getattr(module, attr, None)
            if callable(candidate):
                try:
                    client = candidate()
                    break
                except Exception:  # noqa: BLE001
                    client = None
    if client is None:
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
    module = _import_module("src.voice.session")
    if module is None:
        return None
    return getattr(module, "VoiceSession", None)
