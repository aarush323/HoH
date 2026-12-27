"""Early Signal FastAPI application (LLD §8).

Boot contract: every external collaborator is initialised in one ``lifespan``
with a bounded timeout and per-service isolation.  A missing Cassandra node must
not stop ``/api/health``; a missing EWS bundle must not stop the approval queue.
Endpoints that need an unavailable collaborator return ``503`` — never fake data.

Testability: ``create_app(state={...})`` pre-populates ``app.state`` so
integration tests inject fakes with no Postgres/Cassandra/Kafka, and
``create_app(initialize_services=False)`` skips all connection attempts.
"""

from __future__ import annotations

import asyncio
import time
from contextlib import asynccontextmanager
from pathlib import Path
from typing import Any, Awaitable, Callable

from fastapi import FastAPI, Request
from fastapi.middleware.cors import CORSMiddleware
from fastapi.responses import JSONResponse

from ..core.config import Settings, get_settings
from ..core.logging import (
    bind_correlation_id_token,
    configure_logging,
    ensure_correlation_id,
    get_logger,
    reset_correlation_id,
)
from ..core.metrics import (
    observe_api_request,
    record_api_error,
    record_api_request,
)
from ..core.utils import call_maybe_async
from .deps import build_collaborator
from .errors import (
    ServiceUnavailable,
    install_exception_handlers,
    unhandled_error_response,
)
from .rate_limit import RateLimiter, build_rate_limit_middleware
from .routes import API_ROUTERS, WS_ROUTERS

__all__ = ["app", "create_app"]

_log = get_logger("src.api.main")


# ---------------------------------------------------------------------------
# Service bootstrap
# ---------------------------------------------------------------------------

# collaborator name -> app.state key
_SERVICES: dict[str, str] = {
    "postgres": "postgres_engine",
    "cassandra": "cassandra",
    "redis_client": "redis_client",
    "kafka_producer": "kafka_producer",
    "ews_bundle": "scorer",
    "langgraph": "graph",
}

# Lifecycle key -> the readiness name promised by LLD §8 (PG, Cassandra, Redis,
# Kafka, EWS bundle).
_PUBLIC_NAMES: dict[str, str] = {
    "postgres": "postgres",
    "cassandra": "cassandra",
    "redis_client": "redis",
    "kafka_producer": "kafka",
    "ews_bundle": "ews_bundle",
    "langgraph": "langgraph",
}


async def _init_postgres(_settings: Settings) -> Any:
    try:
        from ..storage.postgres.engine import get_async_engine
    except ImportError as exc:
        raise ServiceUnavailable(
            "Postgres engine module is not available", detail={"error": repr(exc)}
        ) from exc
    try:
        return get_async_engine()
    except Exception as exc:  # noqa: BLE001 - bootstrap failure degrades startup
        raise ServiceUnavailable(
            "Postgres engine bootstrap failed", detail={"error": repr(exc)}
        ) from exc


async def _init_cassandra(_settings: Settings) -> Any:
    return build_collaborator("cassandra")


async def _init_redis(_settings: Settings) -> Any:
    return build_collaborator("redis_client")


async def _init_graph(_settings: Settings) -> Any:
    return build_collaborator("graph")


async def _init_ews(settings: Settings) -> dict[str, Any]:
    """Verify the EWS bundle exists and matches its integrity manifest.

    Loading LightGBM/Torch inside the boot window would add seconds to every
    container start and risks tripping the startup timeout; the first
    ``what-if``/score request loads it once and maps failures to 503.
    """

    from ..ml.artifacts import ArtifactIntegrityError, verify_artifacts

    artifact_dir = Path(settings.ews_artifact_dir)
    if not artifact_dir.is_absolute():
        artifact_dir = Path.cwd() / artifact_dir
    artifacts = (
        settings.ews_bundle_file,
        settings.ews_lgb_file,
        settings.ews_seq_file,
    )
    try:
        manifest = verify_artifacts(
            artifact_dir,
            required=artifacts,
            require_manifest=bool(settings.ews_require_artifact_manifest),
        )
    except ArtifactIntegrityError as exc:
        raise ServiceUnavailable(
            "EWS artifact integrity check failed",
            detail={"artifact_dir": str(artifact_dir), "error": str(exc)},
        ) from exc
    return {
        "ok": True,
        "detail": "artifacts verified; bundle loads on first score",
        "artifact_dir": str(artifact_dir),
        "version": settings.ews_model_version,
        "artifact_digest": (manifest or {}).get("digest"),
        "manifest_verified": manifest is not None,
    }


async def _init_kafka(_settings: Settings) -> Any:
    producer = build_collaborator("kafka_producer")
    await producer.start()
    return producer


_INITIALISERS: dict[str, Callable[[Settings], Awaitable[Any]]] = {
    "postgres": _init_postgres,
    "cassandra": _init_cassandra,
    "redis_client": _init_redis,
    "kafka_producer": _init_kafka,
    "ews_bundle": _init_ews,
    "langgraph": _init_graph,
}


def _register_checks(app: FastAPI) -> None:
    """Register deep readiness probes for whichever services booted."""

    checks: dict[str, Callable[[], Any]] = getattr(app.state, "readiness_checks", {}) or {}
    app.state.readiness_checks = checks

    try:
        from ..storage.postgres.engine import ping_sync
    except ImportError:
        ping_sync = None
    if ping_sync is not None:
        async def _pg() -> Any:
            ok = await asyncio.to_thread(ping_sync)
            return {"ok": bool(ok), "detail": "SELECT 1 ok" if ok else "SELECT 1 failed"}

        checks["postgres"] = _pg

    cassandra = getattr(app.state, "cassandra", None)
    if cassandra is not None:
        async def _cas() -> Any:
            ok = await asyncio.to_thread(cassandra.ping)
            return {"ok": bool(ok), "detail": "system.local ok" if ok else "unreachable"}

        checks["cassandra"] = _cas

    redis_client = getattr(app.state, "redis_client", None)
    if redis_client is not None:
        checks["redis"] = redis_client.ping

    def _kafka() -> Any:
        producer = getattr(app.state, "kafka_producer", None)
        if producer is None:
            try:
                from ..streaming.kafka_base import get_producer

                producer = get_producer()
            except Exception as exc:  # noqa: BLE001 - probe must never raise
                return {
                    "ok": False,
                    "detail": f"producer unavailable: {exc.__class__.__name__}",
                }
        started = bool(getattr(producer, "started", False))
        return {
            "ok": started,
            "detail": "producer started" if started else "producer not started",
        }

    checks["kafka"] = _kafka

    scorer = getattr(app.state, "scorer", None)
    if scorer is not None:
        def _ews() -> Any:
            version = scorer.model_version
            entry: dict[str, Any] = {"ok": True, "detail": "bundle loaded"}
            if version:
                entry["version"] = str(version)
            digest = getattr(scorer, "artifact_digest", "")
            if digest:
                entry["artifact_digest"] = digest
            return entry

        checks["ews_bundle"] = _ews

    graph = getattr(app.state, "graph", None)
    if graph is not None:
        checks["langgraph"] = graph.ready


async def _startup(app: FastAPI) -> None:
    settings = app.state.settings
    timeout = settings.startup_timeout_seconds
    status: dict[str, Any] = {}
    app.state.service_status = status

    async def _boot(name: str) -> None:
        initialiser = _INITIALISERS[name]
        public = _PUBLIC_NAMES[name]
        try:
            value = await asyncio.wait_for(initialiser(settings), timeout=timeout)
        except ServiceUnavailable as exc:
            status[public] = {"ok": False, "detail": exc.message}
            _log.warning("service_boot_failed", service=public, reason=exc.message)
            return
        except asyncio.TimeoutError:
            detail = f"initialisation timed out after {timeout}s"
            status[public] = {"ok": False, "detail": detail}
            _log.warning("service_boot_failed", service=public, reason=detail)
            return
        except Exception as exc:  # noqa: BLE001 - degraded, never fatal at boot
            status[public] = {"ok": False, "detail": f"{exc.__class__.__name__}: {exc}"}
            _log.warning(
                "service_boot_failed",
                service=public,
                reason=exc.__class__.__name__,
            )
            return
        if value is None:
            status[public] = {"ok": False, "detail": "initialiser returned None"}
            _log.warning(
                "service_boot_failed", service=public, reason="initialiser returned None"
            )
            return
        if name == "ews_bundle":
            # The EWS initialiser reports status; the scorer itself is built
            # lazily by the routes (see deps.get_scorer).
            status[public] = value if isinstance(value, dict) else {"ok": True, "detail": "initialised"}
            return
        if name == "langgraph":
            app.state.graph = value
        else:
            setattr(app.state, _SERVICES[name], value)
        status[public] = {"ok": True, "detail": "initialised"}

    await asyncio.gather(*(_boot(name) for name in _SERVICES))

    _register_checks(app)

    # SSE hub: Redis Pub/Sub when available, heartbeat-only otherwise.
    try:
        from .sse import SSEHub

        hub = SSEHub(
            redis_client=getattr(app.state, "redis_client", None),
            channel=settings.redis_sse_channel,
            heartbeat_seconds=settings.sse_keepalive_seconds,
            max_clients=settings.sse_max_clients,
        )
        await hub.start()
        app.state.sse_hub = hub
    except Exception as exc:  # noqa: BLE001
        status["sse"] = {"ok": False, "detail": f"{exc.__class__.__name__}: {exc}"}
        _log.warning(
            "sse_hub_start_failed", reason=exc.__class__.__name__
        )

    healthy = [name for name, entry in status.items() if entry.get("ok")]
    _log.info(
        "api_startup_complete",
        healthy=healthy,
        degraded=[name for name in status if name not in healthy],
    )


async def _shutdown(app: FastAPI) -> None:
    closers: list[tuple[str, Callable[[], Any]]] = []

    hub = getattr(app.state, "sse_hub", None)
    if hub is not None:
        closers.append(("sse", hub.stop))

    controller = getattr(app.state, "replay_controller", None)
    if controller is not None:
        closers.append(("replay", controller.shutdown))

    producer = getattr(app.state, "kafka_producer", None)
    if producer is not None:
        closers.append(("kafka_producer", producer.stop))

    redis_client = getattr(app.state, "redis_client", None)
    if redis_client is not None:
        closers.append(("redis_client", redis_client.close))

    graph = getattr(app.state, "graph", None)
    if graph is not None:
        closers.append(("langgraph", graph.aclose))

    cassandra = getattr(app.state, "cassandra", None)
    if cassandra is not None:
        closers.append(("cassandra", cassandra.close))

    try:
        from ..storage.postgres.engine import dispose_all
    except ImportError:
        dispose_all = None
    if dispose_all is not None:
        closers.append(("postgres", dispose_all))

    for name, closer in closers:
        try:
            await asyncio.wait_for(call_maybe_async(closer), timeout=5.0)
        except Exception as exc:  # noqa: BLE001 - shutdown is best effort
            _log.warning("api_shutdown_error", service=name, error=repr(exc))

    app.state.service_status = {}


# ---------------------------------------------------------------------------
# Middleware
# ---------------------------------------------------------------------------


async def _correlation_middleware(
    request: Request, call_next: Callable[[Request], Awaitable[Any]]
) -> Any:
    incoming = request.headers.get("x-correlation-id") or request.headers.get("x-request-id")
    correlation_id = ensure_correlation_id(incoming)
    _, correlation_token = bind_correlation_id_token(correlation_id)
    request.state.correlation_id = correlation_id

    started = time.perf_counter()
    is_metrics = request.url.path.startswith("/metrics")
    try:
        try:
            response = await call_next(request)
        except Exception as exc:  # noqa: BLE001 - envelope + log with context bound
            response = unhandled_error_response(request, exc)
    finally:
        reset_correlation_id(correlation_token)

    route = request.scope.get("route")
    template = getattr(route, "path", None) or "unmatched"
    response.headers["X-Correlation-ID"] = correlation_id
    if not is_metrics:
        observe_api_request(
            time.perf_counter() - started,
            method=request.method,
            path=template,
        )
        record_api_request(
            method=request.method,
            path=template,
            status=response.status_code,
        )
        if response.status_code >= 400:
            record_api_error(status=response.status_code)

    return response


# ---------------------------------------------------------------------------
# App factory
# ---------------------------------------------------------------------------


def create_app(
    settings: Settings | None = None,
    *,
    initialize_services: bool = True,
    state: dict[str, Any] | None = None,
) -> FastAPI:
    """Build the FastAPI application.

    ``state`` injects collaborators (``{"interventions_repo": fake}``) before the
    first request; ``initialize_services=False`` disables all external
    connection attempts.
    """

    app_settings = settings or get_settings()
    configure_logging(
        level=app_settings.log_level,
        json_logs=app_settings.log_json,
        service_name=app_settings.service_name,
    )

    @asynccontextmanager
    async def lifespan(application: FastAPI) -> Any:
        if initialize_services:
            await _startup(application)
        try:
            yield
        finally:
            if initialize_services:
                await _shutdown(application)

    app = FastAPI(
        title=app_settings.app_name,
        version=app_settings.app_version,
        description="Pre-Delinquency Early Warning & Agentic Intervention API",
        lifespan=lifespan,
        docs_url="/api/docs" if app_settings.docs_enabled else None,
        redoc_url=None,
        openapi_url="/api/openapi.json",
    )

    app.state.settings = app_settings
    app.state.service_status = {}
    app.state.readiness_checks = {}
    for key, value in (state or {}).items():
        setattr(app.state, key, value)

    origins = app_settings.cors_origins
    allow_all = "*" in origins
    # Starlette wraps in reverse registration order: the last registered
    # middleware is outermost. Desired order: correlation -> CORS -> rate limit.
    app.middleware("http")(build_rate_limit_middleware(RateLimiter(app_settings)))
    app.add_middleware(
        CORSMiddleware,
        allow_origins=["*"] if allow_all else origins,
        allow_credentials=not allow_all,
        allow_methods=["GET", "POST", "PUT", "PATCH", "DELETE", "OPTIONS"],
        allow_headers=["Authorization", "Content-Type", "X-Correlation-ID", "X-Request-ID"],
        expose_headers=[
            "X-Correlation-ID",
            "X-RateLimit-Limit",
            "X-RateLimit-Remaining",
            "X-RateLimit-Reset",
            "Retry-After",
        ],
        max_age=600,
    )

    app.middleware("http")(_correlation_middleware)
    install_exception_handlers(app)

    for router in API_ROUTERS:
        app.include_router(router)
    for ws_router in WS_ROUTERS:
        app.include_router(ws_router)

    @app.get("/", include_in_schema=False)
    async def _index() -> JSONResponse:
        return JSONResponse(
            {
                "service": app_settings.app_name,
                "version": app_settings.app_version,
                "docs": "/api/docs",
                "health": "/api/health",
                "demo_mode": app_settings.demo_mode,
            }
        )

    return app


app = create_app()
