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
import inspect
import time
import uuid
from contextlib import asynccontextmanager
from pathlib import Path
from typing import Any, Awaitable, Callable

from fastapi import FastAPI, Request
from fastapi.middleware.cors import CORSMiddleware
from fastapi.responses import JSONResponse

from ._compat import (
    cors_origins,
    demo_mode,
    get_logger,
    get_settings,
    import_optional,
    is_awaitable,
    setting,
    set_correlation_id,
)
from .deps import build_collaborator
from .errors import ServiceUnavailable, install_exception_handlers
from .routes import API_ROUTERS, WS_ROUTERS

__all__ = ["app", "create_app"]

_log = get_logger("src.api.main")

from .metrics import (  # noqa: E402  (metrics module is dependency-free)
    API_ERRORS,
    API_LATENCY,
    API_REQUESTS,
    SSE_CLIENTS,
    inc,
    observe,
    set_gauge,
)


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


def _init_postgres() -> Any:
    module = import_optional("src.storage.postgres.engine")
    if module is None:
        raise ServiceUnavailable("src.storage.postgres.engine is not available")
    getter = getattr(module, "get_async_engine", None)
    if not callable(getter):
        raise ServiceUnavailable("Postgres engine bootstrap is missing")
    return getter()


EWS_ARTIFACTS: tuple[str, ...] = ("bundle.joblib", "lgb_model.txt", "seq_model.pt")


def _init_ews() -> dict[str, Any]:
    """Verify the EWS bundle exists (the tensors load lazily on first score).

    Loading LightGBM/Torch inside the boot window would add seconds to every
    container start and risks tripping the startup timeout; the first
    ``what-if``/score request loads it once and maps failures to 503.
    """

    settings = get_settings()
    artifact_dir = Path(str(setting(settings, "ews_artifact_dir", default="artifacts")))
    if not artifact_dir.is_absolute():
        artifact_dir = Path.cwd() / artifact_dir
    missing = [name for name in EWS_ARTIFACTS if not (artifact_dir / name).exists()]
    if missing:
        raise ServiceUnavailable(
            "EWS artifact bundle is missing",
            detail={"artifact_dir": str(artifact_dir), "missing": missing},
        )
    return {
        "ok": True,
        "detail": "artifacts present; bundle loads on first score",
        "artifact_dir": str(artifact_dir),
        "version": str(setting(settings, "ews_model_version", default="ews-v2.0.0")),
    }


async def _init_kafka() -> Any:
    producer = build_collaborator("kafka_producer")
    starter = getattr(producer, "start", None)
    if callable(starter):
        result = starter()
        if is_awaitable(result):
            await result
    return producer


_INITIALISERS: dict[str, Callable[[], Any]] = {
    "postgres": _init_postgres,
    "cassandra": lambda: build_collaborator("cassandra"),
    "redis_client": lambda: build_collaborator("redis_client"),
    "kafka_producer": _init_kafka,
    "ews_bundle": _init_ews,
    "langgraph": lambda: build_collaborator("graph"),
}


def _register_checks(app: FastAPI) -> None:
    """Register deep readiness probes for whichever services booted."""

    checks: dict[str, Callable[[], Any]] = getattr(app.state, "readiness_checks", {}) or {}
    app.state.readiness_checks = checks

    engine_module = import_optional("src.storage.postgres.engine")
    ping_sync = getattr(engine_module, "ping_sync", None)
    if callable(ping_sync):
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
    if redis_client is not None and hasattr(redis_client, "ping"):
        checks["redis"] = redis_client.ping

    producer = getattr(app.state, "kafka_producer", None)
    if producer is not None:
        def _kafka() -> Any:
            started = bool(getattr(producer, "_started", False))
            return {"ok": started, "detail": "producer started" if started else "producer not started"}

        checks["kafka"] = _kafka

    scorer = getattr(app.state, "scorer", None)
    if scorer is not None:
        def _ews() -> Any:
            version = getattr(scorer, "model_version", None) or getattr(scorer, "version", None)
            entry: dict[str, Any] = {"ok": True, "detail": "bundle loaded"}
            if version:
                entry["version"] = str(version)
            return entry

        checks["ews_bundle"] = _ews

    graph = getattr(app.state, "graph", None)
    if graph is not None:
        def _graph() -> Any:
            build = getattr(graph, "_workflow", None)
            if not callable(build):
                return {"ok": True, "detail": "graph injected"}
            try:
                build()
            except Exception as exc:  # noqa: BLE001 - not wired in this process
                return {"ok": False, "detail": str(exc)}
            return {"ok": True, "detail": "workflow compiled"}

        checks["langgraph"] = _graph


async def _startup(app: FastAPI) -> None:
    settings = app.state.settings
    timeout = float(setting(settings, "startup_timeout_seconds", default=5.0) or 5.0)
    status: dict[str, Any] = {}
    app.state.service_status = status

    async def _boot(name: str) -> None:
        initialiser = _INITIALISERS[name]
        public = _PUBLIC_NAMES[name]
        try:
            if inspect.iscoroutinefunction(initialiser):
                value = await asyncio.wait_for(initialiser(), timeout=timeout)
            else:
                value = await asyncio.wait_for(
                    asyncio.to_thread(initialiser), timeout=timeout
                )
        except ServiceUnavailable as exc:
            status[public] = {"ok": False, "detail": exc.message}
            return
        except asyncio.TimeoutError:
            status[public] = {"ok": False, "detail": f"initialisation timed out after {timeout}s"}
            return
        except Exception as exc:  # noqa: BLE001 - degraded, never fatal at boot
            status[public] = {"ok": False, "detail": f"{exc.__class__.__name__}: {exc}"}
            return
        if value is None:
            status[public] = {"ok": False, "detail": "initialiser returned None"}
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
            channel=str(setting(settings, "redis_sse_channel", default="sse:live") or "sse:live"),
            heartbeat_seconds=float(
                setting(settings, "sse_heartbeat_seconds", "sse_keepalive_seconds", default=15.0) or 15.0
            ),
            max_clients=int(setting(settings, "sse_max_clients", default=500) or 500),
        )
        await hub.start()
        app.state.sse_hub = hub
    except Exception as exc:  # noqa: BLE001
        status["sse"] = {"ok": False, "detail": f"{exc.__class__.__name__}: {exc}"}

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
        stop = getattr(producer, "stop", None) or getattr(producer, "close", None)
        if callable(stop):
            closers.append(("kafka_producer", stop))

    redis_client = getattr(app.state, "redis_client", None)
    if redis_client is not None:
        for method_name in ("close", "aclose"):
            method = getattr(redis_client, method_name, None)
            if callable(method):
                closers.append(("redis_client", method))
                break

    graph = getattr(app.state, "graph", None)
    if graph is not None:
        for method_name in ("aclose", "close"):
            method = getattr(graph, method_name, None)
            if callable(method):
                closers.append(("langgraph", method))
                break

    cassandra = getattr(app.state, "cassandra", None)
    if cassandra is not None:
        for method_name in ("close", "shutdown"):
            method = getattr(cassandra, method_name, None)
            if callable(method):
                closers.append(("cassandra", method))
                break

    engine_module = import_optional("src.storage.postgres.engine")
    dispose = getattr(engine_module, "dispose_all", None)
    if callable(dispose):
        closers.append(("postgres", dispose))

    for name, closer in closers:
        try:
            result = closer()
            if is_awaitable(result):
                await asyncio.wait_for(result, timeout=5.0)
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
    correlation_id = (incoming or str(uuid.uuid4())).strip()[:128] or str(uuid.uuid4())
    set_correlation_id(correlation_id)
    request.state.correlation_id = correlation_id

    started = time.perf_counter()
    is_metrics = request.url.path.startswith("/metrics")
    try:
        response = await call_next(request)
    except Exception:
        inc(API_ERRORS, status="500")
        raise
    finally:
        if not is_metrics:
            route = request.scope.get("route")
            template = getattr(route, "path", request.url.path)
            observe(
                API_LATENCY,
                time.perf_counter() - started,
                method=request.method,
                path=template,
            )

    response.headers["X-Correlation-ID"] = correlation_id
    if not is_metrics:
        route = request.scope.get("route")
        template = getattr(route, "path", request.url.path)
        status_code = str(response.status_code)
        inc(API_REQUESTS, method=request.method, path=template, status=status_code)
        if response.status_code >= 400:
            inc(API_ERRORS, status=status_code)

    hub = getattr(request.app.state, "sse_hub", None)
    if hub is not None:
        set_gauge(SSE_CLIENTS, hub.client_count)

    return response


# ---------------------------------------------------------------------------
# App factory
# ---------------------------------------------------------------------------


def create_app(
    settings: Any | None = None,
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
        title=str(setting(app_settings, "app_name", default="Early Signal")),
        version=str(setting(app_settings, "api_version", "app_version", default="2.0.0")),
        description="Pre-Delinquency Early Warning & Agentic Intervention API",
        lifespan=lifespan,
        docs_url="/api/docs" if setting(app_settings, "docs_enabled", default=True) else None,
        redoc_url=None,
        openapi_url="/api/openapi.json",
    )

    app.state.settings = app_settings
    app.state.service_status = {}
    app.state.readiness_checks = {}
    for key, value in (state or {}).items():
        setattr(app.state, key, value)

    origins = cors_origins(app_settings)
    allow_all = "*" in origins
    app.add_middleware(
        CORSMiddleware,
        allow_origins=["*"] if allow_all else origins,
        allow_credentials=not allow_all,
        allow_methods=["GET", "POST", "PUT", "PATCH", "DELETE", "OPTIONS"],
        allow_headers=["Authorization", "Content-Type", "X-Correlation-ID", "X-Request-ID"],
        expose_headers=["X-Correlation-ID"],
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
                "service": str(setting(app_settings, "app_name", default="Early Signal")),
                "version": str(setting(app_settings, "api_version", "app_version", default="2.0.0")),
                "docs": "/api/docs",
                "health": "/api/health",
                "demo_mode": demo_mode(app_settings),
            }
        )

    return app


app = create_app()
