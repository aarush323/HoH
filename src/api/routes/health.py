"""``/api/health``, ``/api/ready`` and ``/metrics`` (LLD §8)."""

from __future__ import annotations

import asyncio
import inspect
from typing import Any, Mapping

from fastapi import APIRouter, Request, Response

from .._compat import demo_mode, get_logger, setting

router = APIRouter(tags=["health"])

_log = get_logger("src.api.health")

try:  # prometheus_client is a hard dependency of the deployment image
    from prometheus_client import CONTENT_TYPE_LATEST, generate_latest
except Exception:  # pragma: no cover
    CONTENT_TYPE_LATEST = "text/plain; version=0.0.4; charset=utf-8"

    def generate_latest(*_args: Any, **_kwargs: Any) -> bytes:  # type: ignore[misc]
        return b"# prometheus_client unavailable\n"


DEFAULT_CHECKS: tuple[str, ...] = (
    "postgres",
    "cassandra",
    "redis",
    "kafka",
    "ews_bundle",
)


def _as_check(name: str, raw: Any) -> dict[str, Any]:
    if isinstance(raw, Mapping):
        ok = bool(raw.get("ok", False))
        detail = raw.get("detail") or raw.get("error") or ("ok" if ok else "unavailable")
        return {"ok": ok, "detail": str(detail)}
    ok = bool(raw)
    return {"ok": ok, "detail": "ok" if ok else "unavailable"}


async def _evaluate(app: Any, timeout: float) -> dict[str, dict[str, Any]]:
    checks: dict[str, dict[str, Any]] = {}

    for name, raw in (getattr(app.state, "service_status", None) or {}).items():
        checks[str(name)] = _as_check(str(name), raw)

    for name, probe in (getattr(app.state, "readiness_checks", None) or {}).items():
        try:
            result = probe()
            if inspect.isawaitable(result):
                result = await asyncio.wait_for(result, timeout=timeout)
            checks[str(name)] = _as_check(str(name), result)
        except asyncio.TimeoutError:
            checks[str(name)] = {"ok": False, "detail": "timeout"}
        except Exception as exc:  # noqa: BLE001 - readiness must never 500
            checks[str(name)] = {"ok": False, "detail": f"{exc.__class__.__name__}: {exc}"}

    return checks


@router.get("/api/health")
async def health(request: Request) -> dict[str, Any]:
    """Liveness: the process is up and serving requests."""

    settings = getattr(request.app.state, "settings", None)
    return {
        "status": "ok",
        "service": str(setting(settings, "app_name", default="Early Signal")),
        "version": str(setting(settings, "api_version", default="2.0.0")),
        "demo_mode": demo_mode(settings),
    }


@router.get("/api/ready")
async def ready(request: Request, response: Response) -> dict[str, Any]:
    """Deep readiness across PG, Cassandra, Redis, Kafka and the EWS bundle."""

    settings = getattr(request.app.state, "settings", None)
    timeout = float(setting(settings, "readiness_timeout_seconds", default=2.0) or 2.0)
    checks = await _evaluate(request.app, timeout)

    if not checks:  # nothing initialised yet (e.g. fresh worker boot)
        checks = {name: {"ok": False, "detail": "not initialised"} for name in DEFAULT_CHECKS}

    healthy = all(check["ok"] for check in checks.values())
    if not healthy:
        response.status_code = 503
        _log.warning("readiness_degraded", failing=[name for name, c in checks.items() if not c["ok"]])
    return {"status": "ready" if healthy else "degraded", "checks": checks}


@router.get("/metrics")
async def metrics() -> Response:
    return Response(content=generate_latest(), media_type=CONTENT_TYPE_LATEST)
