"""``/api/dashboard/*`` and ``/api/models/report`` — real SQL KPIs, no fake data."""

from __future__ import annotations

import asyncio
import json
from pathlib import Path
from typing import Any, Awaitable

from fastapi import APIRouter, Depends, Request

from ...core.config import Settings
from ...core.utils import to_mapping
from ..auth import Principal, require_role
from ..deps import get_app_settings, get_dashboard_repo
from ..errors import NotFound, ServiceUnavailable

router = APIRouter(prefix="/api", tags=["dashboard"])


def _payload(data: Any) -> dict[str, Any]:
    payload = to_mapping(data)
    if not payload and isinstance(data, list):
        return {"items": data}
    return payload


async def _query(awaitable: Awaitable[Any], *, label: str) -> Any:
    try:
        return await awaitable
    except ServiceUnavailable:
        raise
    except Exception as exc:  # noqa: BLE001
        raise ServiceUnavailable(
            "Dashboard query failed", detail={"query": label, "error": repr(exc)}
        ) from exc


@router.get("/dashboard/stats")
async def dashboard_stats(
    repo: Any = Depends(get_dashboard_repo),
    principal: Principal = Depends(require_role("ANALYST")),
) -> dict[str, Any]:
    """Portfolio KPIs computed entirely from Postgres (zero hardcoded constants)."""

    return _payload(await _query(repo.stats(), label="stats"))


@router.get("/dashboard/shocks")
async def dashboard_shocks(
    repo: Any = Depends(get_dashboard_repo),
    principal: Principal = Depends(require_role("ANALYST")),
) -> dict[str, Any]:
    """Shock breakdown (``external_shock_flag`` / ``shock_type``) by zone."""

    payload = _payload(await _query(repo.shocks(), label="shocks"))
    if "shocks" not in payload and "items" in payload:
        payload = {**payload, "shocks": payload["items"]}
    payload.setdefault("shocks", [])
    payload.setdefault("by_geography", [])
    return payload


@router.get("/dashboard/trends")
async def dashboard_trends(
    repo: Any = Depends(get_dashboard_repo),
    principal: Principal = Depends(require_role("ANALYST")),
) -> dict[str, Any]:
    """Week-over-week risk/tier trend series for the Live Ops charts."""

    return _payload(await _query(repo.trends(), label="trends"))


def _metrics_path(settings: Settings) -> Path:
    path = Path(settings.ews_report_path)
    return path if path.is_absolute() else Path.cwd() / path


def _load_model_report(path: Path) -> Any:
    return json.loads(path.read_text(encoding="utf-8"))


@router.get("/models/report")
async def model_report(
    request: Request,
    principal: Principal = Depends(require_role("ANALYST")),
) -> Any:
    """Serve the trained EWS report (ROC/PR, calibration bins, ablations)."""

    path = _metrics_path(get_app_settings(request))
    try:
        return await asyncio.to_thread(_load_model_report, path)
    except FileNotFoundError as exc:
        raise NotFound(
            "Model report has not been generated yet",
            detail={"path": str(path), "hint": "run scripts/train_ews.py"},
        ) from exc
    except json.JSONDecodeError as exc:
        raise ServiceUnavailable(
            "Model report is corrupt", detail={"path": str(path), "error": str(exc)}
        ) from exc
