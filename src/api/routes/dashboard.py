"""``/api/dashboard/*`` and ``/api/models/report`` — real SQL KPIs, no fake data."""

from __future__ import annotations

import json
from pathlib import Path
from typing import Any

from fastapi import APIRouter, Depends, Request

from ...core.config import Settings
from ...core.utils import to_mapping
from ..auth import Principal, require_role
from ..deps import get_app_settings, get_dashboard_repo
from ..errors import NotFound, ServiceUnavailable
from ..scoring import call_method

router = APIRouter(prefix="/api", tags=["dashboard"])


async def _dashboard_call(repo: Any, names: tuple[str, ...], **kwargs: Any) -> dict[str, Any]:
    try:
        data, _ = await call_method(repo, names, **kwargs)
    except ServiceUnavailable as exc:
        if exc.detail.get("expected_one_of"):
            raise ServiceUnavailable(
                "Dashboard repository does not implement the requested query",
                detail={"expected": list(names)},
            ) from exc
        raise
    payload = to_mapping(data)
    if not payload and isinstance(data, list):
        return {"items": data}
    return payload


@router.get("/dashboard/stats")
async def dashboard_stats(
    repo: Any = Depends(get_dashboard_repo),
    principal: Principal = Depends(require_role("ANALYST")),
) -> dict[str, Any]:
    """Portfolio KPIs computed entirely from Postgres (zero hardcoded constants)."""

    return await _dashboard_call(repo, ("stats", "get_stats", "portfolio_stats", "kpis"))


@router.get("/dashboard/shocks")
async def dashboard_shocks(
    repo: Any = Depends(get_dashboard_repo),
    principal: Principal = Depends(require_role("ANALYST")),
) -> dict[str, Any]:
    """Shock breakdown (``external_shock_flag`` / ``shock_type``) by zone."""

    payload = await _dashboard_call(
        repo, ("shocks", "get_shocks", "shock_breakdown", "shock_stats")
    )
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

    return await _dashboard_call(repo, ("trends", "get_trends", "risk_trends", "weekly_trends"))


def _metrics_path(settings: Settings) -> Path:
    path = Path(settings.ews_report_path)
    if path.suffix != ".json":
        path = path / "metrics.json"
    return path if path.is_absolute() else Path.cwd() / path


@router.get("/models/report")
async def model_report(
    request: Request,
    principal: Principal = Depends(require_role("ANALYST")),
) -> Any:
    """Serve the trained EWS report (ROC/PR, calibration bins, ablations)."""

    path = _metrics_path(get_app_settings(request))
    if not path.exists():
        raise NotFound(
            "Model report has not been generated yet",
            detail={"path": str(path), "hint": "run scripts/train_ews.py"},
        )
    try:
        return json.loads(path.read_text(encoding="utf-8"))
    except json.JSONDecodeError as exc:
        raise ServiceUnavailable(
            "Model report is corrupt", detail={"path": str(path), "error": str(exc)}
        ) from exc
