"""Route registry for the Early Signal API tier."""

from __future__ import annotations

from . import approvals, auth, customers, dashboard, health, ingest, voice

API_ROUTERS = (
    health.router,
    auth.router,
    ingest.router,
    dashboard.router,
    customers.router,
    approvals.router,
    voice.router,
)

WS_ROUTERS = (voice.ws_router,)

__all__ = ["API_ROUTERS", "WS_ROUTERS"]
