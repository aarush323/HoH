"""Canonical test fixtures for settings and app/worker composition."""

from __future__ import annotations

from pathlib import Path
from typing import TYPE_CHECKING, Any

if TYPE_CHECKING:
    from src.api.main import FastAPI
    from src.core.config import Settings

ROOT = Path(__file__).resolve().parents[1]


def make_test_settings(**overrides: Any) -> "Settings":
    from src.core.config import Settings

    base: dict[str, Any] = dict(
        environment="test",
        demo_mode=True,
        seed_demo_users=True,
        jwt_secret="unit-test-secret-value-please-ignore",
        jwt_expire_minutes=30,
        jwt_refresh_expire_days=1,
        ws_token_expire_seconds=300,
        cors_origins="http://console.earlysignal.test,http://localhost:5173",
        startup_timeout_seconds=0.05,
        readiness_timeout_seconds=0.25,
        sse_keepalive_seconds=0.02,
        sse_max_clients=16,
        ews_report_path=str(ROOT / "reports" / "metrics.json"),
    )
    base.update(overrides)
    return Settings(_env_file=None, **base)


def make_rate_limit_settings(**overrides: Any) -> "Settings":
    from src.core.config import Settings

    base: dict[str, Any] = {
        "environment": "test",
        "demo_mode": False,
        "seed_demo_users": False,
        "rate_limit_enabled": True,
        "rate_limit_default_per_minute": 2,
        "rate_limit_auth_per_minute": 1,
        "rate_limit_whatif_per_minute": 5,
    }
    base.update(overrides)
    return Settings(_env_file=None, **base)


def make_worker_settings(**overrides: Any) -> "Settings":
    from src.core.config import Settings

    base: dict[str, Any] = {"kafka_bootstrap_servers": "test-broker:9092"}
    base.update(overrides)
    return Settings(_env_file=None, **base)


def make_test_app(
    *,
    settings: "Settings | None" = None,
    state: dict[str, Any] | None = None,
    initialize_services: bool = False,
) -> "FastAPI":
    from src.api.main import create_app

    return create_app(
        settings if settings is not None else make_test_settings(),
        initialize_services=initialize_services,
        state=state,
    )
