"""Async + sync SQLAlchemy engine/pool factories (LLD §4).

- Async engine (asyncpg) for the API tier and async workers.
- Sync engine (psycopg2) for Alembic migrations and sync tooling.
- Both use pool_pre_ping, pool_recycle and connect/command timeouts.
- Settings come from src.core.config when importable, else environment fallback.
"""

from __future__ import annotations

import os
import threading
from typing import Any, Iterator

from sqlalchemy import create_engine, text
from sqlalchemy.engine import Engine
from sqlalchemy.ext.asyncio import AsyncEngine, AsyncSession, async_sessionmaker, create_async_engine
from sqlalchemy.orm import Session, sessionmaker
from sqlalchemy.pool import NullPool


def _setting(*names: str, default: Any = None) -> Any:
    """Explicit OS env wins, then src.core.config (pydantic-settings), then default."""
    for name in names:
        env_value = os.environ.get(name.upper())
        if env_value is not None and env_value != "":
            return env_value
    for name in names:
        try:  # pragma: no cover - concurrent foundation worker
            from src.core.config import get_settings  # type: ignore[attr-defined]

            value = getattr(get_settings(), name, None)
            if value is not None:
                return value
        except Exception:  # noqa: BLE001
            pass
    return default


def _pg_parts() -> dict[str, str]:
    host = str(_setting("postgres_host", "POSTGRES_HOST", default="localhost"))
    port = int(_setting("postgres_port", "POSTGRES_PORT", default=5432))
    user = str(_setting("postgres_user", "POSTGRES_USER", default="early_signal"))
    password = str(_setting("postgres_password", "POSTGRES_PASSWORD", default="early_signal"))
    db = str(_setting("postgres_db", "POSTGRES_DB", default="early_signal"))
    return {"host": host, "port": str(port), "user": user, "password": password, "db": db}


def _sync_driver_url(url: str) -> str:
    """Normalise any Postgres URL to the psycopg3 sync dialect SQLAlchemy loads."""
    if url.startswith("postgresql+asyncpg://"):
        return url.replace("+asyncpg://", "+psycopg://", 1)
    if url.startswith("postgresql+psycopg2://"):
        return url.replace("+psycopg2://", "+psycopg://", 1)
    if url.startswith("postgresql://"):
        return url.replace("postgresql://", "postgresql+psycopg://", 1)
    return url


def sync_database_url() -> str:
    explicit = _setting("database_url", "POSTGRES_URL", "DATABASE_URL")
    if explicit:
        return _sync_driver_url(str(explicit))
    p = _pg_parts()
    # psycopg3 dialect (requirements.txt ships psycopg[binary,pool])
    return f"postgresql+psycopg://{p['user']}:{p['password']}@{p['host']}:{p['port']}/{p['db']}"


def async_database_url() -> str:
    explicit = _setting("database_url_async", "POSTGRES_URL_ASYNC", "DATABASE_URL_ASYNC", "ASYNC_DATABASE_URL")
    if explicit:
        return str(explicit)
    p = _pg_parts()
    return f"postgresql+asyncpg://{p['user']}:{p['password']}@{p['host']}:{p['port']}/{p['db']}"


# Shared pool tuning (LLD: pool_pre_ping, pool_recycle, timeouts)
_POOL_KWARGS: dict[str, Any] = {
    "pool_pre_ping": True,
    "pool_recycle": 1800,          # 30 min — defeats NAT/firewall idle drops
    "pool_size": 10,
    "max_overflow": 20,
    "pool_timeout": 30,            # seconds waiting for a pooled connection
}

# Driver-specific connect args (15s statement timeout everywhere).
_SYNC_CONNECT_ARGS = {"connect_timeout": 10, "options": "-c statement_timeout=15000"}
_ASYNC_CONNECT_ARGS = {
    "timeout": 10,                 # connection establishment
    "command_timeout": 15,         # per-query
    "server_settings": {"statement_timeout": "15000"},
}

_async_engine: AsyncEngine | None = None
_sync_engine: Engine | None = None
_async_session_factory: async_sessionmaker[AsyncSession] | None = None
_sync_session_factory: sessionmaker[Session] | None = None
_lock = threading.Lock()


def get_async_engine() -> AsyncEngine:
    global _async_engine
    if _async_engine is None:
        with _lock:
            if _async_engine is None:
                _async_engine = create_async_engine(
                    async_database_url(),
                    connect_args=_ASYNC_CONNECT_ARGS,
                    **_POOL_KWARGS,
                )
    return _async_engine


def get_sync_engine() -> Engine:
    global _sync_engine
    if _sync_engine is None:
        with _lock:
            if _sync_engine is None:
                _sync_engine = create_engine(
                    sync_database_url(),
                    connect_args=_SYNC_CONNECT_ARGS,
                    **_POOL_KWARGS,
                )
    return _sync_engine


def get_async_session_factory() -> async_sessionmaker[AsyncSession]:
    global _async_session_factory
    if _async_session_factory is None:
        _async_session_factory = async_sessionmaker(get_async_engine(), expire_on_commit=False)
    return _async_session_factory


def get_sync_session_factory() -> sessionmaker[Session]:
    global _sync_session_factory
    if _sync_session_factory is None:
        _sync_session_factory = sessionmaker(bind=get_sync_engine(), expire_on_commit=False)
    return _sync_session_factory


async def get_async_session() -> Iterator[AsyncSession]:
    """FastAPI-style dependency: yields an AsyncSession, always closes."""
    factory = get_async_session_factory()
    async with factory() as session:
        yield session


def ping_sync(timeout: int = 5) -> bool:
    """Cheap liveness probe used by health endpoints and migrate.py."""
    try:
        engine = get_sync_engine()
        with engine.connect() as conn:
            conn.execute(text("SELECT 1")).close()
        return True
    except Exception:  # noqa: BLE001
        return False


def dispose_all() -> None:
    """Dispose pools on process shutdown."""
    global _async_engine, _sync_engine, _async_session_factory, _sync_session_factory
    if _async_engine is not None:
        _async_engine.sync_engine.dispose()
    if _sync_engine is not None:
        _sync_engine.dispose()
    _async_engine = None
    _sync_engine = None
    _async_session_factory = None
    _sync_session_factory = None


__all__ = [
    "async_database_url",
    "sync_database_url",
    "get_async_engine",
    "get_sync_engine",
    "get_async_session_factory",
    "get_sync_session_factory",
    "get_async_session",
    "ping_sync",
    "dispose_all",
    "NullPool",
]
