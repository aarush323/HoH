"""Async + sync SQLAlchemy engine/pool factories (LLD §4).

- Async engine (asyncpg) for the API tier and async workers.
- Sync engine (psycopg2) for Alembic migrations and sync tooling.
- Both use pool_pre_ping, pool_recycle and connect/command timeouts.
- Connection and pool settings come from src.core.config.Settings.
"""

from __future__ import annotations

import threading
from contextlib import asynccontextmanager
from typing import Any, AsyncIterator, Callable, Iterator

from sqlalchemy import create_engine, text
from sqlalchemy.engine import Engine
from sqlalchemy.ext.asyncio import AsyncEngine, AsyncSession, async_sessionmaker, create_async_engine
from sqlalchemy.orm import Session, sessionmaker
from sqlalchemy.pool import NullPool

from src.core.config import get_settings


def sync_database_url() -> str:
    return get_settings().postgres_dsn_psycopg


def async_database_url() -> str:
    return get_settings().postgres_dsn_asyncpg


def _pool_kwargs() -> dict[str, Any]:
    settings = get_settings()
    return {
        "pool_pre_ping": True,
        "pool_recycle": settings.postgres_pool_recycle_seconds,
        "pool_size": settings.postgres_pool_size,
        "max_overflow": settings.postgres_max_overflow,
        "pool_timeout": 30,
    }


def _sync_connect_args() -> dict[str, Any]:
    return {
        "connect_timeout": get_settings().postgres_connect_timeout_seconds,
        "options": "-c statement_timeout=15000",
    }


def _async_connect_args() -> dict[str, Any]:
    return {
        "timeout": get_settings().postgres_connect_timeout_seconds,
        "command_timeout": 15,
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
                    connect_args=_async_connect_args(),
                    **_pool_kwargs(),
                )
    return _async_engine


def get_sync_engine() -> Engine:
    global _sync_engine
    if _sync_engine is None:
        with _lock:
            if _sync_engine is None:
                _sync_engine = create_engine(
                    sync_database_url(),
                    connect_args=_sync_connect_args(),
                    **_pool_kwargs(),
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


@asynccontextmanager
async def async_session_scope(
    session_factory: Callable[[], Any] | None = None,
) -> AsyncIterator[AsyncSession]:
    """One async session boundary: rollback on failure, always close."""
    factory = session_factory or get_async_session_factory()
    session = factory()
    try:
        yield session
    except BaseException:
        await session.rollback()
        raise
    finally:
        await session.close()


async def get_async_session() -> Iterator[AsyncSession]:
    """FastAPI-style dependency: yields an AsyncSession, always closes."""
    async with async_session_scope() as session:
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
    "async_session_scope",
    "get_sync_session_factory",
    "get_async_session",
    "ping_sync",
    "dispose_all",
    "NullPool",
]
