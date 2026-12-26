"""Alembic environment — resolves the DB URL from src.core.config / env (LLD §4)."""

from __future__ import annotations

import os
import sys
from logging.config import fileConfig

from alembic import context
from sqlalchemy import engine_from_config, pool

# Ensure repo root is importable (`src.*` namespace packages).
sys.path.insert(0, os.path.abspath(os.path.join(os.getcwd(), "")))

config = context.config

if config.config_file_name is not None:
    fileConfig(config.config_file_name, disable_existing_loggers=False)


def _resolve_url() -> str:
    """Resolution order: explicit env DSN -> src.core/engine resolution -> alembic.ini.

    (engine.sync_database_url already prefers src.core.config / env POSTGRES_*
    with docker-friendly defaults, and never hardcodes a driver suffix.)
    """
    env_url = os.environ.get("DATABASE_URL") or os.environ.get("POSTGRES_URL")
    if env_url:
        return env_url.replace("+asyncpg", "")
    try:  # pragma: no cover - concurrent foundation worker
        from src.storage.postgres.engine import sync_database_url

        return sync_database_url()
    except Exception:  # noqa: BLE001
        return config.get_main_option("sqlalchemy.url")


target_metadata = None  # Raw SQL migration — no declarative models to autogenerate.


def run_migrations_offline() -> None:
    context.configure(
        url=_resolve_url(),
        target_metadata=target_metadata,
        literal_binds=True,
        dialect_opts={"paramstyle": "named"},
    )
    with context.begin_transaction():
        context.run_migrations()


def run_migrations_online() -> None:
    ini_url = config.get_main_option("sqlalchemy.url")
    config.set_main_option("sqlalchemy.url", _resolve_url())
    connectable = engine_from_config(
        config.get_section(config.config_ini_section, {}),
        prefix="sqlalchemy.",
        poolclass=pool.NullPool,
    )
    with connectable.connect() as connection:
        context.configure(connection=connection, target_metadata=target_metadata)
        with context.begin_transaction():
            context.run_migrations()
    if ini_url != config.get_main_option("sqlalchemy.url"):
        config.set_main_option("sqlalchemy.url", ini_url)


if context.is_offline_mode():
    run_migrations_offline()
else:
    run_migrations_online()
