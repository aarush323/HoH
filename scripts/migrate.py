#!/usr/bin/env python3
"""Early Signal one-shot idempotent migration entrypoint (SWARM_PLAN Wave 1A).

Runs inside the ``migrator`` container (or locally with the stack up):

1. Wait/retry until Postgres, Cassandra, Kafka and Redis are healthy.
2. Postgres  : alembic upgrade head (all OLTP tables, LLD §4.1).
3. Cassandra : apply migrations/001_init.cql statement-by-statement (idempotent DDL).
4. Kafka     : create topics with retention configs (idempotent):
       telemetry.weekly.raw    6 partitions, 7d retention
       risk.scored             6 partitions, 7d retention
       interventions.events    6 partitions, 30d retention
       predelinquency.dlq      3 partitions, 30d retention
5. LangGraph : AsyncPostgresSaver.setup() checkpointer tables (guarded optional).
6. RBAC seed : analyst@ / approver@ / admin@earlysignal.local (dev password).

Every step is safe to run twice. Exit code 0 only if everything succeeded.
"""

from __future__ import annotations

import asyncio
import logging
import os
import sys
import time
from pathlib import Path

# Repo root on sys.path so `src.*` imports work from any CWD.
REPO_ROOT = Path(__file__).resolve().parents[1]
if str(REPO_ROOT) not in sys.path:
    sys.path.insert(0, str(REPO_ROOT))

logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)-7s %(name)s: %(message)s")
log = logging.getLogger("migrate")

# ----------------------------------------------------------------- settings

POSTGRES_HOST = os.environ.get("POSTGRES_HOST", "localhost")
POSTGRES_PORT = int(os.environ.get("POSTGRES_PORT", "5433"))
POSTGRES_USER = os.environ.get("POSTGRES_USER", "early_signal")
POSTGRES_PASSWORD = os.environ.get("POSTGRES_PASSWORD", "early_signal")
POSTGRES_DB = os.environ.get("POSTGRES_DB", "early_signal")

CASSANDRA_HOSTS = [h.strip() for h in os.environ.get(
    "CASSANDRA_HOSTS", os.environ.get("CASSANDRA_CONTACT_POINTS", "localhost")
).split(",") if h.strip()]
CASSANDRA_PORT = int(os.environ.get("CASSANDRA_PORT", "9042"))
CASSANDRA_KEYSPACE = os.environ.get("CASSANDRA_KEYSPACE", "predelinquency")

KAFKA_BOOTSTRAP = os.environ.get("KAFKA_BOOTSTRAP_SERVERS", "localhost:9093")
REDIS_URL = os.environ.get("REDIS_URL", "redis://localhost:6379/0")

WAIT_TIMEOUT_SEC = int(os.environ.get("MIGRATE_WAIT_TIMEOUT", "300"))
WAIT_POLL_SEC = 3

SEED_USERS = [
    ("analyst@earlysignal.local", "ANALYST", "Dev Analyst"),
    ("approver@earlysignal.local", "APPROVER", "Dev Approver"),
    ("admin@earlysignal.local", "ADMIN", "Dev Admin"),
]
SEED_DEV_PASSWORD = os.environ.get("SEED_DEV_PASSWORD", "EarlySignal!123")

# topic -> (partitions, retention_ms)
KAFKA_TOPICS: dict[str, tuple[int, int]] = {
    "telemetry.weekly.raw": (6, 7 * 24 * 3600 * 1000),
    "risk.scored": (6, 7 * 24 * 3600 * 1000),
    "interventions.events": (6, 30 * 24 * 3600 * 1000),
    "predelinquency.dlq": (3, 30 * 24 * 3600 * 1000),
}

CASSANDRA_CQL_FILE = REPO_ROOT / "src" / "storage" / "cassandra" / "migrations" / "001_init.cql"


def _pg_dsn() -> str:
    return (
        f"host={POSTGRES_HOST} port={POSTGRES_PORT} user={POSTGRES_USER} "
        f"password={POSTGRES_PASSWORD} dbname={POSTGRES_DB} connect_timeout=5"
    )


def _sync_pg_url() -> str:
    # psycopg3 dialect (requirements.txt ships psycopg[binary,pool])
    return (
        f"postgresql+psycopg://{POSTGRES_USER}:{POSTGRES_PASSWORD}"
        f"@{POSTGRES_HOST}:{POSTGRES_PORT}/{POSTGRES_DB}"
    )


def _plain_pg_url() -> str:
    """Driver-agnostic DSN for asyncpg / psycopg (LangGraph checkpointer)."""
    return (
        f"postgresql://{POSTGRES_USER}:{POSTGRES_PASSWORD}"
        f"@{POSTGRES_HOST}:{POSTGRES_PORT}/{POSTGRES_DB}"
    )


# --------------------------------------------------------------- 1. health

def wait_for_postgres() -> None:
    import psycopg

    deadline = time.monotonic() + WAIT_TIMEOUT_SEC
    last_error: Exception | None = None
    while time.monotonic() < deadline:
        try:
            conn = psycopg.connect(_pg_dsn())
            with conn.cursor() as cur:
                cur.execute("SELECT 1")
            conn.close()
            log.info("Postgres healthy at %s:%s", POSTGRES_HOST, POSTGRES_PORT)
            return
        except Exception as exc:  # noqa: BLE001
            last_error = exc
            log.info("Waiting for Postgres... (%s)", exc.__class__.__name__)
            time.sleep(WAIT_POLL_SEC)
    raise TimeoutError(f"Postgres not healthy after {WAIT_TIMEOUT_SEC}s: {last_error}")


def wait_for_cassandra() -> None:
    from cassandra.cluster import Cluster

    deadline = time.monotonic() + WAIT_TIMEOUT_SEC
    last_error: Exception | None = None
    while time.monotonic() < deadline:
        cluster = None
        try:
            cluster = Cluster(contact_points=CASSANDRA_HOSTS, port=CASSANDRA_PORT, protocol_version=4)
            session = cluster.connect("system")
            session.execute("SELECT release_version FROM system.local")
            log.info("Cassandra healthy at %s:%s", CASSANDRA_HOSTS, CASSANDRA_PORT)
            return
        except Exception as exc:  # noqa: BLE001
            last_error = exc
            log.info("Waiting for Cassandra... (%s)", exc.__class__.__name__)
            time.sleep(WAIT_POLL_SEC)
        finally:
            if cluster is not None:
                cluster.shutdown()
    raise TimeoutError(f"Cassandra not healthy after {WAIT_TIMEOUT_SEC}s: {last_error}")


async def wait_for_kafka() -> None:
    from aiokafka.admin import AIOKafkaAdminClient

    deadline = time.monotonic() + WAIT_TIMEOUT_SEC
    last_error: Exception | None = None
    while time.monotonic() < deadline:
        admin = AIOKafkaAdminClient(bootstrap_servers=KAFKA_BOOTSTRAP)
        try:
            await admin.start()
            await admin.list_topics()
            log.info("Kafka healthy at %s", KAFKA_BOOTSTRAP)
            await admin.close()
            return
        except Exception as exc:  # noqa: BLE001
            last_error = exc
            log.info("Waiting for Kafka... (%s)", exc.__class__.__name__)
            try:
                await admin.close()
            except Exception:  # noqa: BLE001
                pass
            await asyncio.sleep(WAIT_POLL_SEC)
    raise TimeoutError(f"Kafka not healthy after {WAIT_TIMEOUT_SEC}s: {last_error}")


async def wait_for_redis() -> None:
    import redis.asyncio as aioredis

    deadline = time.monotonic() + WAIT_TIMEOUT_SEC
    last_error: Exception | None = None
    while time.monotonic() < deadline:
        try:
            client = aioredis.from_url(REDIS_URL, socket_connect_timeout=3)
            await client.ping()
            await client.aclose()
            log.info("Redis healthy at %s", REDIS_URL)
            return
        except Exception as exc:  # noqa: BLE001
            last_error = exc
            log.info("Waiting for Redis... (%s)", exc.__class__.__name__)
            await asyncio.sleep(WAIT_POLL_SEC)
    raise TimeoutError(f"Redis not healthy after {WAIT_TIMEOUT_SEC}s: {last_error}")


# ------------------------------------------------------- 2. Postgres schema

def run_alembic_upgrade() -> None:
    from alembic import command
    from alembic.config import Config

    # Pin the exact DSN we health-checked so src.core defaults / alembic.ini
    # fallbacks can never point Alembic at a different host.
    os.environ.setdefault("DATABASE_URL", _sync_pg_url())

    ini_path = REPO_ROOT / "alembic.ini"
    cfg = Config(str(ini_path))
    cfg.set_main_option("script_location", str(REPO_ROOT / "src" / "storage" / "postgres" / "migrations"))
    cfg.set_main_option("sqlalchemy.url", _sync_pg_url())
    cfg.attributes["configure_logger"] = False

    command.upgrade(cfg, "head")
    log.info("Alembic upgrade head complete")


# ------------------------------------------------------- 3. Cassandra CQL

def apply_cassandra_cql() -> None:
    from cassandra.cluster import Cluster

    cql_text = CASSANDRA_CQL_FILE.read_text(encoding="utf-8")
    # Strip full-line AND inline comments (no string literals in our DDL contain '--'),
    # then split on statement-terminating semicolons.
    cleaned_lines = []
    for line in cql_text.splitlines():
        idx = line.find("--")
        if idx >= 0:
            line = line[:idx]
        cleaned_lines.append(line)
    statements = [s.strip() for s in "\n".join(cleaned_lines).split(";") if s.strip()]
    if not statements:
        raise RuntimeError(f"No CQL statements parsed from {CASSANDRA_CQL_FILE}")

    cluster = Cluster(contact_points=CASSANDRA_HOSTS, port=CASSANDRA_PORT, protocol_version=4)
    try:
        system_session = cluster.connect()
        for stmt in statements:
            system_session.execute(stmt)
        # Verify all objects exist (idempotency proof on 2nd run).
        session = cluster.connect(CASSANDRA_KEYSPACE)
        tables = {
            r.table_name
            for r in session.execute("SELECT keyspace_name, table_name FROM system_schema.tables")
            if r.keyspace_name == CASSANDRA_KEYSPACE
        }
        required = {"weekly_feature_snapshots", "score_traces_by_customer", "raw_transactions_by_customer"}
        missing = required - tables
        if missing:
            raise RuntimeError(f"Cassandra schema incomplete, missing: {missing}")
        log.info("Cassandra schema applied (keyspace=%s tables=%s)", CASSANDRA_KEYSPACE, sorted(tables))
    finally:
        cluster.shutdown()


# ---------------------------------------------------------- 4. Kafka topics

async def create_kafka_topics() -> None:
    from aiokafka.admin import AIOKafkaAdminClient, NewTopic
    from aiokafka.errors import TopicAlreadyExistsError

    admin = AIOKafkaAdminClient(bootstrap_servers=KAFKA_BOOTSTRAP)
    await admin.start()
    try:
        existing = set(await admin.list_topics())
        new_topics: list[NewTopic] = []
        for name, (partitions, retention_ms) in KAFKA_TOPICS.items():
            if name in existing:
                log.info("Kafka topic exists, skipping: %s", name)
                continue
            new_topics.append(
                NewTopic(
                    name=name,
                    num_partitions=partitions,
                    replication_factor=1,
                    topic_configs={
                        "retention.ms": str(retention_ms),
                        "cleanup.policy": "delete",
                    },
                )
            )
        if new_topics:
            try:
                await admin.create_topics(new_topics, timeout_ms=15000)
            except Exception as exc:  # noqa: BLE001
                # "already exists" races are fine — re-verification below decides.
                log.warning("create_topics raised (may be benign): %s", exc)
        # Re-verify.
        final = set(await admin.list_topics())
        missing = set(KAFKA_TOPICS) - final
        if missing:
            raise RuntimeError(f"Kafka topics missing after creation: {missing}")
        log.info("Kafka topics ready: %s", sorted(KAFKA_TOPICS))
    finally:
        await admin.close()


# ------------------------------------------------- 5. LangGraph checkpointer

async def setup_langgraph_checkpointer() -> bool:
    """Optional: create LangGraph AsyncPostgresSaver checkpoint tables.

    Returns False (without failing the migration) when langgraph is not
    installed in this image — the agentic worker installs its own tables.
    """
    try:
        from langgraph.checkpoint.postgres.aio import AsyncPostgresSaver
    except ImportError:
        log.warning("langgraph-checkpoint-postgres not installed — skipping checkpointer setup")
        return False

    try:
        async with AsyncPostgresSaver.from_conn_string(_plain_pg_url()) as saver:
            await saver.setup()
        log.info("LangGraph Postgres checkpointer tables ready")
        return True
    except Exception as exc:  # noqa: BLE001
        log.warning("LangGraph checkpointer setup skipped/failed: %s", exc)
        return False


# ------------------------------------------------------------ 6. seed users

def seed_rbac_users() -> None:
    import bcrypt
    import psycopg

    password_hash = bcrypt.hashpw(SEED_DEV_PASSWORD.encode("utf-8"), bcrypt.gensalt()).decode("utf-8")
    conn = psycopg.connect(_pg_dsn())
    try:
        with conn:
            with conn.cursor() as cur:
                for email, role, full_name in SEED_USERS:
                    cur.execute(
                        """
                        INSERT INTO users (email, password_hash, full_name, role, is_active)
                        VALUES (%s, %s, %s, %s, TRUE)
                        ON CONFLICT (email) DO NOTHING
                        """,
                        (email, password_hash, full_name, role),
                    )
                cur.execute("SELECT email, role FROM users ORDER BY email")
                seeded = cur.fetchall()
        log.info("RBAC seed users present: %s", seeded)
    finally:
        conn.close()


# ------------------------------------------------------------------- main

async def main_async() -> int:
    log.info("=== Early Signal migration started ===")
    wait_for_postgres()
    wait_for_cassandra()
    await wait_for_kafka()
    try:
        await wait_for_redis()
    except TimeoutError as exc:
        log.warning("Redis unavailable (non-fatal for schema migration): %s", exc)

    run_alembic_upgrade()
    apply_cassandra_cql()
    await create_kafka_topics()
    await setup_langgraph_checkpointer()
    seed_rbac_users()

    log.info("=== Early Signal migration complete (idempotent) ===")
    return 0


def main() -> int:
    try:
        return asyncio.run(main_async())
    except Exception as exc:  # noqa: BLE001
        log.error("MIGRATION FAILED: %s", exc, exc_info=True)
        return 1


if __name__ == "__main__":
    raise SystemExit(main())
