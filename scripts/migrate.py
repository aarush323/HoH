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
import re
import sys
import time
from pathlib import Path

# Repo root on sys.path so `src.*` imports work from any CWD.
REPO_ROOT = Path(__file__).resolve().parents[1]
if str(REPO_ROOT) not in sys.path:
    sys.path.insert(0, str(REPO_ROOT))

from src.core.config import get_settings  # noqa: E402
from src.core.logging import configure_logging, get_logger  # noqa: E402
from src.core.passwords import hash_password  # noqa: E402
from src.domain.events import (  # noqa: E402
    TOPIC_DLQ,
    TOPIC_INTERVENTIONS,
    TOPIC_RISK_SCORED,
    TOPIC_TELEMETRY_RAW,
    TOPIC_SPEC_BY_NAME,
)

# ----------------------------------------------------------------- settings

SETTINGS = get_settings()
configure_logging(
    level=SETTINGS.log_level,
    json_logs=SETTINGS.log_json,
    service_name="migrator",
)
log = get_logger("migrate")
WAIT_TIMEOUT_SEC = SETTINGS.migrate_wait_timeout_seconds
WAIT_POLL_SEC = 3

SEED_USERS = [
    ("analyst@earlysignal.local", "ANALYST", "Dev Analyst"),
    ("approver@earlysignal.local", "APPROVER", "Dev Approver"),
    ("admin@earlysignal.local", "ADMIN", "Dev Admin"),
]

_LOGICAL_TOPIC_SPECS = {
    "telemetry": TOPIC_TELEMETRY_RAW,
    "risk_scored": TOPIC_RISK_SCORED,
    "interventions": TOPIC_INTERVENTIONS,
    "dlq": TOPIC_DLQ,
}


def _kafka_topics() -> dict[str, tuple[int, int]]:
    """Physical configured topic -> (partitions, retention_ms)."""
    topics: dict[str, tuple[int, int]] = {}
    for logical, physical in SETTINGS.kafka_topics.items():
        spec = TOPIC_SPEC_BY_NAME[_LOGICAL_TOPIC_SPECS[logical]]
        topics[physical] = (spec.partitions, spec.retention_ms)
    return topics


CASSANDRA_CQL_FILE = REPO_ROOT / "src" / "storage" / "cassandra" / "migrations" / "001_init.cql"


def _pg_dsn() -> str:
    return SETTINGS.postgres_dsn


def _sync_pg_url() -> str:
    return SETTINGS.postgres_dsn_psycopg


def _plain_pg_url() -> str:
    """Driver-agnostic DSN for asyncpg / psycopg (LangGraph checkpointer)."""
    return SETTINGS.postgres_dsn


def _cassandra_cluster_kwargs() -> dict:
    kwargs = {
        "contact_points": SETTINGS.cassandra_contact_point_list,
        "port": SETTINGS.cassandra_port,
        "protocol_version": 4,
        "connect_timeout": SETTINGS.cassandra_connect_timeout_seconds,
    }
    if SETTINGS.cassandra_username and SETTINGS.cassandra_password:
        from cassandra.auth import PlainTextAuthProvider

        kwargs["auth_provider"] = PlainTextAuthProvider(
            username=SETTINGS.cassandra_username,
            password=SETTINGS.cassandra_password,
        )
    return kwargs


# --------------------------------------------------------------- 1. health

def wait_for_postgres() -> None:
    import psycopg

    deadline = time.monotonic() + WAIT_TIMEOUT_SEC
    last_error: Exception | None = None
    while time.monotonic() < deadline:
        try:
            conn = psycopg.connect(_pg_dsn(), connect_timeout=5)
            with conn.cursor() as cur:
                cur.execute("SELECT 1")
            conn.close()
            log.info(
                "postgres_healthy",
                host=SETTINGS.postgres_host,
                port=SETTINGS.postgres_port,
            )
            return
        except Exception as exc:  # noqa: BLE001
            last_error = exc
            log.info("waiting_for_postgres", error_type=exc.__class__.__name__)
            time.sleep(WAIT_POLL_SEC)
    raise TimeoutError(f"Postgres not healthy after {WAIT_TIMEOUT_SEC}s: {last_error}")


def wait_for_cassandra() -> None:
    from cassandra.cluster import Cluster

    deadline = time.monotonic() + WAIT_TIMEOUT_SEC
    last_error: Exception | None = None
    while time.monotonic() < deadline:
        cluster = None
        try:
            cluster = Cluster(**_cassandra_cluster_kwargs())
            session = cluster.connect("system")
            session.execute("SELECT release_version FROM system.local")
            log.info(
                "cassandra_healthy",
                contact_points=SETTINGS.cassandra_contact_point_list,
                port=SETTINGS.cassandra_port,
            )
            return
        except Exception as exc:  # noqa: BLE001
            last_error = exc
            log.info("waiting_for_cassandra", error_type=exc.__class__.__name__)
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
        admin = AIOKafkaAdminClient(
            bootstrap_servers=SETTINGS.kafka_broker_list,
            **SETTINGS.kafka_security_kwargs,
        )
        try:
            await admin.start()
            await admin.list_topics()
            log.info(
                "kafka_healthy", bootstrap_servers=SETTINGS.kafka_bootstrap_servers
            )
            await admin.close()
            return
        except Exception as exc:  # noqa: BLE001
            last_error = exc
            log.info("waiting_for_kafka", error_type=exc.__class__.__name__)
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
            client = aioredis.from_url(SETTINGS.redis_url, socket_connect_timeout=3)
            await client.ping()
            await client.aclose()
            log.info("redis_healthy", redis_url=SETTINGS.redis_url)
            return
        except Exception as exc:  # noqa: BLE001
            last_error = exc
            log.info("waiting_for_redis", error_type=exc.__class__.__name__)
            await asyncio.sleep(WAIT_POLL_SEC)
    raise TimeoutError(f"Redis not healthy after {WAIT_TIMEOUT_SEC}s: {last_error}")


# ------------------------------------------------------- 2. Postgres schema

def run_alembic_upgrade() -> None:
    from alembic import command
    from alembic.config import Config

    ini_path = REPO_ROOT / "alembic.ini"
    cfg = Config(str(ini_path))
    cfg.set_main_option("script_location", str(REPO_ROOT / "src" / "storage" / "postgres" / "migrations"))
    cfg.set_main_option("sqlalchemy.url", _sync_pg_url())
    cfg.attributes["configure_logger"] = False

    command.upgrade(cfg, "head")
    log.info("alembic_upgrade_complete")


# ------------------------------------------------------- 3. Cassandra CQL

_CQL_IDENTIFIER = re.compile(r"^[A-Za-z][A-Za-z0-9_]*$")


def _cassandra_replication_clause() -> str:
    """Replication map for ALTER KEYSPACE, driven by Settings.

    The bootstrap CQL hardcodes SimpleStrategy RF=1 so a single node works; this
    is the idempotent override that upgrades an existing keyspace to
    NetworkTopologyStrategy RF=N in HA deployments.
    """
    strategy = SETTINGS.cassandra_replication_strategy
    rf = int(SETTINGS.cassandra_replication_factor)
    if strategy == "NetworkTopologyStrategy":
        dc = SETTINGS.cassandra_datacenter
        if not _CQL_IDENTIFIER.match(dc):
            raise RuntimeError(f"invalid CASSANDRA_DATACENTER {dc!r}")
        return f"{{'class': 'NetworkTopologyStrategy', {dc!r}: {rf}}}"
    return f"{{'class': 'SimpleStrategy', 'replication_factor': {rf}}}"


def apply_cassandra_cql() -> None:
    from cassandra.cluster import Cluster

    keyspace = SETTINGS.cassandra_keyspace
    if not _CQL_IDENTIFIER.match(keyspace):
        raise RuntimeError(f"invalid CASSANDRA_KEYSPACE {keyspace!r}")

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

    cluster = Cluster(**_cassandra_cluster_kwargs())
    try:
        system_session = cluster.connect()
        for stmt in statements:
            system_session.execute(stmt)
        # Idempotent replication override (no-op when already at target).
        system_session.execute(
            f"ALTER KEYSPACE {keyspace} WITH replication = {_cassandra_replication_clause()}"
        )
        # Verify all objects exist (idempotency proof on 2nd run).
        session = cluster.connect(keyspace)
        tables = {
            r.table_name
            for r in session.execute("SELECT keyspace_name, table_name FROM system_schema.tables")
            if r.keyspace_name == keyspace
        }
        required = {"weekly_feature_snapshots", "score_traces_by_customer", "raw_transactions_by_customer"}
        missing = required - tables
        if missing:
            raise RuntimeError(f"Cassandra schema incomplete, missing: {missing}")
        log.info(
            "cassandra_schema_applied",
            keyspace=keyspace,
            tables=sorted(tables),
            replication_strategy=SETTINGS.cassandra_replication_strategy,
            replication_factor=SETTINGS.cassandra_replication_factor,
            datacenter=SETTINGS.cassandra_datacenter,
        )
    finally:
        cluster.shutdown()


# ---------------------------------------------------------- 4. Kafka topics

async def create_kafka_topics() -> None:
    from aiokafka.admin import AIOKafkaAdminClient, NewTopic
    from aiokafka.errors import TopicAlreadyExistsError

    topics = _kafka_topics()
    admin = AIOKafkaAdminClient(
        bootstrap_servers=SETTINGS.kafka_broker_list,
        **SETTINGS.kafka_security_kwargs,
    )
    await admin.start()
    try:
        existing = set(await admin.list_topics())
        new_topics: list[NewTopic] = []
        for name, (partitions, retention_ms) in topics.items():
            if name in existing:
                log.info("kafka_topic_exists", topic=name)
                continue
            new_topics.append(
                NewTopic(
                    name=name,
                    num_partitions=partitions,
                    replication_factor=SETTINGS.kafka_replication_factor,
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
                log.warning("create_topics_raised", error=str(exc))
        # Re-verify.
        final = set(await admin.list_topics())
        missing = set(topics) - final
        if missing:
            raise RuntimeError(f"Kafka topics missing after creation: {missing}")
        log.info("kafka_topics_ready", topics=sorted(topics))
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
        log.warning("langgraph_checkpointer_unavailable")
        return False

    try:
        async with AsyncPostgresSaver.from_conn_string(_plain_pg_url()) as saver:
            await saver.setup()
        log.info("langgraph_checkpointer_ready")
        return True
    except Exception as exc:  # noqa: BLE001
        log.warning("langgraph_checkpointer_skipped", error=str(exc))
        return False


# ------------------------------------------------------------ 6. seed users

def seed_rbac_users() -> None:
    import psycopg

    conn = psycopg.connect(_pg_dsn(), connect_timeout=5)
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
                        (
                            email,
                            hash_password(SETTINGS.seed_dev_password),
                            full_name,
                            role,
                        ),
                    )
                cur.execute("SELECT email, role FROM users ORDER BY email")
                seeded = cur.fetchall()
        log.info("rbac_seed_users_present", users=seeded)
    finally:
        conn.close()


# ------------------------------------------------------------------- main

async def main_async() -> int:
    log.info("migration_started")
    wait_for_postgres()
    wait_for_cassandra()
    await wait_for_kafka()
    try:
        await wait_for_redis()
    except TimeoutError as exc:
        log.warning("redis_unavailable_for_migration", error=str(exc))

    run_alembic_upgrade()
    apply_cassandra_cql()
    await create_kafka_topics()
    await setup_langgraph_checkpointer()
    if SETTINGS.seed_demo_users:
        await asyncio.to_thread(seed_rbac_users)
    else:
        log.info("rbac_seed_skipped")

    log.info("migration_complete")
    return 0


def main() -> int:
    try:
        return asyncio.run(main_async())
    except Exception as exc:  # noqa: BLE001
        log.error("migration_failed", error=str(exc), exc_info=True)
        return 1


if __name__ == "__main__":
    raise SystemExit(main())
