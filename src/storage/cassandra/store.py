"""CassandraStore — process-wide singleton session + prepared statements (LLD §3.2).

Contract:
- Connection is created lazily on first use (importing this module never connects).
- ZERO DDL at runtime (schema lives in migrations/001_init.cql, applied by scripts/migrate.py).
- ZERO f-string CQL — every statement is prepared once with bound parameters.
- fetch_latest_window() returns a chronological ASC pandas DataFrame with the exact
  column names the EWS `ScorerService` / `ews.features` pipeline expects
  (identical to the delinquency-ews CSV header).
"""

from __future__ import annotations

import json
import logging
import os
import threading
from datetime import date, datetime, timezone
from typing import Any, Iterable, Sequence

import pandas as pd

logger = logging.getLogger(__name__)

# ---------------------------------------------------------------------------
# Settings resolution: prefer src.core.config (foundation worker), else env.
# ---------------------------------------------------------------------------


def _setting(*names: str, default: Any = None) -> Any:
    """Read a setting. Explicit OS env wins; then src.core.config; then default."""
    for name in names:
        env_value = os.environ.get(name.upper())
        if env_value is not None and env_value != "":
            return env_value
    for name in names:
        try:  # pragma: no cover - depends on concurrent foundation worker
            from src.core.config import get_settings  # type: ignore[attr-defined]

            settings = get_settings()
            value = getattr(settings, name, None)
            if value is not None:
                return value
        except Exception:  # noqa: BLE001 - settings module may not exist yet
            pass
    return default


def _parse_hosts(raw: Any) -> list[str]:
    if isinstance(raw, (list, tuple, set)):
        return [str(h).strip() for h in raw if str(h).strip()]
    text = str(raw).strip()
    if text.startswith("["):
        try:
            parsed = json.loads(text)
        except json.JSONDecodeError:
            parsed = None
        if isinstance(parsed, list):
            return [str(h).strip() for h in parsed if str(h).strip()]
    return [h.strip() for h in text.split(",") if h.strip()]


# ---------------------------------------------------------------------------
# Exact column contract — matches migrations/001_init.cql AND the EWS CSV header.
# ---------------------------------------------------------------------------

STATIC_COLUMNS: tuple[str, ...] = (
    "age",
    "customer_segment",
    "geography_zone",
    "product_type",
    "account_vintage_months",
    "emi_to_income_ratio",
    "monthly_income_inr",
    "emi_amount_inr",
)

BEHAVIOURAL_COLUMNS: tuple[str, ...] = (
    "salary_delay_days",
    "salary_drop_pct",
    "avg_daily_balance_inr",
    "balance_trend_pct",
    "net_cashflow_ratio",
    "savings_drawdown_pct",
    "savings_withdrawal_count",
    "utility_payment_delay_days",
    "num_bills_paid_late_last_4w",
    "discretionary_spend_inr",
    "discretionary_vs_4w_avg_pct",
    "gambling_lottery_spend_inr",
    "gambling_4w_change_pct",
    "upi_to_lending_apps_count",
    "upi_to_lending_apps_amount_inr",
    "atm_vs_4w_avg_pct",
    "auto_debit_failures",
    "credit_card_utilization_pct",
    "credit_inquiries_last_30d",
    "paying_minimum_only_flag",
    "mobile_app_logins",
    "financial_stress_queries",
    "customer_service_calls",
    "emi_due_this_week",
    "available_funds_inr",
    "emi_paid_flag",
    "emi_bounced_flag",
    "missed_emi_count_rolling",
    "balance_velocity",
    "salary_delay_delta",
    "discretionary_velocity",
    "upi_lending_delta",
    "savings_drawdown_velocity",
    "external_shock_flag",
    "shock_type",
)

SNAPSHOT_COLUMNS: tuple[str, ...] = (
    "customer_id",
    "observation_week",
    "week_idx",
    *STATIC_COLUMNS,
    *BEHAVIOURAL_COLUMNS,
    "ingested_at",
)

# Columns returned by fetch_latest_window (everything EWS needs, keyed by week).
WINDOW_COLUMNS: tuple[str, ...] = (
    "observation_week",
    "week_idx",
    *STATIC_COLUMNS,
    *BEHAVIOURAL_COLUMNS,
)


class CassandraStore:
    """Singleton Cassandra access object. Use :func:`get_cassandra_store`."""

    _instance: "CassandraStore | None" = None
    _instance_lock = threading.Lock()

    def __init__(
        self,
        contact_points: Sequence[str] | str | None = None,
        port: int | None = None,
        keyspace: str | None = None,
    ) -> None:
        if contact_points is None:
            raw = _setting("CASSANDRA_CONTACT_POINTS", "CASSANDRA_HOSTS", "cassandra_contact_points", "cassandra_hosts", default="cassandra")
            contact_points = _parse_hosts(raw)
        if isinstance(contact_points, str):
            contact_points = [h.strip() for h in contact_points.split(",") if h.strip()]
        if port is None:
            port = int(_setting("cassandra_port", "CASSANDRA_PORT", default=9042))
        if keyspace is None:
            keyspace = str(_setting("cassandra_keyspace", "CASSANDRA_KEYSPACE", default="predelinquency"))

        self.contact_points: list[str] = list(contact_points)
        self.port: int = int(port)
        self.keyspace: str = keyspace

        self._cluster: Any = None
        self._session: Any = None
        self._prepared: dict[str, Any] = {}
        self._connect_lock = threading.Lock()

    # ------------------------------------------------------------------ init
    def _ensure_session(self) -> Any:
        """Lazily connect. Safe to call concurrently (double-checked locking)."""
        if self._session is not None:
            return self._session
        with self._connect_lock:
            if self._session is not None:
                return self._session
            from cassandra.cluster import Cluster
            from cassandra.policies import DCAwareRoundRobinPolicy, TokenAwarePolicy

            self._cluster = Cluster(
                contact_points=self.contact_points,
                port=self.port,
                load_balancing_policy=TokenAwarePolicy(DCAwareRoundRobinPolicy(local_dc="datacenter1")),
                protocol_version=4,
            )
            self._session = self._cluster.connect(self.keyspace)
            self._prepare_statements()
            logger.info("Cassandra connected: %s:%s keyspace=%s", self.contact_points, self.port, self.keyspace)
            return self._session

    def _prepare_statements(self) -> None:
        """All CQL lives here, prepared exactly once. No DDL, no f-strings."""
        session = self._session

        self._prepared["upsert_snapshot"] = session.prepare(
            "INSERT INTO weekly_feature_snapshots ("
            + ", ".join(SNAPSHOT_COLUMNS)
            + ") VALUES (" + ", ".join(["?"] * len(SNAPSHOT_COLUMNS)) + ")"
        )

        self._prepared["latest_window"] = session.prepare(
            "SELECT " + ", ".join(WINDOW_COLUMNS)
            + " FROM weekly_feature_snapshots WHERE customer_id = ? LIMIT ?"
        )

        self._prepared["latest_window_causal"] = session.prepare(
            "SELECT " + ", ".join(WINDOW_COLUMNS)
            + " FROM weekly_feature_snapshots WHERE customer_id = ? AND observation_week <= ? LIMIT ?"
        )

        self._prepared["insert_score_trace"] = session.prepare(
            "INSERT INTO score_traces_by_customer "
            "(customer_id, observation_week, scored_at, model_version, total_ms, stages_json, attention_weights_json) "
            "VALUES (?, ?, ?, ?, ?, ?, ?)"
        )

        self._prepared["select_score_traces"] = session.prepare(
            "SELECT customer_id, observation_week, scored_at, model_version, total_ms, "
            "stages_json, attention_weights_json FROM score_traces_by_customer "
            "WHERE customer_id = ? LIMIT ?"
        )

        self._prepared["insert_raw_txn"] = session.prepare(
            "INSERT INTO raw_transactions_by_customer "
            "(customer_id, txn_timestamp, txn_id, merchant, mcc, amount_inr, category, classification_source, confidence) "
            "VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)"
        )

    # ----------------------------------------------------------- snapshots
    def upsert_weekly_snapshot(self, record: dict) -> None:
        """Idempotent UPSERT of one weekly feature snapshot (PK: customer_id, observation_week)."""
        session = self._ensure_session()
        row = self._coerce_snapshot_row(record)
        session.execute(self._prepared["upsert_snapshot"].bind(row))

    @staticmethod
    def _coerce_snapshot_row(record: dict) -> list[Any]:
        """Coerce a telemetry dict into the ordered bound-statement row."""
        row: list[Any] = []
        for col in SNAPSHOT_COLUMNS:
            value = record.get(col)
            if col == "observation_week":
                value = CassandraStore._to_date(value)
            elif col == "ingested_at":
                value = CassandraStore._to_datetime(value) or datetime.now(timezone.utc)
            elif col == "customer_id":
                value = str(value)
            row.append(value)
        return row

    @staticmethod
    def _to_date(value: Any) -> date | None:
        if value is None:
            return None
        if isinstance(value, datetime):
            return value.date()
        if isinstance(value, date):
            return value
        return date.fromisoformat(str(value)[:10])

    @staticmethod
    def _to_datetime(value: Any) -> datetime | None:
        if value is None:
            return None
        if isinstance(value, datetime):
            return value if value.tzinfo else value.replace(tzinfo=timezone.utc)
        if isinstance(value, date):
            return datetime(value.year, value.month, value.day, tzinfo=timezone.utc)
        return datetime.fromisoformat(str(value).replace("Z", "+00:00"))

    # --------------------------------------------------------------- reads
    def fetch_latest_window(
        self,
        customer_id: str,
        up_to_week: date | None = None,
        limit: int = 12,
    ) -> pd.DataFrame:
        """Causal 12-week window read for the EWS scorer.

        Uses the DESC clustering order for an O(1) single-partition seek, then
        reverses rows into chronological ASC order. When ``up_to_week`` is given,
        only weeks strictly ``<= up_to_week`` are returned (no future leakage).
        """
        session = self._ensure_session()
        if up_to_week is not None:
            rows = session.execute(
                self._prepared["latest_window_causal"].bind(
                    (str(customer_id), self._to_date(up_to_week), int(limit))
                )
            ).all()
        else:
            rows = session.execute(
                self._prepared["latest_window"].bind((str(customer_id), int(limit)))
            ).all()

        records = [r._asdict() if hasattr(r, "_asdict") else dict(r) for r in rows]
        if not records:
            return pd.DataFrame(columns=list(WINDOW_COLUMNS))

        # DESC on disk -> chronological ASC for the sequence model.
        records.reverse()
        df = pd.DataFrame.from_records(records, columns=list(WINDOW_COLUMNS))
        # cassandra.util.Date -> python datetime.date (EWS contract)
        df["observation_week"] = df["observation_week"].map(self._to_date)
        if "week_idx" in df.columns:
            df["week_idx"] = df["week_idx"].astype("Int64")
        return df.sort_values("observation_week").reset_index(drop=True)

    # --------------------------------------------------------------- traces
    def insert_score_trace(
        self,
        customer_id: str,
        observation_week: date,
        scored_at: datetime,
        model_version: str,
        total_ms: float,
        stages: Iterable[dict] | list | dict,
        attention_weights: Any,
    ) -> None:
        """Insert an 11-stage timing/attribution trace (TTL 90 days via table default)."""
        session = self._ensure_session()
        stages_json = json.dumps(stages, default=str)
        attention_json = json.dumps(attention_weights, default=str)
        session.execute(
            self._prepared["insert_score_trace"].bind(
                (
                    str(customer_id),
                    self._to_date(observation_week),
                    self._to_datetime(scored_at) or datetime.now(timezone.utc),
                    str(model_version),
                    float(total_ms),
                    stages_json,
                    attention_json,
                )
            )
        )

    def fetch_score_traces(self, customer_id: str, limit: int = 24) -> list[dict]:
        """Read persisted score traces (newest first) with decoded JSON fields."""
        session = self._ensure_session()
        rows = session.execute(
            self._prepared["select_score_traces"].bind((str(customer_id), int(limit)))
        ).all()
        traces: list[dict] = []
        for row in rows:
            record = row._asdict() if hasattr(row, "_asdict") else dict(row)
            for key, decoded_key in (
                ("stages_json", "stages"),
                ("attention_weights_json", "attention_weights"),
            ):
                raw = record.pop(key, None)
                if raw is None:
                    record[decoded_key] = None
                    continue
                try:
                    record[decoded_key] = json.loads(raw)
                except (TypeError, json.JSONDecodeError):
                    record[decoded_key] = raw
            record["observation_week"] = self._to_date(record.get("observation_week"))
            record["scored_at"] = self._to_datetime(record.get("scored_at"))
            traces.append(record)
        return traces

    def insert_raw_transactions(self, customer_id: str, txns: Iterable[dict]) -> int:
        """Batch-insert raw transactions (TTL 90 days). Returns the count inserted."""
        session = self._ensure_session()
        from cassandra.query import BatchStatement  # local import: only on use

        batch = BatchStatement()
        count = 0
        for txn in txns:
            ts = self._to_datetime(txn.get("txn_timestamp")) or datetime.now(timezone.utc)
            batch.add(
                self._prepared["insert_raw_txn"],
                (
                    str(customer_id),
                    ts,
                    str(txn.get("txn_id")),
                    txn.get("merchant"),
                    str(txn.get("mcc")) if txn.get("mcc") is not None else None,
                    float(txn["amount_inr"]) if txn.get("amount_inr") is not None else None,
                    txn.get("category"),
                    txn.get("classification_source"),
                    float(txn["confidence"]) if txn.get("confidence") is not None else None,
                ),
            )
            count += 1
        if count:
            session.execute(batch)
        return count

    # -------------------------------------------------------------- health
    def ping(self) -> bool:
        """Cheap liveness check (SELECT from system.local). Never connects DDL."""
        try:
            session = self._ensure_session()
            return bool(session.execute("SELECT release_version FROM system.local").one())
        except Exception as exc:  # noqa: BLE001 - health probes must not raise
            logger.warning("Cassandra ping failed: %s", exc)
            return False

    def close(self) -> None:
        with self._connect_lock:
            if self._cluster is not None:
                try:
                    self._cluster.shutdown()
                except Exception:  # noqa: BLE001
                    pass
            self._cluster = None
            self._session = None
            self._prepared.clear()

    # ---------------------------------------------------------- singleton
    @classmethod
    def get_instance(cls) -> "CassandraStore":
        with cls._instance_lock:
            if cls._instance is None:
                cls._instance = cls()
            return cls._instance


def get_cassandra_store() -> CassandraStore:
    """Lazily-constructed process-wide singleton (never connects at import)."""
    return CassandraStore.get_instance()
