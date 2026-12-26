#!/usr/bin/env python3
"""Configurable telemetry replay producer for Early Signal (HoH v2).

Streams ``pipeline/pre_delinquency_dataset.csv`` rows into Kafka as canonical
``TelemetryEvent`` envelopes on ``telemetry.weekly.raw`` (partition key
``customer_id``), with:

* env/CLI configuration (``KAFKA_BOOTSTRAP_SERVERS``, rate, batch size, limit);
* optional test-only held-out customer selection (``--held-out`` / env
  ``REPLAY_HELD_OUT_CUSTOMERS``) so demo replays never leak training customers;
* atomic Redis ``SADD`` dedup (``customer_id:observation_week``) so a restart
  never re-emits an already-produced week - if Redis is unavailable the
  producer degrades to "no dedup" with a loud warning, never to wrong data;
* a fresh ``correlation_id`` per event propagated in Kafka headers;
* clean producer/consumer close in ``finally`` and graceful Ctrl+C/SIGTERM.

Usage::

    python3 scripts/replay_producer.py --limit 500 --rate 25
    python3 scripts/replay_producer.py --held-out 25 --batch-size 50
    KAFKA_BOOTSTRAP_SERVERS=localhost:9093 python3 scripts/replay_producer.py
"""

from __future__ import annotations

import argparse
import asyncio
import csv
import json
import os
import signal
import sys
import time
import uuid
from datetime import date, datetime, timezone
from pathlib import Path
from typing import Any, Iterable, Mapping, Sequence

REPO_ROOT = Path(__file__).resolve().parents[1]
if str(REPO_ROOT) not in sys.path:
    sys.path.insert(0, str(REPO_ROOT))

from src.streaming import _deps  # noqa: E402
from src.streaming.kafka_base import IdempotentProducer, serialize_value  # noqa: E402

DEFAULT_CSV = REPO_ROOT / "pipeline" / "pre_delinquency_dataset.csv"
DEFAULT_TOPIC = _deps.TOPIC_TELEMETRY
DEFAULT_DEDUP_KEY = "replay:producer:sent"
LABEL_COLUMN = "will_default_next_2_4_weeks"

STRING_COLUMNS = {
    "customer_id",
    "observation_week",
    "customer_segment",
    "geography_zone",
    "product_type",
    "shock_type",
}

INT_COLUMNS = {
    "age",
    "account_vintage_months",
    "savings_withdrawal_count",
    "num_bills_paid_late_last_4w",
    "upi_to_lending_apps_count",
    "auto_debit_failures",
    "credit_inquiries_last_30d",
    "paying_minimum_only_flag",
    "mobile_app_logins",
    "financial_stress_queries",
    "customer_service_calls",
    "emi_due_this_week",
    "emi_paid_flag",
    "emi_bounced_flag",
    "missed_emi_count_rolling",
    "external_shock_flag",
}


def _log(level: str, event: str, **fields: Any) -> None:
    payload = {"level": level, "event": event, "ts": _deps.utcnow().isoformat()}
    payload.update(_deps.jsonable(fields))
    print(json.dumps(payload, ensure_ascii=False), file=sys.stderr, flush=True)


def _env_int(name: str, default: int) -> int:
    try:
        return int(os.getenv(name, str(default)))
    except ValueError:
        return default


def _env_float(name: str, default: float) -> float:
    try:
        return float(os.getenv(name, str(default)))
    except ValueError:
        return default


def _convert_value(column: str, raw: str | None) -> Any:
    if raw is None or raw == "":
        return None
    if column in STRING_COLUMNS:
        return raw
    text = raw.strip()
    if column in INT_COLUMNS:
        try:
            return int(float(text))
        except ValueError:
            return None
    try:
        return float(text)
    except ValueError:
        return raw


def build_record(row: Mapping[str, str]) -> dict[str, Any]:
    """Convert one CSV row into a canonical ``TelemetryRecord46`` mapping.

    The optional supervised label is carried on the wire (the model contract
    marks it as training/replay-only) so replay stays schema-identical to the
    dataset; ``week_idx`` is deliberately absent because Cassandra derives the
    per-customer sequence index from the causal window.
    """
    return {
        column: _convert_value(column, value)
        for column, value in row.items()
        if column
    }


def build_telemetry_event(record: Mapping[str, Any], correlation_id: str) -> Any:
    fields = {
        "event_id": _deps.new_id(),
        "correlation_id": correlation_id,
        "ingested_at": _deps.utcnow(),
        "record": dict(record),
    }
    return _deps.build_event("TelemetryEvent", fields)


def _select_held_out(csv_path: Path, count: int) -> set[str]:
    """Return the last ``count`` distinct customer ids (deterministic split)."""
    seen: list[str] = []
    seen_set: set[str] = set()
    with csv_path.open(newline="", encoding="utf-8") as handle:
        reader = csv.DictReader(handle)
        for row in reader:
            customer_id = row.get("customer_id")
            if customer_id and customer_id not in seen_set:
                seen_set.add(customer_id)
                seen.append(customer_id)
    if count <= 0:
        return set()
    return set(seen[-count:])


def _resolve_customers(args: argparse.Namespace, csv_path: Path) -> set[str] | None:
    selected: set[str] = set()
    env_customers = os.getenv("REPLAY_HELD_OUT_CUSTOMERS", "").strip()
    if env_customers:
        selected.update(item.strip() for item in env_customers.split(",") if item.strip())
    if args.customers:
        selected.update(
            item.strip() for item in args.customers.split(",") if item.strip()
        )
    if args.held_out > 0:
        selected.update(_select_held_out(csv_path, args.held_out))
    return selected or None


class RedisDedup:
    """Atomic ``SADD`` dedup with a loud, safe degradation path."""

    def __init__(self, url: str, key: str, ttl: int, enabled: bool = True) -> None:
        self._url = url
        self._key = key
        self._ttl = ttl
        self._enabled = enabled
        self._client: Any | None = None
        self._warned = False

    def _connect(self) -> Any | None:
        if not self._enabled:
            return None
        if self._client is not None:
            return self._client
        try:
            import redis

            self._client = redis.Redis.from_url(
                self._url, decode_responses=True, socket_timeout=2
            )
            self._client.ping()
            _log("info", "redis_dedup_connected", url=self._url, key=self._key)
        except Exception as exc:  # noqa: BLE001 - dedup is optional
            if not self._warned:
                _log(
                    "warning",
                    "redis_dedup_unavailable",
                    error=str(exc),
                    note="continuing without replay dedup",
                )
                self._warned = True
            self._client = None
            self._enabled = False
        return self._client

    def claim(self, customer_id: str, observation_week: str) -> bool:
        """Return ``True`` when this customer-week has not been produced yet."""
        client = self._connect()
        if client is None:
            return True
        try:
            added = client.sadd(self._key, f"{customer_id}:{observation_week}")
            if self._ttl > 0:
                client.expire(self._key, self._ttl)
            return bool(added)
        except Exception as exc:  # noqa: BLE001
            _log("warning", "redis_dedup_failed", error=str(exc))
            return True

    def release(self, customer_id: str, observation_week: str) -> None:
        """Undo a claim when production failed, so a retry is not lost."""
        client = self._client
        if client is None:
            return
        try:
            client.srem(self._key, f"{customer_id}:{observation_week}")
        except Exception:  # noqa: BLE001 - best effort
            pass

    def close(self) -> None:
        if self._client is not None:
            try:
                self._client.close()
            except Exception:  # noqa: BLE001
                pass
            self._client = None


def _within_week_range(
    week: date | None, start: date | None, end: date | None
) -> bool:
    if week is None:
        return start is None and end is None
    if start is not None and week < start:
        return False
    if end is not None and week > end:
        return False
    return True


async def replay(args: argparse.Namespace) -> int:
    csv_path = Path(args.csv).expanduser().resolve()
    if not csv_path.exists():
        _log("error", "csv_not_found", path=str(csv_path))
        return 2
    customers = _resolve_customers(args, csv_path)
    start_week = _deps.parse_date(args.start_week)
    end_week = _deps.parse_date(args.end_week)
    dedup = RedisDedup(
        args.redis_url, args.dedup_key, args.dedup_ttl, enabled=not args.no_dedup
    )
    producer = IdempotentProducer(
        args.bootstrap_servers,
        client_id="early-signal-replay-producer",
        linger_ms=args.linger_ms,
    )
    stats = {"sent": 0, "skipped_dedup": 0, "filtered": 0, "failed": 0, "weeks": 0}
    stop = asyncio.Event()
    loop = asyncio.get_running_loop()
    for sig in (signal.SIGINT, signal.SIGTERM):
        try:
            loop.add_signal_handler(sig, stop.set)
        except (NotImplementedError, RuntimeError):
            pass

    started_at = time.monotonic()
    next_at = time.monotonic()
    interval = 1.0 / args.rate if args.rate > 0 else 0.0
    batch: list[tuple[Mapping[str, Any], str, str]] = []

    async def flush_batch() -> None:
        nonlocal next_at
        if not batch:
            return
        if args.dry_run:
            stats["sent"] += len(batch)
            batch.clear()
            return
        results = await asyncio.gather(
            *[
                producer.send(
                    args.topic,
                    value=serialize_value(payload),
                    key=customer_id.encode("utf-8"),
                    headers=[
                        ("correlation_id", correlation_id.encode("utf-8")),
                        ("event_type", b"telemetry.weekly"),
                        ("schema_version", _deps.SCHEMA_VERSION.encode("utf-8")),
                    ],
                )
                for payload, customer_id, correlation_id, _member in batch
            ],
            return_exceptions=True,
        )
        for (payload, customer_id, correlation_id, member), result in zip(batch, results):
            if isinstance(result, BaseException):
                stats["failed"] += 1
                dedup.release(customer_id, member)
                _log(
                    "error",
                    "produce_failed",
                    customer_id=customer_id,
                    error=repr(result),
                )
            else:
                stats["sent"] += 1
        batch.clear()
        if interval:
            next_at += len(results) * interval
            delay = next_at - time.monotonic()
            if delay > 0:
                await asyncio.sleep(delay)

    try:
        if not args.dry_run:
            await producer.start()
        with csv_path.open(newline="", encoding="utf-8") as handle:
            reader = csv.DictReader(handle)
            for row in reader:
                if stop.is_set():
                    break
                if args.limit and stats["weeks"] >= args.limit:
                    break
                customer_id = row.get("customer_id") or ""
                week_text = row.get("observation_week") or ""
                if not customer_id or not week_text:
                    stats["filtered"] += 1
                    continue
                if customers is not None and customer_id not in customers:
                    stats["filtered"] += 1
                    continue
                week = _deps.parse_date(week_text)
                if not _within_week_range(week, start_week, end_week):
                    stats["filtered"] += 1
                    continue
                if not dedup.claim(customer_id, week_text):
                    stats["skipped_dedup"] += 1
                    continue
                record = build_record(row)
                correlation_id = (
                    f"{args.correlation_id}:{customer_id}:{week_text}"
                    if args.correlation_id
                    else str(uuid.uuid4())
                )
                payload = build_telemetry_event(record, correlation_id)
                if hasattr(payload, "model_dump"):
                    payload = payload.model_dump()
                elif not isinstance(payload, Mapping):
                    payload = _deps.to_mapping(payload)
                batch.append((payload, customer_id, correlation_id, week_text))
                stats["weeks"] += 1
                if len(batch) >= max(1, args.batch_size):
                    await flush_batch()
                if args.log_every and stats["sent"] and stats["sent"] % args.log_every == 0:
                    _log(
                        "info",
                        "replay_progress",
                        sent=stats["sent"],
                        skipped_dedup=stats["skipped_dedup"],
                        filtered=stats["filtered"],
                        elapsed_s=round(time.monotonic() - started_at, 1),
                    )
        await flush_batch()
    finally:
        if not args.dry_run:
            try:
                await producer.flush()
            finally:
                await producer.stop()
        dedup.close()
        elapsed = max(1e-6, time.monotonic() - started_at)
        _log(
            "info",
            "replay_finished",
            sent=stats["sent"],
            skipped_dedup=stats["skipped_dedup"],
            filtered=stats["filtered"],
            failed=stats["failed"],
            topic=args.topic,
            rate=args.rate,
            duration_s=round(elapsed, 2),
            events_per_sec=round(stats["sent"] / elapsed, 2),
            dry_run=args.dry_run,
        )
    return 0 if stats["failed"] == 0 else 1


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        description="Replay pre-delinquency weekly telemetry into Kafka."
    )
    parser.add_argument(
        "--csv",
        default=os.getenv("REPLAY_CSV", str(DEFAULT_CSV)),
        help="CSV dataset path (env REPLAY_CSV).",
    )
    parser.add_argument(
        "--bootstrap-servers",
        default=os.getenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:9093"),
        help="Kafka bootstrap servers (env KAFKA_BOOTSTRAP_SERVERS).",
    )
    parser.add_argument(
        "--topic",
        default=os.getenv("KAFKA_TELEMETRY_TOPIC", DEFAULT_TOPIC),
        help="Target topic (env KAFKA_TELEMETRY_TOPIC).",
    )
    parser.add_argument(
        "--rate",
        type=float,
        default=_env_float("REPLAY_RATE", 20.0),
        help="Events per second; 0 disables throttling (env REPLAY_RATE).",
    )
    parser.add_argument(
        "--batch-size",
        type=int,
        default=_env_int("REPLAY_BATCH_SIZE", 25),
        help="Events produced per awaiting batch (env REPLAY_BATCH_SIZE).",
    )
    parser.add_argument(
        "--limit",
        type=int,
        default=_env_int("REPLAY_LIMIT", 0),
        help="Maximum events to produce; 0 means all (env REPLAY_LIMIT).",
    )
    parser.add_argument(
        "--customers",
        default=os.getenv("REPLAY_CUSTOMERS", ""),
        help="Comma-separated customer_id allowlist.",
    )
    parser.add_argument(
        "--held-out",
        type=int,
        default=_env_int("REPLAY_HELD_OUT_COUNT", 0),
        help="Produce only the last N distinct customer ids (test-only set).",
    )
    parser.add_argument(
        "--start-week", default=os.getenv("REPLAY_START_WEEK", ""), help="ISO date."
    )
    parser.add_argument(
        "--end-week", default=os.getenv("REPLAY_END_WEEK", ""), help="ISO date."
    )
    parser.add_argument(
        "--redis-url",
        default=os.getenv("REDIS_URL", "redis://localhost:6379/0"),
        help="Redis URL for atomic SADD dedup (env REDIS_URL).",
    )
    parser.add_argument(
        "--dedup-key",
        default=os.getenv("REPLAY_DEDUP_KEY", DEFAULT_DEDUP_KEY),
        help="Redis set used for customer-week dedup.",
    )
    parser.add_argument(
        "--dedup-ttl",
        type=int,
        default=_env_int("REPLAY_DEDUP_TTL", 7 * 24 * 3600),
        help="Dedup set TTL in seconds (env REPLAY_DEDUP_TTL).",
    )
    parser.add_argument(
        "--no-dedup",
        action="store_true",
        default=os.getenv("REPLAY_NO_DEDUP", "").lower() in {"1", "true", "yes"},
        help="Disable Redis dedup entirely.",
    )
    parser.add_argument("--dry-run", action="store_true", help="Do not contact Kafka.")
    parser.add_argument(
        "--correlation-id",
        default=os.getenv("REPLAY_CORRELATION_ID", ""),
        help="Optional deterministic correlation-id prefix.",
    )
    parser.add_argument(
        "--linger-ms", type=int, default=_env_int("KAFKA_PRODUCER_LINGER_MS", 10)
    )
    parser.add_argument(
        "--log-every", type=int, default=_env_int("REPLAY_LOG_EVERY", 500)
    )
    return parser


def main(argv: Sequence[str] | None = None) -> int:
    args = build_parser().parse_args(argv)
    if args.batch_size < 1:
        args.batch_size = 1
    _log(
        "info",
        "replay_starting",
        csv=args.csv,
        bootstrap_servers=args.bootstrap_servers,
        topic=args.topic,
        rate=args.rate,
        limit=args.limit,
        held_out=args.held_out,
    )
    try:
        return asyncio.run(replay(args))
    except KeyboardInterrupt:  # pragma: no cover - interactive stop
        _log("info", "replay_interrupted")
        return 130


if __name__ == "__main__":
    raise SystemExit(main())
