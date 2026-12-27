"""Kafka primitives shared by the Early Signal worker tier.

Design guarantees (docs/HLD.md sections 2-3, docs/LLD.md section 2.2):

* ``IdempotentProducer`` wraps ``AIOKafkaProducer`` with ``acks="all"`` and
  ``enable_idempotence=True`` so broker-side duplicate suppression works.
* ``KafkaWorker`` consumes with ``enable_auto_commit=False`` and commits an
  offset only after the handler (or the DLQ publish for a poison pill) has
  succeeded.
* One poll batch is processed per ``(topic, partition)`` group: messages inside
  a partition stay strictly ordered while partitions run concurrently under a
  semaphore sized by ``KAFKA_MAX_CONCURRENT_BATCHES`` (default 8). Each
  partition commits its own prefix offset as soon as its work is durable.
* Produced records are pipelined - only the broker-ack future is collected
  while handling - and every collected ack is awaited (logged + re-raised on
  failure) before the offset of the record that produced it is committed.
* Transient failures are retried three times with exponential backoff; once
  exhausted, the message is published to ``predelinquency.dlq`` as a
  ``DLQEnvelope`` and its offset is committed so the partition never stalls.
* ``correlation_id`` is read from Kafka headers, bound to structured logging
  and propagated onto every produced message.
* ``SIGTERM``/``SIGINT`` stop polling, drain the in-flight message, commit and
  flush before closing.
* Topics are **never** created, deleted or recreated here; that belongs to
  ``scripts/migrate.py``.
"""

from __future__ import annotations

import abc
import asyncio
import contextlib
import contextvars
import inspect
import json
import random
import signal
import time
import uuid
from collections import namedtuple
from dataclasses import dataclass, field
from datetime import datetime
from typing import Any, Callable, Iterable, Mapping, Sequence

from src.core.config import Settings, get_settings
from src.core.logging import (
    bind_correlation_id_token,
    ensure_correlation_id,
    get_correlation_id,
    get_logger,
    normalize_correlation_id,
    reset_correlation_id,
)
from src.core.metrics import (
    metrics_content_type,
    metrics_payload,
    observe_kafka_processing,
    record_dlq_event,
    record_kafka_commit_failure,
    record_kafka_consumer_reconnect,
    record_kafka_consumed,
    record_kafka_dlq_publish_failure,
    record_kafka_poll_failure,
    record_kafka_handler_failure,
    record_kafka_produced,
    record_retry,
)
from src.core.utils import json_dumps, new_id, utcnow
from src.domain.events import DLQEnvelope, EVENT_TYPE_DLQ, SCHEMA_VERSION

try:  # aiokafka is imported lazily at worker start; this keeps module import cheap
    from aiokafka import AIOKafkaConsumer, AIOKafkaProducer
    from aiokafka.structs import OffsetAndMetadata, TopicPartition

    AIOKAFKA_AVAILABLE = True
except Exception:  # pragma: no cover - exercised when aiokafka is absent
    AIOKafkaConsumer = None  # type: ignore[assignment]
    AIOKafkaProducer = None  # type: ignore[assignment]
    TopicPartition = namedtuple("TopicPartition", "topic partition")  # type: ignore[misc]
    OffsetAndMetadata = namedtuple("OffsetAndMetadata", "offset metadata")  # type: ignore[misc]
    AIOKAFKA_AVAILABLE = False


DEFAULT_CORRELATION_HEADER = "correlation_id"
DEFAULT_SCHEMA_VERSION = SCHEMA_VERSION

#: Per-message bucket of broker-ack futures produced while handling one record.
#: Each partition task binds its own list so acks can be awaited (and failures
#: surfaced) before that partition's offset commit, while sends across records
#: stay pipelined instead of being acknowledged one at a time.
_PRODUCED_FUTURES: contextvars.ContextVar[list[Any] | None] = contextvars.ContextVar(
    "early_signal_produced_futures", default=None
)


def _ack_future(result: Any) -> Any | None:
    """Return an awaitable broker-ack future, or ``None`` for inline fakes."""
    if result is None:
        return None
    if inspect.isawaitable(result):
        return result
    return None


def topic_partition(topic: str, partition: int) -> Any:
    return TopicPartition(topic, partition)


def offset_and_metadata(offset: int, metadata: str = "") -> Any:
    return OffsetAndMetadata(offset, metadata)


class NonRetryableError(Exception):
    """Raised by handlers for deterministic failures (bad payload, config)."""


class RetryPolicy:
    """Three-attempt exponential backoff with optional jitter."""

    def __init__(
        self,
        attempts: int = 3,
        base_delay: float = 0.5,
        max_delay: float = 5.0,
        jitter: bool = True,
    ) -> None:
        if attempts < 1:
            raise ValueError("attempts must be >= 1")
        self.attempts = int(attempts)
        self.base_delay = max(0.0, float(base_delay))
        self.max_delay = max(self.base_delay, float(max_delay))
        self.jitter = jitter

    def delay_for(self, failed_attempt: int) -> float:
        """Delay after the ``failed_attempt``-th failure (1-based)."""
        raw = self.base_delay * (2 ** max(0, failed_attempt - 1))
        delay = min(raw, self.max_delay)
        if self.jitter and delay > 0:
            delay *= 0.5 + (uuid.uuid4().int % 500) / 1000.0
        return delay

    @classmethod
    def from_settings(cls, settings: Settings) -> "RetryPolicy":
        return cls(
            attempts=settings.kafka_max_retry_attempts,
            base_delay=settings.kafka_retry_backoff_ms / 1000.0,
            max_delay=settings.kafka_retry_max_delay_ms / 1000.0,
        )


# ---------------------------------------------------------------------------
# Wire helpers
# ---------------------------------------------------------------------------
def serialize_value(value: Any) -> bytes:
    """Encode an event/dict as UTF-8 JSON bytes."""
    if isinstance(value, bytes):
        return value
    if isinstance(value, str):
        return value.encode("utf-8")
    if hasattr(value, "model_dump_json"):
        return value.model_dump_json().encode("utf-8")
    return json_dumps(value).encode("utf-8")


def build_headers(
    correlation_id: str | None = None,
    event_type: str | None = None,
    schema_version: str | None = DEFAULT_SCHEMA_VERSION,
    extra: Mapping[str, Any] | None = None,
) -> list[tuple[str, bytes]]:
    headers: list[tuple[str, bytes]] = []

    def add(name: str, value: Any) -> None:
        if value is None:
            return
        headers.append((name, str(value).encode("utf-8")))

    add(DEFAULT_CORRELATION_HEADER, correlation_id)
    add("event_type", event_type)
    add("schema_version", schema_version)
    for name, value in (extra or {}).items():
        add(str(name), value)
    return headers


def decode_headers(headers: Any) -> dict[str, str]:
    """Decode aiokafka ``list[tuple[str, bytes]]`` or a plain mapping."""
    decoded: dict[str, str] = {}
    if not headers:
        return decoded
    if isinstance(headers, Mapping):
        items: Iterable[tuple[Any, Any]] = headers.items()
    else:
        items = headers  # type: ignore[assignment]
    for name, value in items:
        key = name.decode("utf-8", "replace") if isinstance(name, bytes) else str(name)
        if isinstance(value, bytes):
            decoded[key] = value.decode("utf-8", "replace")
        else:
            decoded[key] = str(value)
    return decoded


def decode_value(raw: Any) -> Any:
    """Decode a Kafka payload into JSON primitives."""
    if raw is None:
        return None
    if isinstance(raw, (dict, list, int, float, bool)):
        return raw
    if isinstance(raw, bytes):
        raw = raw.decode("utf-8")
    if isinstance(raw, str):
        return json.loads(raw)
    raise NonRetryableError(f"unsupported Kafka payload type: {type(raw).__name__}")


@dataclass(slots=True)
class MessageContext:
    topic: str
    partition: int
    offset: int
    key: str | None = None
    headers: dict[str, str] = field(default_factory=dict)
    correlation_id: str | None = None
    timestamp: datetime | None = None
    raw_value: Any = None

    @property
    def customer_key(self) -> str | None:
        return self.key or self.headers.get("customer_id")


class IdempotentProducer:
    """Thin ``AIOKafkaProducer`` wrapper with at-least-once/idempotent safety."""

    def __init__(
        self,
        bootstrap_servers: str | None = None,
        *,
        client_id: str = "early-signal-producer",
        acks: str = "all",
        enable_idempotence: bool = True,
        retries: int = 5,
        linger_ms: int = 10,
        compression_type: str | None = None,
        producer: Any | None = None,
        settings: Settings | None = None,
        logger: Any | None = None,
    ) -> None:
        self._settings = settings or get_settings()
        self._bootstrap = bootstrap_servers or self._settings.kafka_bootstrap_servers
        self._client_id = client_id
        self._acks = acks
        self._enable_idempotence = enable_idempotence
        self._retries = retries
        self._linger_ms = linger_ms
        configured_compression = (
            self._settings.kafka_producer_compression_type
            if compression_type is None
            else compression_type
        )
        self._compression_type = (
            None
            if configured_compression in (None, "", "none")
            else configured_compression
        )
        self._producer = producer
        self._owns_producer = producer is None
        self._started = False
        self.log = logger or get_logger("early_signal.streaming.producer")

    @property
    def raw(self) -> Any:
        return self._producer

    @property
    def started(self) -> bool:
        return self._started

    async def start(self) -> "IdempotentProducer":
        if self._started:
            return self
        if self._producer is None:
            if not AIOKAFKA_AVAILABLE or AIOKafkaProducer is None:
                raise RuntimeError(
                    "aiokafka is required to start the Kafka producer; "
                    "install it with `python3 -m pip install aiokafka`"
                )
            kwargs: dict[str, Any] = {
                "bootstrap_servers": self._bootstrap,
                "client_id": self._client_id,
                "acks": self._acks,
                "enable_idempotence": self._enable_idempotence,
                "linger_ms": self._linger_ms,
            }
            if self._retries:
                # aiokafka has no producer-level ``retries`` kwarg; backoff drives its internal retry loop.
                kwargs["retry_backoff_ms"] = min(1000, 100 * (2 ** max(0, self._retries - 1)))
            if self._compression_type:
                kwargs["compression_type"] = self._compression_type
            kwargs.update(self._settings.kafka_security_kwargs)
            candidate = AIOKafkaProducer(**kwargs)
            try:
                await candidate.start()
            except BaseException:
                with contextlib.suppress(Exception):
                    await candidate.stop()
                raise
            self._producer = candidate
        else:
            await self._producer.start()
        self._started = True
        return self

    async def _ensure_started(self) -> None:
        if not self._started:
            await self.start()

    def _encode(
        self,
        value: Any,
        *,
        key: str | bytes | None,
        headers: Sequence[tuple[str, bytes]] | Mapping[str, Any] | None,
        correlation_id: str | None,
        event_type: str | None,
        schema_version: str | None,
    ) -> tuple[bytes, Any, list[tuple[str, bytes]]]:
        """Encode one record exactly once (payload + key + headers)."""
        payload = serialize_value(value)
        if headers is None:
            header_list = build_headers(
                normalize_correlation_id(correlation_id or get_correlation_id()),
                event_type,
                schema_version or DEFAULT_SCHEMA_VERSION,
            )
        elif isinstance(headers, Mapping):
            header_list = [
                (str(k), v if isinstance(v, bytes) else str(v).encode("utf-8"))
                for k, v in headers.items()
            ]
        else:
            header_list = list(headers)
        key_bytes = key.encode("utf-8") if isinstance(key, str) else key
        return payload, key_bytes, header_list

    async def send(
        self,
        topic: str,
        value: Any,
        *,
        key: str | bytes | None = None,
        headers: Sequence[tuple[str, bytes]] | Mapping[str, Any] | None = None,
        correlation_id: str | None = None,
        event_type: str | None = None,
        schema_version: str | None = None,
    ) -> Any:
        """Send one record and confirm delivery.

        Inside a worker poll batch the ack future is collected so sends pipeline
        and the offset commit waits for it; everywhere else (e.g. the ingest
        API) the ack is awaited here so "accepted" really means "broker has it".
        """
        result = await self.send_nowait(
            topic,
            value,
            key=key,
            headers=headers,
            correlation_id=correlation_id,
            event_type=event_type,
            schema_version=schema_version,
        )
        if _PRODUCED_FUTURES.get() is not None:
            return result
        pending = _ack_future(result)
        return await pending if pending is not None else result

    async def send_nowait(
        self,
        topic: str,
        value: Any,
        *,
        key: str | bytes | None = None,
        headers: Sequence[tuple[str, bytes]] | Mapping[str, Any] | None = None,
        correlation_id: str | None = None,
        event_type: str | None = None,
        schema_version: str | None = None,
    ) -> Any:
        """Pipelined send: enqueue and return the broker-ack future."""
        await self._ensure_started()
        payload, key_bytes, header_list = self._encode(
            value,
            key=key,
            headers=headers,
            correlation_id=correlation_id,
            event_type=event_type,
            schema_version=schema_version,
        )
        result = await self._producer.send(
            topic, value=payload, key=key_bytes, headers=header_list
        )
        record_kafka_produced(topic=topic)
        return result

    async def send_event(
        self,
        topic: str,
        event: Any,
        *,
        key: str | bytes | None = None,
        correlation_id: str | None = None,
        event_type: str | None = None,
        schema_version: str | None = None,
    ) -> Any:
        fields = event if isinstance(event, Mapping) else {}
        cid = ensure_correlation_id(
            correlation_id
            or get_correlation_id()
            or fields.get("correlation_id")
            or getattr(event, "correlation_id", None)
        )
        return await self.send(
            topic,
            event,
            key=key,
            correlation_id=cid,
            event_type=event_type,
            schema_version=schema_version,
        )

    async def flush(self) -> None:
        if self._producer is not None and self._started:
            await self._producer.flush()

    async def stop(self) -> None:
        producer = self._producer
        if producer is None:
            return
        if self._owns_producer:
            with contextlib.suppress(Exception):
                await producer.flush()
            with contextlib.suppress(Exception):
                await producer.stop()
        self._started = False
        self._producer = None if self._owns_producer else producer


class HealthServer:
    """Minimal dependency-free HTTP server for ``/health`` and ``/metrics``."""

    def __init__(self, worker: "KafkaWorker", port: int, host: str = "0.0.0.0") -> None:
        self._worker = worker
        self._port = int(port)
        self._host = host
        self._server: asyncio.AbstractServer | None = None

    @property
    def port(self) -> int:
        if self._server is not None and self._server.sockets:
            return int(self._server.sockets[0].getsockname()[1])
        return self._port

    async def start(self) -> None:
        self._server = await asyncio.start_server(
            self._handle, self._host, self._port
        )

    async def stop(self) -> None:
        if self._server is None:
            return
        self._server.close()
        with contextlib.suppress(Exception):
            await self._server.wait_closed()
        self._server = None

    async def _handle(
        self, reader: asyncio.StreamReader, writer: asyncio.StreamWriter
    ) -> None:
        try:
            request_line = await asyncio.wait_for(reader.readline(), timeout=5)
            while True:
                line = await asyncio.wait_for(reader.readline(), timeout=5)
                if not line or line in (b"\r\n", b"\n"):
                    break
            path = "/"
            parts = request_line.decode("utf-8", "replace").split(" ")
            if len(parts) >= 2:
                path = parts[1].split("?", 1)[0]
            status = "200 OK"
            content_type = "application/json"
            if path in ("/health", "/healthz", "/"):
                body = json_dumps(self._worker.health_snapshot()).encode("utf-8")
            elif path in ("/ready", "/readyz"):
                snapshot = self._worker.health_snapshot()
                if snapshot.get("status") != "ok":
                    status = "503 Service Unavailable"
                body = json_dumps(snapshot).encode("utf-8")
            elif path == "/metrics":
                content_type = metrics_content_type()
                body = metrics_payload()
            else:
                status = "404 Not Found"
                body = b'{"error":"not_found"}'
            headers = (
                f"HTTP/1.1 {status}\r\n"
                f"Content-Type: {content_type}\r\n"
                f"Content-Length: {len(body)}\r\n"
                "Connection: close\r\n\r\n"
            )
            writer.write(headers.encode("utf-8") + body)
            await writer.drain()
        except (asyncio.TimeoutError, ConnectionError):
            pass
        except Exception as exc:  # pragma: no cover - never crash the worker
            self._worker.log.warning(
                "health_server_request_failed", error=repr(exc)
            )
        finally:
            with contextlib.suppress(Exception):
                writer.close()
                await writer.wait_closed()


class KafkaWorker(abc.ABC):
    """Manual-commit Kafka consumer runtime with retry and DLQ routing."""

    name: str = "kafka-worker"
    topics: Sequence[str] = ()
    group_id: str = "kafka-worker"

    def __init__(
        self,
        *,
        settings: Settings | None = None,
        producer: Any | None = None,
        consumer: Any | None = None,
        retry_policy: RetryPolicy | None = None,
        logger: Any | None = None,
        poll_timeout_ms: int | None = None,
        max_poll_records: int | None = None,
        health_port: int | None = None,
        install_signal_handlers: bool = True,
    ) -> None:
        self.settings = settings or get_settings()
        self.log = logger or get_logger(f"early_signal.streaming.{self.name}")
        self.retry = retry_policy or RetryPolicy.from_settings(self.settings)
        self.topics = tuple(self.topics)
        self.poll_timeout_ms = (
            self.settings.kafka_poll_timeout_ms
            if poll_timeout_ms is None
            else int(poll_timeout_ms)
        )
        self.max_poll_records = (
            self.settings.kafka_max_poll_records
            if max_poll_records is None
            else int(max_poll_records)
        )
        # Cross-partition fan-out bound for one poll batch.
        self.max_concurrent_batches = max(
            1, int(self.settings.kafka_max_concurrent_batches)
        )
        self._producer = producer
        self._consumer = consumer
        self._owns_producer = producer is None
        self._owns_consumer = consumer is None
        self._health_port = health_port
        self._health: HealthServer | None = None
        self._install_signals = install_signal_handlers
        self._stop_event: asyncio.Event | None = None
        self._commit_lock: asyncio.Lock | None = None
        self._started = False
        self._started_at: datetime | None = None
        self._messages_processed = 0
        self._messages_dlq = 0
        self._poll_failures = 0
        self._consecutive_poll_failures = 0
        self._consumer_reconnects = 0
        self._last_poll_error_type: str | None = None
        self._last_poll_error_at: datetime | None = None

    # -- lifecycle ---------------------------------------------------------
    @property
    def stopping(self) -> bool:
        return self._stop_event is not None and self._stop_event.is_set()

    def request_stop(self, *_: Any) -> None:
        if self._stop_event is None:
            self._stop_event = asyncio.Event()
        self._stop_event.set()

    def health_snapshot(self) -> dict[str, Any]:
        if self.stopping:
            status = "stopping"
        elif self._consecutive_poll_failures > 0:
            status = "degraded"
        elif not self._started:
            status = "starting"
        else:
            status = "ok"
        return {
            "status": status,
            "ready": status == "ok",
            "worker": self.name,
            "topics": list(self.topics),
            "group_id": self.group_id,
            "started_at": self._started_at.isoformat() if self._started_at else None,
            "messages_processed": self._messages_processed,
            "messages_dlq": self._messages_dlq,
            "poll_failures": self._poll_failures,
            "consecutive_poll_failures": self._consecutive_poll_failures,
            "consumer_reconnects": self._consumer_reconnects,
            "last_poll_error_type": self._last_poll_error_type,
            "last_poll_error_at": (
                self._last_poll_error_at.isoformat()
                if self._last_poll_error_at
                else None
            ),
            "kafka_bootstrap_servers": self.settings.kafka_bootstrap_servers,
        }

    def _build_consumer(self) -> Any:
        if not AIOKAFKA_AVAILABLE or AIOKafkaConsumer is None:
            raise RuntimeError(
                "aiokafka is required to start a Kafka consumer; "
                "install it with `python3 -m pip install aiokafka`"
            )
        if not self.topics:
            raise RuntimeError(f"{self.name}: no Kafka topics configured")
        if not self.group_id:
            raise RuntimeError(f"{self.name}: no Kafka consumer group configured")
        consumer_kwargs: dict[str, Any] = {
            "bootstrap_servers": self.settings.kafka_bootstrap_servers,
            "group_id": self.group_id,
            "client_id": f"{self.name}-{uuid.uuid4().hex[:8]}",
            "enable_auto_commit": False,
            "auto_offset_reset": self.settings.kafka_auto_offset_reset,
            "max_poll_records": self.max_poll_records,
            "session_timeout_ms": self.settings.kafka_session_timeout_ms,
            "max_poll_interval_ms": self.settings.kafka_max_poll_interval_ms,
            "fetch_max_bytes": self.settings.kafka_fetch_max_bytes,
            "max_partition_fetch_bytes": self.settings.kafka_max_partition_fetch_bytes,
            "fetch_max_wait_ms": self.settings.kafka_fetch_max_wait_ms,
        }
        consumer_kwargs.update(self.settings.kafka_security_kwargs)
        return AIOKafkaConsumer(*self.topics, **consumer_kwargs)

    async def start(self) -> None:
        if self._started:
            return
        if self._producer is None:
            self._producer = IdempotentProducer(
                settings=self.settings,
                client_id=f"{self.name}-producer",
                linger_ms=self.settings.kafka_producer_linger_ms,
                compression_type=self.settings.kafka_producer_compression_type,
                logger=self.log,
            )
        with contextlib.suppress(AttributeError):
            await self._producer.start()
        if self._consumer is None:
            self._consumer = self._build_consumer()
        with contextlib.suppress(AttributeError):
            await self._consumer.start()
        if self._health_port:
            self._health = HealthServer(self, self._health_port)
            await self._health.start()
        self._started_at = utcnow()
        self._started = True

    async def on_stop(self) -> None:
        """Worker-specific teardown hook (run after drain, before exit)."""

    async def stop(self) -> None:
        self.request_stop()
        if self._health is not None:
            await self._health.stop()
            self._health = None
        if self._producer is not None:
            with contextlib.suppress(Exception):
                await self._producer.flush()
            if self._owns_producer:
                with contextlib.suppress(Exception):
                    await self._producer.stop()
        if self._consumer is not None:
            with contextlib.suppress(Exception):
                await self._consumer.stop()
        with contextlib.suppress(Exception):
            await self.on_stop()
        self._started = False

    def _install_signal_handlers(self) -> None:
        loop = asyncio.get_running_loop()
        for sig in (signal.SIGTERM, signal.SIGINT):
            try:
                loop.add_signal_handler(sig, self.request_stop)
            except (NotImplementedError, RuntimeError, ValueError):
                with contextlib.suppress(Exception):
                    signal.signal(sig, lambda *_: self.request_stop())

    async def run(self) -> None:
        """Consume until SIGTERM/SIGINT, then drain and close cleanly."""
        await self.start()
        if self._install_signals:
            self._install_signal_handlers()
        if self._stop_event is None:
            self._stop_event = asyncio.Event()
        self.log.info(
            "worker_started",
            worker=self.name,
            topics=list(self.topics),
            group_id=self.group_id,
            bootstrap_servers=self.settings.kafka_bootstrap_servers,
        )
        try:
            while not self.stopping:
                try:
                    await self.poll_once()
                except asyncio.CancelledError:
                    raise
                except Exception as exc:  # noqa: BLE001 - transient broker/client failures
                    await self._handle_poll_failure(exc)
                else:
                    if self._consecutive_poll_failures:
                        self.log.info(
                            "worker_poll_recovered",
                            worker=self.name,
                            previous_failures=self._consecutive_poll_failures,
                        )
                        self._consecutive_poll_failures = 0
        except asyncio.CancelledError:
            raise
        finally:
            with contextlib.suppress(Exception):
                await self.stop()
            self.log.info(
                "worker_stopped",
                worker=self.name,
                messages_processed=self._messages_processed,
                messages_dlq=self._messages_dlq,
            )

    # -- polling -----------------------------------------------------------
    def _poll_backoff_seconds(self) -> float:
        base_ms = self.settings.kafka_poll_error_backoff_ms
        max_ms = self.settings.kafka_poll_error_max_backoff_ms
        exponent = max(0, self._consecutive_poll_failures - 1)
        delay_ms = min(max_ms, base_ms * (2 ** min(exponent, 20)))
        return (delay_ms / 1000.0) * random.uniform(0.5, 1.0)

    async def _sleep_unless_stopping(self, delay: float) -> None:
        if delay <= 0 or self.stopping:
            return
        if self._stop_event is None:
            self._stop_event = asyncio.Event()
        try:
            await asyncio.wait_for(self._stop_event.wait(), timeout=delay)
        except asyncio.TimeoutError:
            pass

    async def _reconnect_consumer(self) -> None:
        if not self._owns_consumer or self.stopping:
            return
        self.log.warning(
            "worker_consumer_reconnecting",
            worker=self.name,
            consecutive_failures=self._consecutive_poll_failures,
        )
        old_consumer = self._consumer
        if old_consumer is not None:
            with contextlib.suppress(Exception):
                await old_consumer.stop()
        self._consumer = None
        try:
            consumer = self._build_consumer()
            await consumer.start()
        except Exception as exc:  # noqa: BLE001 - retry on next poll failure
            record_kafka_consumer_reconnect(worker=self.name, outcome="failed")
            self.log.error(
                "worker_consumer_reconnect_failed",
                worker=self.name,
                error_type=type(exc).__name__,
                error=str(exc),
            )
            return
        self._consumer = consumer
        self._consumer_reconnects += 1
        self._consecutive_poll_failures = 0
        record_kafka_consumer_reconnect(worker=self.name, outcome="ok")
        self.log.info(
            "worker_consumer_reconnected",
            worker=self.name,
            consumer_reconnects=self._consumer_reconnects,
        )

    async def _handle_poll_failure(self, exc: BaseException) -> None:
        error_type = type(exc).__name__
        self._poll_failures += 1
        self._consecutive_poll_failures += 1
        self._last_poll_error_type = error_type
        self._last_poll_error_at = utcnow()
        record_kafka_poll_failure(worker=self.name, error_type=error_type)
        delay = self._poll_backoff_seconds()
        self.log.warning(
            "worker_poll_failed",
            worker=self.name,
            consecutive_failures=self._consecutive_poll_failures,
            error_type=error_type,
            error=str(exc),
            retry_in_ms=round(delay * 1000, 1),
        )
        if (
            self._owns_consumer
            and self._consecutive_poll_failures
            >= self.settings.kafka_consumer_reconnect_failures
        ):
            await self._reconnect_consumer()
        await self._sleep_unless_stopping(delay)

    async def poll_once(self) -> int:
        if self._consumer is None:
            raise RuntimeError(f"{self.name}: consumer is not initialised")
        batches = await self._consumer.getmany(
            timeout_ms=self.poll_timeout_ms,
            max_records=self.max_poll_records,
        )
        if not batches:
            return 0
        await self._drain(batches)
        return sum(len(messages) for messages in batches.values())

    async def _drain(self, batches: Mapping[Any, Sequence[Any]]) -> None:
        """Process one poll batch with bounded per-partition concurrency.

        Messages inside a partition stay strictly ordered; distinct partitions
        run concurrently under a semaphore sized by
        ``KAFKA_MAX_CONCURRENT_BATCHES``. Each partition commits its own
        prefix offset after its produced records are acknowledged, so a slow
        partition never holds back the others and a failed send never gets
        committed.
        """
        groups = [(tp, messages) for tp, messages in batches.items() if messages]
        if not groups:
            return
        semaphore = asyncio.Semaphore(
            max(1, min(self.max_concurrent_batches, len(groups)))
        )
        results = await asyncio.gather(
            *(
                asyncio.create_task(
                    self._drain_partition(tp, messages, semaphore)
                )
                for tp, messages in groups
            ),
            # Settle every partition before surfacing a failure so no handler
            # is left running (and unawaited) behind a failing sibling.
            return_exceptions=True,
        )
        failures = [result for result in results if isinstance(result, BaseException)]
        if failures:
            raise next(
                (
                    failure
                    for failure in failures
                    if not isinstance(failure, asyncio.CancelledError)
                ),
                failures[0],
            )

    async def _drain_partition(
        self, tp: Any, messages: Sequence[Any], semaphore: asyncio.Semaphore
    ) -> None:
        async with semaphore:
            await self._process_partition(tp, messages)

    async def _process_partition(
        self, tp: Any, messages: Sequence[Any]
    ) -> None:
        # (message offset, commit offset, ack futures produced by the handler)
        completed: list[tuple[int, int, list[Any]]] = []
        seek_offset: int | None = None
        for message in messages:
            if self.stopping:
                # Graceful drain: finish what is in flight, start nothing new.
                # Uncommitted offsets are redelivered after rebalance.
                break
            ctx = self._context(message)
            produced: list[Any] = []
            token = _PRODUCED_FUTURES.set(produced)
            try:
                committed = await self._process(ctx)
            finally:
                _PRODUCED_FUTURES.reset(token)
            if not committed:
                # DLQ publish failed: keep the message uncommitted, drain its
                # acks best-effort and replay from this offset.
                await self._discard_produced(produced)
                seek_offset = ctx.offset
                break
            completed.append((ctx.offset, ctx.offset + 1, produced))

        last_commit: int | None = None
        for index, (message_offset, commit_offset, produced) in enumerate(completed):
            try:
                await self._flush_produced(
                    produced, tp=tp, offset=message_offset
                )
            except asyncio.CancelledError:
                raise
            except Exception:
                # The record that produced the failed ack must be replayed;
                # nothing at or after it may be committed.
                seek_offset = message_offset
                for _, _, later in completed[index:]:
                    await self._discard_produced(later)
                break
            last_commit = commit_offset

        if last_commit is not None:
            await self._commit_offsets({tp: last_commit})
        if seek_offset is not None and self._consumer is not None:
            with contextlib.suppress(Exception):
                await self._consumer.seek(tp, seek_offset)

    async def _flush_produced(
        self, produced: Sequence[Any], *, tp: Any, offset: int
    ) -> None:
        """Await broker acks for one record; log and raise the first failure."""
        pending = [future for future in (_ack_future(item) for item in produced) if future]
        if not pending:
            return
        outcomes = await asyncio.gather(*pending, return_exceptions=True)
        failure = next(
            (outcome for outcome in outcomes if isinstance(outcome, BaseException)),
            None,
        )
        if failure is None:
            return
        self.log.error(
            "producer_ack_failed",
            worker=self.name,
            topic=getattr(tp, "topic", None),
            partition=getattr(tp, "partition", None),
            offset=offset,
            error_type=type(failure).__name__,
            error=str(failure),
        )
        if isinstance(failure, asyncio.CancelledError):
            # A cancelled ack may mean the record was never delivered; replay
            # the message rather than tearing down the partition task.
            raise RuntimeError("producer acknowledgement was cancelled") from failure
        raise failure

    async def _discard_produced(self, produced: Sequence[Any]) -> None:
        """Best-effort drain of acks that will never be committed."""
        pending = [future for future in (_ack_future(item) for item in produced) if future]
        if not pending:
            return
        await asyncio.gather(*pending, return_exceptions=True)

    async def _commit_offsets(self, offsets: Mapping[Any, int]) -> None:
        if not offsets or self._consumer is None:
            return
        if self._commit_lock is None:
            self._commit_lock = asyncio.Lock()
        try:
            async with self._commit_lock:
                await self._consumer.commit(
                    {
                        tp: offset_and_metadata(offset)
                        for tp, offset in offsets.items()
                    }
                )
        except asyncio.CancelledError:
            raise
        except Exception as exc:  # commit failure => at-least-once replay
            self.log.error(
                "offset_commit_failed", worker=self.name, error=str(exc)
            )
            record_kafka_commit_failure(worker=self.name)

    # -- message handling --------------------------------------------------
    def _context(self, message: Any) -> MessageContext:
        headers = decode_headers(getattr(message, "headers", None))
        key = getattr(message, "key", None)
        if isinstance(key, bytes):
            key = key.decode("utf-8", "replace")
        return MessageContext(
            topic=message.topic,
            partition=int(message.partition),
            offset=int(message.offset),
            key=key,
            headers=headers,
            correlation_id=normalize_correlation_id(
                headers.get(DEFAULT_CORRELATION_HEADER)
            ),
            timestamp=getattr(message, "timestamp", None),
            raw_value=getattr(message, "value", None),
        )

    @staticmethod
    def _is_retryable(exc: BaseException) -> bool:
        if isinstance(exc, (NonRetryableError, json.JSONDecodeError, UnicodeDecodeError)):
            return False
        try:
            from pydantic import ValidationError

            if isinstance(exc, ValidationError):
                return False
        except Exception:
            pass
        return True

    async def _process(self, ctx: MessageContext) -> bool:
        """Return ``True`` when the message offset may be committed."""
        started = time.perf_counter()
        log = self.log.bind(
            topic=ctx.topic, partition=ctx.partition, offset=ctx.offset
        ) if hasattr(self.log, "bind") else self.log
        _cid, token = bind_correlation_id_token(ctx.correlation_id)
        try:
            try:
                value = decode_value(ctx.raw_value)
            except Exception as exc:
                record_kafka_consumed(topic=ctx.topic, status="poison")
                return await self._route_to_dlq(ctx, exc, attempts=0, log=log)
            if ctx.correlation_id is None and isinstance(value, Mapping):
                candidate = normalize_correlation_id(value.get("correlation_id"))
                if candidate:
                    ctx.correlation_id = candidate
                    reset_correlation_id(token)
                    _cid, token = bind_correlation_id_token(ctx.correlation_id)
            attempts = 0
            last_error: BaseException | None = None
            while attempts < self.retry.attempts:
                attempts += 1
                try:
                    await self.handle(ctx, value)
                    elapsed = time.perf_counter() - started
                    self._messages_processed += 1
                    record_kafka_consumed(topic=ctx.topic, status="ok")
                    observe_kafka_processing(
                        elapsed, worker=self.name, topic=ctx.topic
                    )
                    log.info("message_processed", attempts=attempts, duration_ms=round(elapsed * 1000, 2))
                    return True
                except asyncio.CancelledError:
                    raise
                except Exception as exc:  # noqa: BLE001 - worker isolation boundary
                    last_error = exc
                    retryable = self._is_retryable(exc)
                    log.warning(
                        "message_handler_failed",
                        attempt=attempts,
                        retryable=retryable,
                        error_type=type(exc).__name__,
                        error=str(exc),
                    )
                    record_kafka_handler_failure(
                        worker=self.name,
                        topic=ctx.topic,
                        error_type=type(exc).__name__,
                    )
                    if not retryable or attempts >= self.retry.attempts:
                        break
                    delay = self.retry.delay_for(attempts)
                    record_retry(topic=ctx.topic, attempt=attempts)
                    if delay:
                        await asyncio.sleep(delay)
            assert last_error is not None
            committed = await self._route_to_dlq(
                ctx, last_error, attempts=attempts, log=log
            )
            if committed:
                record_kafka_consumed(topic=ctx.topic, status="dlq")
            return committed
        finally:
            reset_correlation_id(token)

    async def _route_to_dlq(
        self,
        ctx: MessageContext,
        exc: BaseException,
        *,
        attempts: int,
        log: Any | None = None,
    ) -> bool:
        """Publish a ``DLQEnvelope``; return ``True`` only when it succeeded."""
        log = log or self.log
        customer_key = ctx.customer_key
        if customer_key is None:
            with contextlib.suppress(Exception):
                parsed = decode_value(ctx.raw_value)
                if isinstance(parsed, Mapping):
                    customer_key = parsed.get("customer_id")
                    record = parsed.get("record")
                    if not customer_key and isinstance(record, Mapping):
                        customer_key = record.get("customer_id")
        raw_text = (
            ctx.raw_value.decode("utf-8", "replace")
            if isinstance(ctx.raw_value, bytes)
            else str(ctx.raw_value or "")
        )
        correlation_id = (
            normalize_correlation_id(ctx.correlation_id or get_correlation_id())
            or new_id()
        )
        fields: dict[str, Any] = {
            "event_id": new_id(),
            "correlation_id": correlation_id,
            "failed_at": utcnow(),
            "source_topic": ctx.topic,
            "partition": ctx.partition,
            "offset": ctx.offset,
            "retry_count": int(attempts),
            "error_type": type(exc).__name__ or "Exception",
            "error_message": (str(exc) or type(exc).__name__)[:4000],
            "raw_payload": (raw_text or "<empty>")[:65536],
        }
        payload = DLQEnvelope(**fields)
        try:
            sent = await self._producer.send(
                self.settings.kafka_topic_dlq,
                value=serialize_value(payload),
                key=(
                    customer_key.encode("utf-8")
                    if isinstance(customer_key, str)
                    else customer_key
                ),
                headers=build_headers(
                    correlation_id,
                    EVENT_TYPE_DLQ,
                    SCHEMA_VERSION,
                    extra={"source_topic": ctx.topic},
                ),
            )
            # The source offset may only be committed once the DLQ record is
            # actually acknowledged by the broker.
            await self._flush_produced(
                [sent],
                tp=topic_partition(ctx.topic, ctx.partition),
                offset=ctx.offset,
            )
        except Exception as dlq_exc:  # noqa: BLE001
            log.error(
                "dlq_publish_failed",
                source_topic=ctx.topic,
                offset=ctx.offset,
                error=str(dlq_exc),
            )
            record_kafka_dlq_publish_failure(worker=self.name, topic=ctx.topic)
            return False
        self._messages_dlq += 1
        record_dlq_event(source_topic=ctx.topic, error_type=type(exc).__name__)
        log.error(
            "message_dead_lettered",
            retry_count=attempts,
            error_type=type(exc).__name__,
            error=str(exc),
        )
        return True

    async def send_event(
        self,
        topic: str,
        event: Any,
        *,
        key: str | None = None,
        correlation_id: str | None = None,
        event_type: str | None = None,
    ) -> Any:
        """Produce an event with standard headers via the injected producer.

        Inside a poll batch the record is pipelined: only the broker-ack future
        is collected, and :meth:`_flush_produced` awaits it before the offset
        commit. Outside a poll batch the ack is awaited inline so direct
        ``handle()`` calls keep at-least-once delivery.
        """
        payload = serialize_value(event)
        headers = build_headers(
            ensure_correlation_id(correlation_id or get_correlation_id()),
            event_type,
            SCHEMA_VERSION,
        )
        key_bytes = key.encode("utf-8") if isinstance(key, str) else key
        producer = self._producer
        pipelined = getattr(producer, "send_nowait", None)
        if callable(pipelined):
            result = await pipelined(
                topic, value=payload, key=key_bytes, headers=headers
            )
        else:
            result = await producer.send(
                topic, value=payload, key=key_bytes, headers=headers
            )
        bucket = _PRODUCED_FUTURES.get()
        if bucket is not None:
            bucket.append(result)
        else:
            pending = _ack_future(result)
            if pending is not None:
                result = await pending
        return result

    @abc.abstractmethod
    async def handle(self, ctx: MessageContext, value: Any) -> None:
        """Process one decoded message; raise to trigger retry/DLQ semantics."""
        raise NotImplementedError



_PRODUCER_SINGLETON: Any | None = None


def get_producer() -> IdempotentProducer:
    """Return the process-wide producer singleton (started lazily on first send)."""
    global _PRODUCER_SINGLETON
    if _PRODUCER_SINGLETON is None:
        _PRODUCER_SINGLETON = IdempotentProducer()
    return _PRODUCER_SINGLETON


def reset_producer() -> None:
    """Drop the cached producer (tests / shutdown)."""
    global _PRODUCER_SINGLETON
    _PRODUCER_SINGLETON = None
