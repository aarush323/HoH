"""Async Redis Pub/Sub fan-out hub for Server-Sent Events (LLD §8).

Design guarantees:

* **Zero database queries per tick** — a client's SSE generator only ever waits
  on its bounded ``asyncio.Queue``; Postgres/Cassandra are never touched.
* **Bounded clients** — at most ``max_clients`` concurrent subscribers, each
  with a bounded queue; slow consumers drop the oldest frame instead of
  growing memory.
* **15s heartbeat** — an SSE comment (``: keepalive``) keeps proxies/Nginx from
  buffering or timing out the stream.
* **Graceful degradation** — with no Redis the hub still serves heartbeats and
  in-process publishes, so Live Ops reconnects instead of hard-failing.
"""

from __future__ import annotations

import asyncio
import hashlib
import json
import time
import uuid
from collections import deque
from dataclasses import dataclass, field
from typing import Any, AsyncIterator, Mapping

from ..core.config import DEFAULT_REDIS_SSE_CHANNEL
from ..core.logging import get_logger
from ..core.metrics import (
    record_sse_drop,
    record_sse_publish_failure,
    set_sse_clients,
)
from ..core.utils import jsonable

__all__ = ["SSE_CHANNEL", "SSEClient", "SSEHub", "SSEHubFull", "format_sse"]

SSE_CHANNEL = DEFAULT_REDIS_SSE_CHANNEL

_log = get_logger("src.api.sse")


class SSEHubFull(RuntimeError):
    """Raised when the configured subscriber ceiling is reached."""


@dataclass(eq=False)
class SSEClient:
    """One connected dashboard subscriber."""

    client_id: str
    queue: asyncio.Queue
    dropped: int = 0
    meta: dict[str, Any] = field(default_factory=dict)

    def __hash__(self) -> int:  # identity-based (dataclass eq=False already)
        return id(self)


def format_sse(payload: Any, event: str | None = None) -> str:
    """Serialise a payload as one SSE frame (multi-line safe)."""

    if isinstance(payload, (str, bytes, bytearray)):
        text = payload.decode("utf-8", "replace") if isinstance(payload, (bytes, bytearray)) else payload
    else:
        text = json.dumps(jsonable(payload), separators=(",", ":"), default=str)
    lines = [f"event: {event}"] if event else []
    lines.extend(f"data: {line}" for line in text.splitlines() or [""])
    return "\n".join(lines) + "\n\n"


def _message_data(message: Any) -> Any:
    if message is None:
        return None
    if isinstance(message, Mapping):
        if message.get("type") in {"subscribe", "psubscribe", "unsubscribe"}:
            return None
        return message.get("data", message.get("payload"))
    if isinstance(message, (str, bytes, bytearray)):
        return message
    return getattr(message, "data", None)


def _data_text(data: Any) -> str | None:
    if isinstance(data, (bytes, bytearray)):
        data = data.decode("utf-8", "replace")
    if not isinstance(data, str):
        return None
    text = data.strip()
    return text or None


def _fingerprint(text: str) -> str:
    return hashlib.sha1(text.encode("utf-8", "replace")).hexdigest()


def _extract_payload(message: Any) -> Any | None:
    """Normalise a redis pubsub message / raw frame into a JSON-able payload."""

    data = _message_data(message)
    if isinstance(data, (bytes, bytearray)):
        data = data.decode("utf-8", "replace")
    if isinstance(data, str):
        text = data.strip()
        if not text:
            return None
        try:
            return json.loads(text)
        except json.JSONDecodeError:
            return text
    return jsonable(data) if data is not None else None


def _frame_for(payload: Any) -> str:
    if isinstance(payload, str) and payload.startswith(("data:", "event:", ":")):
        return payload if payload.endswith("\n\n") else payload + "\n\n"
    return format_sse(payload)


class SSEHub:
    """Bounded async fan-out from Redis Pub/Sub to many SSE clients."""

    def __init__(
        self,
        redis_client: Any | None = None,
        *,
        heartbeat_seconds: float = 15.0,
        max_clients: int = 500,
        queue_size: int = 256,
        channel: str = SSE_CHANNEL,
    ) -> None:
        self._redis = redis_client
        self.heartbeat_seconds = max(0.05, float(heartbeat_seconds))
        self.max_clients = max(1, int(max_clients))
        self.queue_size = max(4, int(queue_size))
        self.channel = channel
        self._clients: set[SSEClient] = set()
        self._subscriber_task: asyncio.Task | None = None
        self._stopping = False
        self._local_echoes: deque[tuple[str, float]] = deque(maxlen=256)
        self.published = 0
        self.dropped = 0

    # -- lifecycle ---------------------------------------------------------
    @property
    def redis_connected(self) -> bool:
        return self._redis is not None and self._subscriber_task is not None

    @property
    def client_count(self) -> int:
        return len(self._clients)

    async def start(self) -> bool:
        """Start the Redis subscriber when a client is available (idempotent)."""

        if self._redis is None or self._subscriber_task is not None or self._stopping:
            return False
        try:
            self._subscriber_task = asyncio.create_task(
                self._subscriber_loop(), name="api-sse-redis-subscriber"
            )
        except RuntimeError:  # no running loop (sync boot) - stay heartbeat-only
            return False
        return True

    async def stop(self) -> None:
        self._stopping = True
        task, self._subscriber_task = self._subscriber_task, None
        if task is not None:
            task.cancel()
            try:
                await task
            except asyncio.CancelledError:
                pass
            except Exception as exc:  # noqa: BLE001 - shutdown must continue
                _log.warning("sse_subscriber_stop_failed", error=repr(exc))
        for client in list(self._clients):
            self._close(client)
        self._clients.clear()
        self._local_echoes.clear()
        set_sse_clients(0)

    # -- pub/sub -----------------------------------------------------------
    async def _subscriber_loop(self) -> None:
        backoff = 0.5
        while not self._stopping:
            try:
                async with self._redis.subscribe(self.channel) as pubsub:
                    async for message in pubsub.listen():
                        if self._stopping:
                            return
                        if self._consume_local_echo(message):
                            continue
                        payload = _extract_payload(message)
                        if payload is not None:
                            self.broadcast(payload)
                if self._stopping:
                    return
                await asyncio.sleep(backoff)
                backoff = 0.5
            except asyncio.CancelledError:
                raise
            except Exception as exc:  # noqa: BLE001 - Redis is optional infrastructure
                _log.warning("sse_redis_subscriber_error", error=repr(exc))
                await asyncio.sleep(backoff)
                backoff = min(backoff * 2, 10.0)

    # -- client registry ---------------------------------------------------
    def register(self, meta: Mapping[str, Any] | None = None) -> SSEClient:
        if len(self._clients) >= self.max_clients:
            _log.warning(
                "sse_subscriber_limit_reached",
                max_clients=self.max_clients,
                clients=len(self._clients),
            )
            raise SSEHubFull(f"SSE subscriber limit reached ({self.max_clients})")
        client = SSEClient(
            client_id=uuid.uuid4().hex,
            queue=asyncio.Queue(maxsize=self.queue_size),
            meta=dict(meta or {}),
        )
        self._clients.add(client)
        set_sse_clients(len(self._clients))
        return client

    def unregister(self, client: SSEClient | None) -> None:
        if client is None:
            return
        self._clients.discard(client)
        self._close(client)
        set_sse_clients(len(self._clients))

    def _close(self, client: SSEClient) -> None:
        try:
            client.queue.put_nowait(None)
        except asyncio.QueueFull:
            pass

    def _remember_local_echo(self, message: str) -> None:
        now = time.monotonic()
        self._local_echoes.append((_fingerprint(message), now))

    def _forget_local_echo(self, message: str) -> None:
        target = _fingerprint(message)
        for index, (fingerprint, _created) in enumerate(self._local_echoes):
            if fingerprint == target:
                del self._local_echoes[index]
                break

    def _consume_local_echo(self, message: Any) -> bool:
        text = _data_text(_message_data(message))
        if not text:
            return False
        now = time.monotonic()
        while self._local_echoes and now - self._local_echoes[0][1] > 5.0:
            self._local_echoes.popleft()
        target = _fingerprint(text)
        for index, (fingerprint, _created) in enumerate(self._local_echoes):
            if fingerprint == target:
                del self._local_echoes[index]
                return True
        return False

    def broadcast(self, payload: Any) -> int:
        """Fan a payload out to every subscriber (never blocks)."""

        if payload is None:
            return 0
        frame = _frame_for(payload)
        delivered = 0
        for client in list(self._clients):
            try:
                client.queue.put_nowait(frame)
                delivered += 1
            except asyncio.QueueFull:
                client.dropped += 1
                self.dropped += 1
                record_sse_drop(reason="queue_full")
                try:  # drop the oldest frame to keep the newest event
                    client.queue.get_nowait()
                    client.queue.put_nowait(frame)
                    delivered += 1
                except (asyncio.QueueEmpty, asyncio.QueueFull):  # pragma: no cover
                    continue
        self.published += 1
        return delivered

    async def publish(self, payload: Any) -> bool:
        """Publish locally and to Redis (best effort)."""

        self.broadcast(payload)
        if self._redis is None:
            return False
        message = json.dumps(jsonable(payload), default=str)
        subscriber_active = (
            self._subscriber_task is not None and not self._subscriber_task.done()
        )
        if subscriber_active:
            self._remember_local_echo(message)
        try:
            receivers = await self._redis.publish(self.channel, message)
        except Exception as exc:  # noqa: BLE001
            if subscriber_active:
                self._forget_local_echo(message)
            _log.warning("sse_redis_publish_error", error=repr(exc))
            record_sse_publish_failure(worker="api")
            return False
        if subscriber_active and not receivers:
            self._forget_local_echo(message)
        return True

    # -- streaming ---------------------------------------------------------
    async def event_stream(self, client: SSEClient) -> AsyncIterator[str]:
        """Yield SSE frames forever (heartbeat every ``heartbeat_seconds``)."""

        try:
            yield ": connected\n\n"
            while True:
                try:
                    item = await asyncio.wait_for(client.queue.get(), timeout=self.heartbeat_seconds)
                except asyncio.TimeoutError:
                    yield ": keepalive\n\n"
                    continue
                if item is None:
                    break
                if isinstance(item, str) and item.startswith(("data:", "event:", ":")):
                    yield item if item.endswith("\n\n") else item + "\n\n"
                else:
                    yield format_sse(item)
        except asyncio.CancelledError:  # client disconnected
            raise
        finally:
            self.unregister(client)
