"""Redis async client wrapper (LLD §1 storage/redis/client.py).

- Pub/Sub SSE publisher/subscriber (channel ``sse:live``)
- Versioned risk cache ``risk:{cid}:{week}:{ver}``
- Atomic SADD dedup helper (replay idempotency)
- Socket connect/read timeouts on every connection
"""

from __future__ import annotations

import json
import os
import threading
from contextlib import asynccontextmanager
from typing import Any, AsyncIterator

_DEFAULT_REDIS_URL = "redis://localhost:6379/0"
SSE_CHANNEL = "sse:live"


def _redis_url() -> str:
    try:  # pragma: no cover - concurrent foundation worker
        from src.core.config import get_settings  # type: ignore[attr-defined]

        value = getattr(get_settings(), "redis_url", None)
        if value:
            return str(value)
    except Exception:  # noqa: BLE001
        pass
    return os.environ.get("REDIS_URL") or _DEFAULT_REDIS_URL


class RedisClient:
    """Thin async wrapper. Connection is lazy — importing never connects."""

    _instance: "RedisClient | None" = None
    _instance_lock = threading.Lock()

    def __init__(self, url: str | None = None) -> None:
        self.url = url or _redis_url()
        self._client: Any = None
        self._connect_lock = threading.Lock()

    # ------------------------------------------------------------ lifecycle
    def _ensure_client(self) -> Any:
        if self._client is not None:
            return self._client
        with self._connect_lock:
            if self._client is not None:
                return self._client
            import redis.asyncio as aioredis

            self._client = aioredis.from_url(
                self.url,
                decode_responses=True,
                socket_connect_timeout=5,
                socket_timeout=10,
                socket_keepalive=True,
                health_check_interval=30,
                retry_on_timeout=True,
            )
            return self._client

    async def ping(self) -> bool:
        try:
            return bool(await self._ensure_client().ping())
        except Exception:  # noqa: BLE001 - probes must not raise
            return False

    async def close(self) -> None:
        if self._client is not None:
            try:
                await self._client.aclose()
            except Exception:  # noqa: BLE001
                pass
            self._client = None

    # -------------------------------------------------------- Pub/Sub (SSE)
    async def publish(self, channel: str, payload: dict | str) -> int:
        """Publish a JSON delta event to a Pub/Sub channel."""
        message = payload if isinstance(payload, str) else json.dumps(payload, default=str)
        return int(await self._ensure_client().publish(channel, message))

    @asynccontextmanager
    async def subscribe(self, channel: str = SSE_CHANNEL) -> AsyncIterator[Any]:
        """Async context manager yielding a live Pub/Sub object.

        Usage::

            async with redis_client.subscribe("sse:live") as pubsub:
                async for message in pubsub.listen():
                    ...
        """
        client = self._ensure_client()
        pubsub = client.pubsub(ignore_subscribe_messages=True)
        try:
            await pubsub.subscribe(channel)
            yield pubsub
        finally:
            try:
                await pubsub.unsubscribe(channel)
                await pubsub.aclose()
            except Exception:  # noqa: BLE001
                pass

    # ------------------------------------------------------- versioned cache
    @staticmethod
    def risk_cache_key(customer_id: str, week: Any, model_version: str) -> str:
        return f"risk:{customer_id}:{week}:{model_version}"

    async def set_risk(
        self,
        customer_id: str,
        week: Any,
        model_version: str,
        payload: dict,
        ttl: int = 900,
    ) -> None:
        """Cache a scored result under risk:{cid}:{week}:{ver} (15 min default)."""
        key = self.risk_cache_key(customer_id, week, model_version)
        await self._ensure_client().set(key, json.dumps(payload, default=str), ex=int(ttl))

    async def get_risk(self, customer_id: str, week: Any, model_version: str) -> dict | None:
        key = self.risk_cache_key(customer_id, week, model_version)
        raw = await self._ensure_client().get(key)
        return json.loads(raw) if raw else None

    # --------------------------------------------------------------- dedup
    async def sadd_dedup(self, key: str, member: str, ttl: int | None = None) -> bool:
        """Atomic SADD — returns True iff ``member`` was NEW (not a duplicate).

        Used by the replay producer for exactly-once *effective* ingestion of
        replayed telemetry (event_id dedup) across concurrent producers.
        """
        client = self._ensure_client()
        added = await client.sadd(key, member)
        if ttl is not None and added:
            # Only refresh TTL on first insert so the window doesn't slide forever.
            await client.expire(key, int(ttl))
        return bool(added)

    # ------------------------------------------------------------ singleton
    @classmethod
    def get_instance(cls) -> "RedisClient":
        with cls._instance_lock:
            if cls._instance is None:
                cls._instance = cls()
            return cls._instance


def get_redis() -> RedisClient:
    """Process-wide singleton accessor (lazy — never connects at import)."""
    return RedisClient.get_instance()
