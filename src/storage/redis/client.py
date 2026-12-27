"""Redis async client wrapper (LLD §1 storage/redis/client.py).

- Pub/Sub SSE publisher/subscriber (channel ``sse:live``)
- Versioned risk cache ``risk:{cid}:{week}:{ver}``
- Atomic SADD dedup helper (replay idempotency)
- Socket connect/read timeouts on every connection
"""

from __future__ import annotations

import json
import threading
from contextlib import asynccontextmanager
from typing import Any, AsyncIterator

from src.core.config import get_settings


class RedisClient:
    """Thin async wrapper. Connection is lazy — importing never connects."""

    _instance: "RedisClient | None" = None
    _instance_lock = threading.Lock()

    def __init__(self, url: str | None = None) -> None:
        settings = get_settings()
        self.url = url or settings.redis_url
        self._connect_timeout = settings.redis_socket_connect_timeout_seconds
        self._socket_timeout = settings.redis_socket_timeout_seconds
        self._max_connections = settings.redis_max_connections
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
                socket_connect_timeout=self._connect_timeout,
                socket_timeout=self._socket_timeout,
                max_connections=self._max_connections,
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
    async def subscribe(self, channel: str | None = None) -> AsyncIterator[Any]:
        """Async context manager yielding a live Pub/Sub object.

        Usage::

            async with redis_client.subscribe() as pubsub:
                async for message in pubsub.listen():
                    ...
        """
        channel = channel or get_settings().redis_sse_channel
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
        ttl: int | None = None,
    ) -> None:
        """Cache a scored result under risk:{cid}:{week}:{ver}."""
        resolved_ttl = ttl if ttl is not None else get_settings().redis_cache_ttl_seconds
        key = self.risk_cache_key(customer_id, week, model_version)
        await self._ensure_client().set(key, json.dumps(payload, default=str), ex=int(resolved_ttl))

    async def get_risk(self, customer_id: str, week: Any, model_version: str) -> dict | None:
        key = self.risk_cache_key(customer_id, week, model_version)
        raw = await self._ensure_client().get(key)
        return json.loads(raw) if raw else None

    # --------------------------------------------------------------- generic
    async def get_json(self, key: str) -> Any | None:
        """Read a JSON value, returning ``None`` on miss or malformed payload."""
        raw = await self._ensure_client().get(key)
        if not raw:
            return None
        try:
            return json.loads(raw)
        except (TypeError, ValueError):
            return None

    async def set_json(self, key: str, payload: Any, ttl: int | None = None) -> None:
        """Store a JSON value with a TTL (defaults to the shared cache TTL)."""
        resolved_ttl = ttl if ttl is not None else get_settings().redis_cache_ttl_seconds
        await self._ensure_client().set(
            key, json.dumps(payload, default=str), ex=int(resolved_ttl)
        )

    # ------------------------------------------------------- fixed windows
    _INCREMENT_WINDOW_SCRIPT = """
local current = redis.call('INCR', KEYS[1])
if current == 1 then
  redis.call('EXPIRE', KEYS[1], tonumber(ARGV[1]))
end
local ttl = redis.call('TTL', KEYS[1])
if ttl < 0 then
  redis.call('EXPIRE', KEYS[1], tonumber(ARGV[1]))
  ttl = tonumber(ARGV[1])
end
return {current, ttl}
"""

    async def increment_window(
        self, key: str, window_seconds: int
    ) -> tuple[int, int]:
        """Atomically increment a fixed-window counter; returns ``(count, ttl)``."""
        window = max(1, int(window_seconds))
        count, ttl = await self._ensure_client().eval(
            self._INCREMENT_WINDOW_SCRIPT, 1, key, window
        )
        return int(count), int(ttl)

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


def get_redis_if_ready() -> RedisClient | None:
    """Return the singleton only if it was already created by the app wiring.

    Read-path caches use this so importing/using a repository never triggers a
    new Redis connection attempt (unit tests and workers without an app stay
    hermetic); the API initialises the singleton during startup.
    """
    return RedisClient._instance  # noqa: SLF001 - same module owns the state
