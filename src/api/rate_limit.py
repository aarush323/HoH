"""Fixed-window API rate limiting (Redis-backed with bounded local fallback).

The limiter is a deep module for the HTTP tier: routes only see standard
``X-RateLimit-*`` headers or a canonical ``429 rate_limited`` envelope.

* Redis is the shared counter across API replicas via one atomic Lua script
  (``INCR`` + first-hit ``EXPIRE`` + ``TTL``).
* When Redis is absent or fails, a bounded in-process fixed-window counter keeps
  brute-force protection active instead of failing open or blocking requests.
* Health, readiness, metrics, docs, root, and CORS preflight requests are
  exempt so probes and browsers never consume operator budgets.
"""

from __future__ import annotations

import asyncio
import hashlib
import math
import threading
import time
from collections import OrderedDict
from dataclasses import dataclass
from typing import Any, Awaitable, Callable

from fastapi.responses import JSONResponse

from ..core.logging import get_logger
from .auth import decode_token, remember_token_claims
from .errors import error_body

__all__ = ["RateLimitDecision", "RateLimiter", "build_rate_limit_middleware"]

_log = get_logger("src.api.rate_limit")

_EXEMPT_PATHS = frozenset(
    {
        "/",
        "/api/health",
        "/api/ready",
        "/metrics",
        "/api/docs",
        "/api/openapi.json",
    }
)
_AUTH_PATHS = frozenset({"/api/auth/login", "/api/auth/refresh"})
_WHATIF_SUFFIXES = ("/score/what-if", "/transactions/analyze")
_MAX_LOCAL_KEYS = 10_000


@dataclass(frozen=True)
class RateLimitDecision:
    allowed: bool
    limit: int
    remaining: int
    retry_after_seconds: int
    reset_after_seconds: int
    scope: str
    backend: str

    def headers(self, *, now: float | None = None) -> dict[str, str]:
        reset_epoch = int((now if now is not None else time.time()) + self.reset_after_seconds)
        headers = {
            "X-RateLimit-Limit": str(self.limit),
            "X-RateLimit-Remaining": str(max(0, self.remaining)),
            "X-RateLimit-Reset": str(reset_epoch),
        }
        if not self.allowed:
            headers["Retry-After"] = str(max(1, self.retry_after_seconds))
        return headers


class RateLimiter:
    """One fixed-window counter per ``(scope, identity, window)``."""

    def __init__(
        self,
        settings: Any,
        *,
        clock: Callable[[], float] | None = None,
        window_seconds: int = 60,
    ) -> None:
        self._settings = settings
        self._clock = clock or time.time
        self._window_seconds = max(1, int(window_seconds))
        self._local_lock = threading.Lock()
        self._local_counts: OrderedDict[
            tuple[str, str], tuple[int, int]
        ] = OrderedDict()
        self._redis_warned = False

    @property
    def clock(self) -> Callable[[], float]:
        return self._clock

    @property
    def window_seconds(self) -> int:
        return self._window_seconds

    def scope_for(self, method: str, path: str) -> tuple[str, int] | None:
        if method.upper() == "OPTIONS" or path in _EXEMPT_PATHS or path.startswith("/metrics"):
            return None
        if path in _AUTH_PATHS:
            return "auth", int(self._settings.rate_limit_auth_per_minute)
        if path.endswith(_WHATIF_SUFFIXES):
            return "whatif", int(self._settings.rate_limit_whatif_per_minute)
        return "default", int(self._settings.rate_limit_default_per_minute)

    def _identity(self, request: Any, scope: str) -> str:
        client = getattr(request, "client", None)
        host = getattr(client, "host", None) or "unknown"
        # Login/refresh are unauthenticated: always budget the network peer so a
        # rotating Authorization header cannot mint fresh brute-force budgets.
        if scope == "auth":
            return host
        headers = getattr(request, "headers", None)
        authorization = (headers.get("authorization") or "") if headers is not None else ""
        if authorization.lower().startswith("bearer "):
            token = authorization[7:].strip()
            try:
                claims = decode_token(
                    token, settings=self._settings, expected_type="access"
                )
                subject = str(claims.get("sub") or "")
                # Re-use this verified decode in the auth dependency instead of
                # decoding the same bearer token a second time per request.
                remember_token_claims(request, token, claims)
            except Exception:  # noqa: BLE001 - malformed/expired bearer falls back to host
                subject = ""
            if subject:
                # Verified callers get per-subject budgets even behind one NAT;
                # spoofed credentials cannot create additional buckets.
                digest = hashlib.sha256(subject.encode("utf-8")).hexdigest()[:16]
                return f"{host}:u{digest}"
        return host

    def _local_hit(self, key: tuple[str, str], bucket: int) -> int:
        with self._local_lock:
            previous = self._local_counts.get(key)
            if previous is not None:
                self._local_counts.move_to_end(key)
            elif len(self._local_counts) >= _MAX_LOCAL_KEYS:
                cutoff = bucket - 1
                for stale_key, (stale_bucket, _count) in list(self._local_counts.items()):
                    if stale_bucket < cutoff:
                        self._local_counts.pop(stale_key, None)
                while len(self._local_counts) >= _MAX_LOCAL_KEYS:
                    self._local_counts.popitem(last=False)
            count = previous[1] + 1 if previous and previous[0] == bucket else 1
            self._local_counts[key] = (bucket, count)
        return count

    async def _redis_hit(
        self, redis_client: Any, redis_key: str
    ) -> tuple[int, int] | None:
        if redis_client is None:
            return None
        increment = getattr(redis_client, "increment_window", None)
        try:
            if increment is not None:
                # One atomic round-trip: INCR + first-hit EXPIRE + TTL all run
                # inside a single Lua EVAL.
                raw = await increment(redis_key, self._window_seconds)
                count, ttl = int(raw[0]), int(raw[1])
            else:
                # Generic client: still a single pipelined round-trip.
                pipeline_factory = getattr(redis_client, "pipeline", None)
                if pipeline_factory is None:
                    return None
                pipe = pipeline_factory(transaction=True)
                pipe.incr(redis_key)
                pipe.expire(redis_key, self._window_seconds)
                pipe.ttl(redis_key)
                count, _expire, ttl = await pipe.execute()
                count, ttl = int(count), int(ttl)
        except Exception as exc:  # noqa: BLE001 - Redis is optional infrastructure
            if not self._redis_warned:
                self._redis_warned = True
                _log.warning("rate_limit_redis_fallback", error=repr(exc))
            return None
        self._redis_warned = False
        return count, ttl if ttl > 0 else self._window_seconds

    def _decision(
        self,
        *,
        count: int,
        limit: int,
        reset_after_seconds: int,
        scope: str,
        backend: str,
        now: float,
    ) -> RateLimitDecision:
        reset_after = max(1, int(reset_after_seconds))
        return RateLimitDecision(
            allowed=count <= limit,
            limit=limit,
            remaining=max(0, limit - count),
            retry_after_seconds=max(1, math.ceil(reset_after)),
            reset_after_seconds=reset_after,
            scope=scope,
            backend=backend,
        )

    async def check(self, request: Any, redis_client: Any | None = None) -> RateLimitDecision | None:
        if not bool(getattr(self._settings, "rate_limit_enabled", True)):
            return None
        scope_info = self.scope_for(request.method, request.url.path)
        if scope_info is None:
            return None
        scope, limit = scope_info
        now = float(self._clock())
        bucket = int(now // self._window_seconds)
        identity = self._identity(request, scope)
        local_reset = max(1, self._window_seconds - int(now) % self._window_seconds)
        if redis_client is not None:
            redis_key = f"rate_limit:{scope}:{bucket}:{identity}"
            hit = await self._redis_hit(redis_client, redis_key)
            if hit is not None:
                count, ttl = hit
                return self._decision(
                    count=count,
                    limit=limit,
                    reset_after_seconds=ttl,
                    scope=scope,
                    backend="redis",
                    now=now,
                )
        count = self._local_hit((scope, identity), bucket)
        return self._decision(
            count=count,
            limit=limit,
            reset_after_seconds=local_reset,
            scope=scope,
            backend="local",
            now=now,
        )


def build_rate_limit_middleware(
    limiter: RateLimiter,
) -> Callable[[Any, Callable[[Any], Awaitable[Any]]], Awaitable[Any]]:
    async def middleware(request: Any, call_next: Callable[[Any], Awaitable[Any]]) -> Any:
        state = getattr(getattr(request, "app", None), "state", None)
        redis_client = getattr(state, "redis_client", None) if state is not None else None
        try:
            decision = await limiter.check(request, redis_client)
        except asyncio.CancelledError:
            raise
        except Exception as exc:  # noqa: BLE001 - limiter must not break requests
            _log.warning("rate_limit_check_failed", error=repr(exc))
            decision = None
        if decision is None:
            return await call_next(request)
        headers = decision.headers(now=float(limiter.clock()))
        if not decision.allowed:
            correlation_id = getattr(getattr(request, "state", None), "correlation_id", None)
            return JSONResponse(
                status_code=429,
                content=error_body(
                    "rate_limited",
                    "Rate limit exceeded",
                    detail={
                        "scope": decision.scope,
                        "limit": decision.limit,
                        "window_seconds": limiter.window_seconds,
                    },
                    correlation_id=correlation_id,
                ),
                headers=headers,
            )
        response = await call_next(request)
        for name, value in headers.items():
            response.headers[name] = value
        return response

    return middleware
