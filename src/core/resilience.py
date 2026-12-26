"""In-process circuit breaking and retry primitives for external dependencies.

Kafka, PostgreSQL, Cassandra and Redis already use client-level retries,
pooling, timeouts, DLQ routing and readiness/health degradation.  This module
protects synchronous request paths from *external* providers (LLM APIs,
messaging providers, speech recognition) where repeated failures would
otherwise turn every request into a timeout/retry storm:

    CLOSED --(threshold failures)--> OPEN
       ^                              |
       |                       (recovery timeout)
       |                              v
       +----(probe succeeds)---- HALF_OPEN
              (probe fails) --> OPEN

State transitions and fail-fast rejections are exported as Prometheus
metrics by :mod:`src.core.metrics`.  The breaker is thread-safe so sync
scoring threads and async event loops can share it safely.
"""

from __future__ import annotations

import inspect
import random
import threading
import time
from typing import Any, Awaitable, Callable, Optional

from src.core.config import Settings, get_settings
from src.core.logging import get_logger
from src.core.metrics import record_circuit_rejection, record_circuit_transition

__all__ = [
    "CLOSED",
    "OPEN",
    "HALF_OPEN",
    "CircuitOpenError",
    "CircuitBreaker",
    "compute_backoff",
    "is_retryable_http_status",
    "get_circuit_breaker",
    "reset_circuit_breakers",
]

logger = get_logger(__name__)

CLOSED = "closed"
OPEN = "open"
HALF_OPEN = "half_open"

_RETRYABLE_HTTP_STATUSES = frozenset({408, 425, 429})


class CircuitOpenError(RuntimeError):
    """Raised when a breaker is open and the call must fail fast."""

    def __init__(
        self,
        breaker: str,
        retry_after_seconds: float = 0.0,
        *,
        state: str = OPEN,
    ) -> None:
        self.breaker = breaker
        self.retry_after_seconds = max(0.0, float(retry_after_seconds))
        self.state = state
        if state == HALF_OPEN:
            detail = "half-open probe capacity exhausted"
        else:
            detail = f"retry after {self.retry_after_seconds:.1f}s"
        super().__init__(f"circuit breaker '{breaker}' is {state}: {detail}")


class CircuitBreaker:
    """Thread-safe three-state circuit breaker with bounded half-open probes."""

    def __init__(
        self,
        name: str,
        *,
        failure_threshold: Optional[int] = None,
        recovery_timeout_seconds: Optional[float] = None,
        half_open_max_calls: Optional[int] = None,
        clock: Callable[[], float] = time.monotonic,
    ) -> None:
        settings = get_settings()
        self.name = name
        self.failure_threshold = int(
            failure_threshold
            if failure_threshold is not None
            else settings.circuit_breaker_failure_threshold
        )
        self.recovery_timeout_seconds = float(
            recovery_timeout_seconds
            if recovery_timeout_seconds is not None
            else settings.circuit_breaker_recovery_timeout_seconds
        )
        self.half_open_max_calls = int(
            half_open_max_calls
            if half_open_max_calls is not None
            else settings.circuit_breaker_half_open_max_calls
        )
        if self.failure_threshold < 1:
            raise ValueError("failure_threshold must be >= 1")
        if self.recovery_timeout_seconds <= 0:
            raise ValueError("recovery_timeout_seconds must be > 0")
        if self.half_open_max_calls < 1:
            raise ValueError("half_open_max_calls must be >= 1")

        self._clock = clock
        self._lock = threading.Lock()
        self._state = CLOSED
        self._failures = 0
        self._opened_at: float | None = None
        self._half_open_in_flight = 0
        record_circuit_transition(breaker=self.name, to_state=CLOSED)

    @property
    def state(self) -> str:
        with self._lock:
            return self._state

    @property
    def failures(self) -> int:
        with self._lock:
            return self._failures

    def snapshot(self) -> dict[str, Any]:
        """Point-in-time observability view (used by health/tests)."""
        with self._lock:
            state = self._state
            retry_after = 0.0
            if state == OPEN and self._opened_at is not None:
                elapsed = self._clock() - self._opened_at
                retry_after = max(0.0, self.recovery_timeout_seconds - elapsed)
            return {
                "name": self.name,
                "state": state,
                "failures": self._failures,
                "failure_threshold": self.failure_threshold,
                "recovery_timeout_seconds": self.recovery_timeout_seconds,
                "half_open_in_flight": self._half_open_in_flight,
                "retry_after_seconds": round(retry_after, 3),
            }

    def before_call(self) -> None:
        """Admit a call or raise :class:`CircuitOpenError` without calling out."""
        now = self._clock()
        with self._lock:
            if self._state == OPEN:
                opened_at = self._opened_at if self._opened_at is not None else now
                elapsed = now - opened_at
                if elapsed < self.recovery_timeout_seconds:
                    retry_after = self.recovery_timeout_seconds - elapsed
                    record_circuit_rejection(breaker=self.name)
                    raise CircuitOpenError(
                        self.name, retry_after, state=OPEN
                    )
                self._transition_locked(HALF_OPEN)
                self._half_open_in_flight = 0
            if self._state == HALF_OPEN:
                if self._half_open_in_flight >= self.half_open_max_calls:
                    record_circuit_rejection(breaker=self.name)
                    raise CircuitOpenError(
                        self.name, 0.0, state=HALF_OPEN
                    )
                self._half_open_in_flight += 1

    def record_success(self) -> None:
        """Record a successful dependency call; closes half-open/closed breakers."""
        with self._lock:
            if self._state != CLOSED:
                self._transition_locked(CLOSED)
            self._failures = 0
            self._opened_at = None
            self._half_open_in_flight = 0

    def record_failure(self) -> None:
        """Record a failed dependency call; may open the breaker."""
        now = self._clock()
        with self._lock:
            if self._state == HALF_OPEN:
                self._failures = max(self._failures + 1, self.failure_threshold)
                self._opened_at = now
                self._half_open_in_flight = 0
                self._transition_locked(OPEN)
                return
            if self._state == OPEN:
                return
            self._failures += 1
            if self._failures >= self.failure_threshold:
                self._opened_at = now
                self._transition_locked(OPEN)

    def release_probe(self) -> None:
        """Release a half-open probe slot without recording success/failure.

        Used when a caller is cancelled (shutdown/task cancellation) after being
        admitted, so the breaker is not stuck waiting on a dead probe.
        """
        with self._lock:
            if self._state == HALF_OPEN and self._half_open_in_flight > 0:
                self._half_open_in_flight -= 1

    def call(self, fn: Callable[..., Any], *args: Any, **kwargs: Any) -> Any:
        """Execute ``fn`` through the breaker (sync return or awaitable)."""
        self.before_call()
        try:
            result = fn(*args, **kwargs)
            if inspect.isawaitable(result):
                return _await_through_breaker(self, result)
        except Exception:
            self.record_failure()
            raise
        except BaseException:
            self.release_probe()
            raise
        self.record_success()
        return result

    async def acall(self, fn: Callable[..., Any], *args: Any, **kwargs: Any) -> Any:
        """Async-friendly variant that awaits the call through the breaker."""
        self.before_call()
        try:
            result = fn(*args, **kwargs)
            if inspect.isawaitable(result):
                result = await result
        except Exception:
            self.record_failure()
            raise
        except BaseException:
            self.release_probe()
            raise
        self.record_success()
        return result

    def _transition_locked(self, new_state: str) -> None:
        old_state = self._state
        self._state = new_state
        if new_state == CLOSED:
            self._opened_at = None
        record_circuit_transition(breaker=self.name, to_state=new_state)
        logger.info(
            "circuit_breaker_state_changed",
            breaker=self.name,
            from_state=old_state,
            to_state=new_state,
            failures=self._failures,
        )


async def _await_through_breaker(
    breaker: CircuitBreaker, awaitable: Awaitable[Any]
) -> Any:
    """Finish the sync-wrapper path when ``fn`` returned an awaitable.

    ``CircuitBreaker.call`` already admitted the call; async callers should
    normally use :meth:`CircuitBreaker.acall` instead.
    """
    try:
        result = await awaitable
    except Exception:
        breaker.record_failure()
        raise
    except BaseException:
        breaker.release_probe()
        raise
    breaker.record_success()
    return result


_REGISTRY: dict[str, CircuitBreaker] = {}
_REGISTRY_LOCK = threading.Lock()


def get_circuit_breaker(
    name: str,
    *,
    settings: Settings | None = None,
    failure_threshold: int | None = None,
    recovery_timeout_seconds: float | None = None,
    half_open_max_calls: int | None = None,
) -> CircuitBreaker:
    """Process-wide shared breaker (e.g. per-session ASR clients share one)."""
    with _REGISTRY_LOCK:
        existing = _REGISTRY.get(name)
        if existing is not None:
            return existing
        resolved = settings or get_settings()
        breaker = CircuitBreaker(
            name,
            failure_threshold=(
                failure_threshold
                if failure_threshold is not None
                else resolved.circuit_breaker_failure_threshold
            ),
            recovery_timeout_seconds=(
                recovery_timeout_seconds
                if recovery_timeout_seconds is not None
                else resolved.circuit_breaker_recovery_timeout_seconds
            ),
            half_open_max_calls=(
                half_open_max_calls
                if half_open_max_calls is not None
                else resolved.circuit_breaker_half_open_max_calls
            ),
        )
        _REGISTRY[name] = breaker
        return breaker


def reset_circuit_breakers() -> None:
    """Clear the process registry (tests / process shutdown hooks)."""
    with _REGISTRY_LOCK:
        _REGISTRY.clear()


def compute_backoff(
    attempt: int,
    base_delay: float,
    max_delay: float,
    *,
    jitter: float = 0.0,
    random_fn: Callable[[float, float], float] = random.uniform,
) -> float:
    """Bounded exponential backoff for retry attempt ``attempt`` (0-based)."""
    exponent = min(max(0, int(attempt)), 20)
    delay = max(0.0, float(base_delay)) * (2**exponent)
    delay = min(delay, max(0.0, float(max_delay)))
    if jitter > 0:
        delay = min(max_delay, delay + random_fn(0.0, jitter))
    return max(0.0, delay)


def is_retryable_http_status(status_code: int) -> bool:
    """True for transient HTTP failures worth an idempotent/backoff retry."""
    return status_code in _RETRYABLE_HTTP_STATUSES or 500 <= status_code < 600
