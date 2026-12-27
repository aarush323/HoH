"""Canonical adapters between the HTTP layer and the EWS / Cassandra collaborators.

Each collaborator has one authoritative contract:

* Cassandra: ``fetch_latest_window(customer_id, up_to_week=..., limit=...)``
  and ``fetch_score_traces(customer_id, limit=...)`` (synchronous driver calls,
  offloaded off the event loop);
* EWS: ``ScorerService.score_from_history(hist_df, overrides=...,
  explain_seq=..., customer_id=..., observation_week=...)`` (synchronous model
  work, offloaded off the event loop).

Hard failures map to ``503`` instead of pretending a score exists (HLD tenet #4
— zero fake data).
"""

from __future__ import annotations

import asyncio
import functools
import threading
import time
from concurrent.futures import ThreadPoolExecutor
from typing import Any, Mapping

from ..core.config import get_settings
from ..core.logging import get_logger
from ..core.utils import (
    as_str,
    call_maybe_async,
    coerce_float,
    jsonable,
    parse_date,
    to_mapping,
    to_records,
)
from .errors import ServiceUnavailable

__all__ = [
    "fetch_history",
    "fetch_score_traces",
    "normalise_score",
    "score_before_after",
    "score_with_overrides",
    "timed",
]

_log = get_logger("src.api.scoring")

# ---------------------------------------------------------------------------
# Dedicated inference executor
# ---------------------------------------------------------------------------
# Model scoring is CPU-bound and serialises on ``ScorerService``'s own
# threading semaphore.  Running it on the event loop's single default
# ThreadPoolExecutor starves *unrelated* offloads (Cassandra reads, readiness
# probes) behind it -- classic head-of-line blocking.  A dedicated pool, sized
# from ``ews_inference_max_concurrency``, keeps inference concurrency aligned
# with the model's own admission limit without touching the shared default pool.
_INFERENCE_EXECUTOR: ThreadPoolExecutor | None = None
_INFERENCE_EXECUTOR_LOCK = threading.Lock()


def _inference_max_workers() -> int:
    try:
        return max(1, int(get_settings().ews_inference_max_concurrency))
    except Exception:  # noqa: BLE001 - settings should never break scoring
        return 8


def _inference_executor() -> ThreadPoolExecutor:
    global _INFERENCE_EXECUTOR
    if _INFERENCE_EXECUTOR is not None:
        return _INFERENCE_EXECUTOR
    with _INFERENCE_EXECUTOR_LOCK:
        if _INFERENCE_EXECUTOR is None:
            _INFERENCE_EXECUTOR = ThreadPoolExecutor(
                max_workers=_inference_max_workers(),
                thread_name_prefix="ews-inference",
            )
    return _INFERENCE_EXECUTOR


async def _run_inference(fn: Any, /, *args: Any, **kwargs: Any) -> Any:
    """Run a scorer callable on the inference pool (async callables inline)."""

    if asyncio.iscoroutinefunction(fn):
        return await fn(*args, **kwargs)
    loop = asyncio.get_running_loop()
    call = functools.partial(fn, *args, **kwargs)
    result = await loop.run_in_executor(_inference_executor(), call)
    if asyncio.iscoroutine(result):
        result = await result
    return result


async def fetch_history(
    cassandra: Any,
    customer_id: str,
    *,
    up_to_week: Any | None = None,
    limit: int = 12,
) -> list[dict[str, Any]]:
    """Read the causal 12-week window (``<= up_to_week``) as JSON records."""

    try:
        result = await call_maybe_async(
            cassandra.fetch_latest_window,
            customer_id,
            up_to_week=up_to_week,
            limit=limit,
        )
    except Exception as exc:  # noqa: BLE001 - Cassandra down / schema drift
        raise ServiceUnavailable(
            "Cassandra history read failed",
            detail={"customer_id": customer_id, "error": repr(exc)},
        ) from exc
    return to_records(result)


async def fetch_score_traces(
    cassandra: Any,
    customer_id: str,
    *,
    limit: int = 24,
) -> list[dict[str, Any]]:
    """Read persisted 11-stage timing traces (read-only, best effort)."""

    try:
        result = await call_maybe_async(
            cassandra.fetch_score_traces,
            customer_id,
            limit=limit,
        )
    except Exception as exc:  # noqa: BLE001 - traces are best-effort
        _log.warning("score_trace_read_failed", customer_id=customer_id, error=repr(exc))
        return []
    return to_records(result)


def normalise_score(result: Any) -> dict[str, Any]:
    """Stable JSON view of a canonical ``ScoreResult``."""

    data = to_mapping(result)
    normalized = {
        "risk_score": coerce_float(data.get("risk_score")),
        "risk_tier": as_str(data.get("risk_tier")),
        "lgb_prob": coerce_float(data.get("lgb_prob")),
        "gru_prob": coerce_float(data.get("gru_prob")),
        "model_version": as_str(data.get("model_version")),
        "top_factors": jsonable(list(data.get("top_factors") or [])),
        "attention_weights": jsonable(list(data.get("attention_weights") or [])),
        "fired_rules": jsonable(list(data.get("fired_rules") or [])),
        "stages": jsonable(data.get("stages") or []),
        "latency_ms": coerce_float(data.get("total_ms")),
        "observation_week": as_str(data.get("observation_week")),
        "customer_id": as_str(data.get("customer_id")),
    }
    for key, value in data.items():
        if key not in normalized:
            normalized.setdefault(key, jsonable(value))
    return normalized


def _as_frame(history: Any) -> Any:
    """Return a DataFrame for the scorer (records are accepted as a fallback)."""

    if history is None:
        return None
    if history.__class__.__name__ == "DataFrame":
        return history
    if isinstance(history, (list, tuple)):
        try:
            import pandas as pd
        except ImportError:
            return list(history)
        return pd.DataFrame(list(history))
    return history


def _as_date(value: Any) -> Any:
    """Coerce an ISO week value to ``datetime.date`` (the scorer's contract)."""

    if value is None:
        return None
    try:
        return parse_date(value)
    except (TypeError, ValueError):
        return value


async def score_with_overrides(
    scorer: Any,
    *,
    customer_id: str,
    observation_week: Any | None = None,
    history: Any | None = None,
    overrides: Mapping[str, float] | None = None,
    explain_seq: bool = False,
) -> dict[str, Any]:
    """Run the EWS ensemble with optional feature overrides (What-If path)."""

    if scorer is None:
        raise ServiceUnavailable("EWS scorer is not available")

    frame = _as_frame(history)
    week = _as_date(observation_week)
    try:
        result = await _run_inference(
            scorer.score_from_history,
            frame,
            overrides=dict(overrides or {}),
            explain_seq=explain_seq,
            customer_id=customer_id,
            observation_week=week,
        )
    except Exception as exc:  # noqa: BLE001 - model/bundle failure
        raise ServiceUnavailable(
            "EWS scoring failed",
            detail={"customer_id": customer_id, "error": repr(exc)},
        ) from exc
    return normalise_score(result)


async def score_before_after(
    scorer: Any,
    *,
    customer_id: str,
    observation_week: Any | None = None,
    history: Any | None = None,
    overrides: Mapping[str, float] | None = None,
    explain_seq: bool = False,
) -> tuple[dict[str, Any], dict[str, Any]]:
    """Score the baseline and the counterfactual in one inference round-trip.

    The baseline is always the *same* history without overrides.  When the
    scorer is synchronous, both scores run back-to-back inside a single
    executor submission so the second call reuses warm thread-local model
    state instead of paying a second dispatch + queue hop.  Async scorers
    (test fakes / remote bundles) are driven sequentially, unchanged.
    """

    if scorer is None:
        raise ServiceUnavailable("EWS scorer is not available")

    method = getattr(scorer, "score_from_history", None)
    if method is None:
        raise ServiceUnavailable("EWS scorer is not available")

    counterfactual = dict(overrides or {})

    if asyncio.iscoroutinefunction(method):
        before = await score_with_overrides(
            scorer,
            customer_id=customer_id,
            observation_week=observation_week,
            history=history,
            overrides={},
            explain_seq=False,
        )
        if not counterfactual:
            return before, before
        after = await score_with_overrides(
            scorer,
            customer_id=customer_id,
            observation_week=observation_week,
            history=history,
            overrides=counterfactual,
            explain_seq=explain_seq,
        )
        return before, after

    frame = _as_frame(history)
    week = _as_date(observation_week)

    def _score_pair() -> tuple[dict[str, Any], dict[str, Any]]:
        base = method(
            frame,
            overrides={},
            explain_seq=False,
            customer_id=customer_id,
            observation_week=week,
        )
        if counterfactual:
            counter = method(
                frame,
                overrides=dict(counterfactual),
                explain_seq=explain_seq,
                customer_id=customer_id,
                observation_week=week,
            )
        else:
            counter = base
        return normalise_score(base), normalise_score(counter)

    try:
        return await _run_inference(_score_pair)
    except Exception as exc:  # noqa: BLE001 - model/bundle failure
        raise ServiceUnavailable(
            "EWS scoring failed",
            detail={"customer_id": customer_id, "error": repr(exc)},
        ) from exc


class timed:
    """Context manager measuring wall-clock milliseconds."""

    def __init__(self) -> None:
        self.ms: float = 0.0
        self._start = 0.0

    def __enter__(self) -> "timed":
        self._start = time.perf_counter()
        return self

    def __exit__(self, *_exc: Any) -> None:
        self.ms = (time.perf_counter() - self._start) * 1000.0
