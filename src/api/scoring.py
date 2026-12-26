"""Adapters between the HTTP layer and the EWS / Cassandra collaborators.

The ML and storage tiers are developed in parallel with this package, so the
adapters here:

* accept the documented method names (``score_from_history``,
  ``score_customer_week``, ``fetch_latest_window``) *and* reasonable variants;
* normalise whatever comes back (``ScoreResult`` model, dict, dataclass) into
  one stable JSON shape;
* translate hard failures into ``503`` instead of pretending a score exists
  (HLD tenet #4 — zero fake data).
"""

from __future__ import annotations

import inspect
import time
from typing import Any, Iterable, Mapping

from ._compat import (
    first_attr,
    get_logger,
    is_awaitable,
    jsonify,
    maybe_await,
    to_dict,
    to_records,
)
from .errors import ServiceUnavailable

__all__ = [
    "call_method",
    "call_supported",
    "fetch_history",
    "fetch_score_traces",
    "normalise_score",
    "score_with_overrides",
    "timed",
]

_log = get_logger("src.api.scoring")

_HISTORY_METHODS = ("fetch_latest_window", "get_latest_window", "fetch_window", "history_window")
_TRACE_METHODS = ("fetch_score_traces", "get_score_traces", "fetch_traces", "score_traces")
_TXN_METHODS = ("fetch_raw_transactions", "get_raw_transactions", "fetch_transactions")

_SCORE_METHODS = ("score_from_history", "score_customer_week", "score_with_overrides", "score")


def call_supported(method: Any, **available: Any) -> Any:
    """Call ``method`` with only the keyword arguments its signature accepts."""

    try:
        signature = inspect.signature(method)
    except (TypeError, ValueError):  # builtins / C callables
        return method(**available)
    params = signature.parameters
    if any(param.kind is inspect.Parameter.VAR_KEYWORD for param in params.values()):
        return method(**available)
    kwargs = {name: value for name, value in available.items() if name in params}
    return method(**kwargs)


async def call_method(target: Any, names: Iterable[str], /, **available: Any) -> tuple[Any, str]:
    """Call the first existing method on ``target`` with signature-filtered kwargs."""

    for name in names:
        method = getattr(target, name, None)
        if not callable(method):
            continue
        result = call_supported(method, **available)
        return await maybe_await(result), name
    raise ServiceUnavailable(
        "Required collaborator method is missing",
        detail={"expected_one_of": list(names), "target": type(target).__name__},
    )


async def fetch_history(
    cassandra: Any,
    customer_id: str,
    *,
    up_to_week: Any | None = None,
    limit: int = 12,
) -> list[dict[str, Any]]:
    """Read the causal 12-week window (``<= up_to_week``) as JSON records."""

    try:
        result, _ = await call_method(
            cassandra,
            _HISTORY_METHODS,
            customer_id=customer_id,
            up_to_week=up_to_week,
            limit=limit,
        )
    except ServiceUnavailable as exc:
        if exc.detail.get("expected_one_of"):
            raise
        raise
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
    """Read persisted 11-stage timing traces (read-only)."""

    try:
        result, _ = await call_method(
            cassandra, _TRACE_METHODS, customer_id=customer_id, limit=limit
        )
    except ServiceUnavailable as exc:
        if exc.detail.get("expected_one_of"):
            return []
        raise
    except Exception as exc:  # noqa: BLE001 - traces are best-effort
        _log.warning("score_trace_read_failed", customer_id=customer_id, error=repr(exc))
        return []
    return to_records(result)


def normalise_score(result: Any) -> dict[str, Any]:
    """Stable JSON view of a ``ScoreResult`` (model / dict / dataclass)."""

    data = to_dict(result)
    attribution = data.get("attribution")
    attribution_dict = to_dict(attribution) if attribution is not None else {}

    risk_score = first_attr(
        data,
        ("risk_score", "calibrated_probability", "calibrated_prob", "probability", "risk"),
        None,
    )
    tier = first_attr(data, ("risk_tier", "tier", "new_tier"), None)

    factors = first_attr(
        data,
        ("top_factors", "top_drivers", "drivers", "shap", "factors"),
        attribution_dict.get("factors") if attribution_dict else None,
    )
    attention = first_attr(
        data,
        ("attention_weights", "attention", "attention_by_week"),
        attribution_dict.get("attention_weights") if attribution_dict else None,
    )

    normalized = {
        "risk_score": _as_float(risk_score),
        "risk_tier": _as_str(tier),
        "lgb_prob": _as_float(first_attr(data, ("lgb_prob", "lgb_probability"), None)),
        "gru_prob": _as_float(first_attr(data, ("gru_prob", "gru_probability"), None)),
        "model_version": _as_str(first_attr(data, ("model_version", "version"), None)),
        "top_factors": jsonify(list(factors or [])),
        "attention_weights": jsonify(list(attention or [])),
        "fired_rules": jsonify(list(first_attr(data, ("fired_rules", "rules"), []) or [])),
        "stages": jsonify(first_attr(data, ("stages", "trace", "stage_trace"), []) or []),
        "latency_ms": _as_float(
            first_attr(data, ("total_ms", "latency_ms", "scoring_latency_ms", "elapsed_ms"), None)
        ),
        "observation_week": _as_str(first_attr(data, ("observation_week", "week"), None)),
        "customer_id": _as_str(first_attr(data, ("customer_id",), None)),
    }
    # Keep any extra attribution keys (counterfactual deltas etc.) reachable.
    if attribution_dict:
        normalized["attribution"] = jsonify(attribution_dict)
    for key, value in data.items():
        if key not in normalized and key not in {"attribution"}:
            normalized.setdefault(key, jsonify(value))
    return normalized


def _as_float(value: Any) -> float | None:
    if value is None:
        return None
    try:
        number = float(value)
    except (TypeError, ValueError):
        return None
    if number != number:  # NaN
        return None
    return number


def _as_str(value: Any) -> str | None:
    if value is None:
        return None
    text = getattr(value, "value", value)
    return str(text)


def _as_frame(history: Any) -> Any:
    """Return a DataFrame for the scorer (records are accepted as a fallback)."""

    if history is None:
        return None
    if history.__class__.__name__ == "DataFrame":
        return history
    if isinstance(history, (list, tuple)):
        try:
            import pandas as pd

            return pd.DataFrame(list(history))
        except Exception:  # noqa: BLE001 - no pandas: let the scorer decide
            return list(history)
    return history


def _as_date(value: Any) -> Any:
    """Coerce an ISO week string to ``datetime.date`` (the scorer's contract)."""

    if value is None or not isinstance(value, str):
        return value
    try:
        import datetime as _dt

        return _dt.date.fromisoformat(value[:10])
    except ValueError:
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
    available = {
        "customer_id": customer_id,
        "observation_week": week,
        "up_to_week": week,
        "hist_df": frame,
        "history": frame,
        "overrides": dict(overrides or {}),
        "explain_seq": explain_seq,
        "overrides_are_delta": True,
    }
    # Prefer history-based scoring when a window is available: it needs no
    # injected loader and is the exact LLD §5.1 entry point.
    order = list(_SCORE_METHODS)
    if frame is not None and "score_from_history" in order:
        order.remove("score_from_history")
        order.insert(0, "score_from_history")
    last_error: Exception | None = None
    for name in order:
        method = getattr(scorer, name, None)
        if not callable(method):
            continue
        try:
            result = call_supported(method, **available)
            if is_awaitable(result):
                result = await result
            return normalise_score(result)
        except TypeError as exc:  # signature mismatch, try the next spelling
            last_error = exc
            continue
        except Exception as exc:  # noqa: BLE001 - model/bundle failure
            raise ServiceUnavailable(
                "EWS scoring failed",
                detail={"customer_id": customer_id, "error": repr(exc)},
            ) from exc

    raise ServiceUnavailable(
        "EWS scorer does not expose a supported scoring method",
        detail={
            "expected_one_of": list(_SCORE_METHODS),
            "error": repr(last_error) if last_error else None,
        },
    )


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
