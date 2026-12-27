"""``/api/customers`` — watchlist, Customer 360, read-only journey, What-If.

Read-only guarantees:

* ``GET /api/customers/{id}/journey`` only ever calls read methods on the
  Cassandra store / repos.  No insert, upsert, update or delete is reachable
  from this module.
* ``POST .../score/what-if`` and ``.../transactions/analyze`` score in memory
  against the Causal history window; they never persist a prediction.
"""

from __future__ import annotations

import asyncio
from typing import Any, Literal

from fastapi import APIRouter, Depends, Query, Request

from ...core.utils import jsonable, to_mapping, to_records
from ...domain.enums import HARD_STOP_RULES
from ..auth import Principal, require_role
from ..deps import (
    get_cassandra,
    get_customers_repo,
    get_interventions_repo,
    get_predictions_repo,
    get_scorer,
    get_txn_intelligence,
)
from ..errors import NotFound, ServiceUnavailable, UnprocessableEntity
from ..schemas import (
    CustomerDetailResponse,
    CustomerListResponse,
    JourneyResponse,
    TxnAnalyzeRequest,
    TxnAnalyzeResponse,
    WhatIfRequest,
    WhatIfResponse,
)
from ..scoring import (
    fetch_history,
    fetch_score_traces,
    score_before_after,
    timed,
)

router = APIRouter(prefix="/api/customers", tags=["customers"])

#: Sortable watchlist columns (mirrors ``src.storage.postgres.repos.customers._SORTABLE``).
SORTABLE_COLUMNS = frozenset(
    {
        "customer_id",
        "full_name",
        "risk_score",
        "latest_risk_score",  # accepted alias -> "risk_score"
        "risk_tier",
        "latest_week",
        "monthly_income_inr",
        "emi_amount_inr",
        "geography_zone",
        "updated_at",
    }
)

_SORT_ALIASES = {"latest_risk_score": "risk_score"}

COMPLIANCE_FLAGS: tuple[tuple[str, str], ...] = tuple(HARD_STOP_RULES.items())

# ---------------------------------------------------------------------------
# helpers
# ---------------------------------------------------------------------------


def _attention_series(weights: Any) -> list[dict[str, Any]]:
    """Normalise AttnGRU attention (``list[float]`` or dicts) for the UI."""

    if not weights:
        return []
    series: list[dict[str, Any]] = []
    for index, item in enumerate(weights):
        if isinstance(item, dict):
            series.append(jsonable(item))
        else:
            try:
                series.append({"week": index + 1, "weight": float(item)})
            except (TypeError, ValueError):
                continue
    return series


def _compliance(customer: dict[str, Any]) -> dict[str, Any]:
    state = {flag: bool(customer.get(flag, False)) for flag, _ in COMPLIANCE_FLAGS}
    reasons = [reason for flag, reason in COMPLIANCE_FLAGS if state[flag]]
    return {**state, "hard_stop": bool(reasons), "hard_stop_reasons": reasons}


async def _get_customer(repo: Any, customer_id: str) -> dict[str, Any]:
    try:
        result = await repo.get(customer_id)
    except ServiceUnavailable:
        raise
    except Exception as exc:  # noqa: BLE001 - DB error surfaced honestly
        raise ServiceUnavailable(
            "Customer lookup failed", detail={"customer_id": customer_id, "error": repr(exc)}
        ) from exc
    customer = to_mapping(result)
    if not customer:
        raise NotFound("Customer not found", detail={"customer_id": customer_id})
    return customer


async def _latest_prediction(repo: Any | None, customer_id: str) -> dict[str, Any] | None:
    if repo is None:
        return None
    try:
        result = await repo.latest(customer_id)
    except ServiceUnavailable:
        raise
    except Exception:  # noqa: BLE001 - prediction history is optional context
        return None
    prediction = to_mapping(result)
    return jsonable(prediction) if prediction else None


async def _history(
    cassandra: Any,
    customer_id: str,
    *,
    observation_week: str | None = None,
    limit: int = 12,
) -> list[dict[str, Any]]:
    return await fetch_history(
        cassandra, customer_id, up_to_week=observation_week, limit=limit
    )


def _observed_week(history: list[dict[str, Any]], explicit: str | None) -> str | None:
    if explicit:
        return explicit
    weeks = [str(entry.get("observation_week")) for entry in history if entry.get("observation_week")]
    return max(weeks) if weeks else None


async def _run_what_if(
    *,
    scorer: Any,
    customer_id: str,
    observation_week: str | None,
    history: list[dict[str, Any]],
    overrides: dict[str, float],
    explain_seq: bool,
) -> WhatIfResponse:
    with timed() as clock:
        # One inference round-trip for both scores (sync scorers run before +
        # after back-to-back inside a single executor submission).
        before, after = await score_before_after(
            scorer,
            customer_id=customer_id,
            observation_week=observation_week,
            history=history,
            overrides=overrides,
            explain_seq=explain_seq,
        )

    risk_before = before.get("risk_score")
    risk_after = after.get("risk_score")
    if risk_before is None or risk_after is None:
        raise ServiceUnavailable(
            "EWS scorer returned no calibrated probability",
            detail={"customer_id": customer_id},
        )
    risk_before = float(risk_before)
    risk_after = float(risk_after)
    delta_pct = ((risk_after - risk_before) / risk_before * 100.0) if risk_before else 0.0

    return WhatIfResponse(
        customer_id=customer_id,
        risk_before=round(risk_before, 6),
        risk_after=round(risk_after, 6),
        risk_delta_pct=round(delta_pct, 4),
        new_tier=str(after.get("risk_tier") or "Unknown"),
        previous_tier=before.get("risk_tier"),
        model_version=after.get("model_version") or before.get("model_version"),
        latency_ms=round(clock.ms, 3),
        scoring_latency_ms=after.get("latency_ms"),
        overrides_applied=dict(overrides),
        driver_changes=_driver_changes(before, after),
        observation_week=observation_week,
        risk_before_tier=before.get("risk_tier"),
        top_factors=after.get("top_factors", []),
        attention_weights=after.get("attention_weights", []),
        fired_rules=after.get("fired_rules", []),
        stages=after.get("stages", []),
    )


def _driver_changes(before: dict[str, Any], after: dict[str, Any]) -> list[dict[str, Any]]:
    """Top additive-driver movements between the baseline and counterfactual."""

    def _map(score: dict[str, Any]) -> dict[str, float]:
        out: dict[str, float] = {}
        for factor in score.get("top_factors") or []:
            if not isinstance(factor, dict):
                continue
            name = factor.get("feature")
            value = factor.get("log_odds_contribution")
            if name is None or value is None:
                continue
            try:
                out[str(name)] = float(value)
            except (TypeError, ValueError):
                continue
        return out

    base, counter = _map(before), _map(after)
    changes = [
        {"feature": name, "before": base.get(name), "after": counter.get(name, 0.0),
         "delta": counter.get(name, 0.0) - base.get(name, 0.0)}
        for name in set(base) | set(counter)
    ]
    changes.sort(key=lambda item: abs(item["delta"]), reverse=True)
    return changes[:8]


# ---------------------------------------------------------------------------
# optional-collaborator dependencies (degrade instead of failing the request)
# ---------------------------------------------------------------------------


def _optional_predictions(request: Request) -> Any | None:
    try:
        return get_predictions_repo(request)
    except ServiceUnavailable:
        return None


def _optional_cassandra(request: Request) -> Any | None:
    try:
        return get_cassandra(request)
    except ServiceUnavailable:
        return None


def _optional_interventions(request: Request) -> Any | None:
    try:
        return get_interventions_repo(request)
    except ServiceUnavailable:
        return None


# ---------------------------------------------------------------------------
# routes
# ---------------------------------------------------------------------------


@router.get("", response_model=CustomerListResponse)
async def list_customers(
    tier: str | None = Query(default=None, max_length=16),
    shock_type: str | None = Query(default=None, max_length=64),
    geography: str | None = Query(default=None, max_length=64),
    q: str | None = Query(default=None, max_length=120),
    limit: int = Query(default=50, ge=1, le=200),
    offset: int = Query(default=0, ge=0),
    sort: str = Query(default="latest_risk_score"),
    order: Literal["asc", "desc"] = Query(default="desc"),
    repo: Any = Depends(get_customers_repo),
    principal: Principal = Depends(require_role("ANALYST")),
) -> CustomerListResponse:
    """Paginated, sortable, filterable watchlist backed by real SQL."""

    if sort not in SORTABLE_COLUMNS:
        raise UnprocessableEntity(
            "Unsupported sort column",
            detail={"sort": sort, "allowed": sorted(SORTABLE_COLUMNS)},
        )

    order_by = _SORT_ALIASES.get(sort, sort)
    filters = {
        "tier": tier,
        "shock_type": shock_type,
        "geography": geography,
        "q": q,
        "order_by": order_by,
        "direction": order,
        "limit": limit,
        "offset": offset,
    }
    try:
        result = await repo.list_watchlist(**filters)
    except ServiceUnavailable:
        raise
    except Exception as exc:  # noqa: BLE001
        raise ServiceUnavailable(
            "Watchlist query failed", detail={"error": repr(exc)}
        ) from exc

    items, total = _normalise_page(result)
    return CustomerListResponse(items=items, total=total, limit=limit, offset=offset)


def _normalise_page(result: Any) -> tuple[list[dict[str, Any]], int]:
    data = to_mapping(result)
    rows = to_records(data.get("items") or [])
    return rows, int(data.get("total") or 0)


@router.get("/{customer_id}", response_model=CustomerDetailResponse)
async def customer_detail(
    customer_id: str,
    repo: Any = Depends(get_customers_repo),
    predictions_repo: Any | None = Depends(_optional_predictions),
    cassandra: Any | None = Depends(_optional_cassandra),
    principal: Principal = Depends(require_role("ANALYST")),
) -> CustomerDetailResponse:
    """Profile + compliance flags + 12w Cassandra history + latest score."""

    customer = await _get_customer(repo, customer_id)
    degraded: list[str] = []

    async def _safe_history() -> list[dict[str, Any]] | None:
        if cassandra is None:
            return None
        try:
            return await _history(cassandra, customer_id)
        except ServiceUnavailable:
            return None

    async def _safe_prediction() -> dict[str, Any] | None:
        if predictions_repo is None:
            return None
        return await _latest_prediction(predictions_repo, customer_id)

    history_result, prediction = await asyncio.gather(
        _safe_history(), _safe_prediction()
    )
    history = history_result or []
    if history_result is None:
        degraded.append("cassandra")
    if predictions_repo is None:
        degraded.append("predictions")

    score = None
    if prediction:
        score = {
            "risk_score": prediction.get("risk_score"),
            "risk_tier": prediction.get("risk_tier"),
            "lgb_prob": prediction.get("lgb_prob"),
            "gru_prob": prediction.get("gru_prob"),
            "model_version": prediction.get("model_version"),
            "observation_week": prediction.get("observation_week"),
            "predicted_at": prediction.get("predicted_at"),
        }

    return CustomerDetailResponse(
        customer=jsonable(customer),
        compliance=_compliance(customer),
        history=history,
        latest_prediction=prediction,
        score=score,
        shap=jsonable(prediction.get("top_factors") if prediction else []) or [],
        attention=_attention_series(prediction.get("attention_weights") if prediction else None),
        degraded=degraded,
    )


@router.get("/{customer_id}/journey", response_model=JourneyResponse)
async def customer_journey(
    customer_id: str,
    repo: Any = Depends(get_customers_repo),
    cassandra: Any = Depends(get_cassandra),
    interventions_repo: Any | None = Depends(_optional_interventions),
    principal: Principal = Depends(require_role("ANALYST")),
) -> JourneyResponse:
    """READ-ONLY week-by-week score timeline + 11-stage traces (never mutates)."""

    await _get_customer(repo, customer_id)

    async def _journey_interventions() -> list[dict[str, Any]]:
        if interventions_repo is None:
            return []
        try:
            result = await interventions_repo.list_interventions(
                customer_id=customer_id,
                limit=100,
                offset=0,
            )
        except ServiceUnavailable:
            return []
        except Exception:  # noqa: BLE001 - read-only context, never fatal
            return []
        rows, _total = _normalise_page(result)
        return rows

    history, traces, interventions = await asyncio.gather(
        _history(cassandra, customer_id, limit=52),
        fetch_score_traces(cassandra, customer_id, limit=24),
        _journey_interventions(),
    )

    timeline = sorted(
        history,
        key=lambda entry: str(entry.get("observation_week") or ""),
    )

    return JourneyResponse(
        customer_id=customer_id,
        read_only=True,
        timeline=timeline,
        traces=traces,
        interventions=interventions,
    )


@router.post("/{customer_id}/score/what-if", response_model=WhatIfResponse)
async def what_if(
    customer_id: str,
    body: WhatIfRequest,
    repo: Any = Depends(get_customers_repo),
    cassandra: Any = Depends(get_cassandra),
    scorer: Any = Depends(get_scorer),
    principal: Principal = Depends(require_role("ANALYST")),
) -> WhatIfResponse:
    """Live counterfactual re-scoring with editable behavioural overrides."""

    # The profile lookup and the causal history are independent reads: issue
    # them together so the request pays one round-trip instead of two.
    _, history = await asyncio.gather(
        _get_customer(repo, customer_id),
        _history(cassandra, customer_id, limit=12),
    )
    observation_week = _observed_week(history, body.observation_week)
    return await _run_what_if(
        scorer=scorer,
        customer_id=customer_id,
        observation_week=observation_week,
        history=history,
        overrides=body.overrides,
        explain_seq=body.explain_seq,
    )


@router.post("/{customer_id}/transactions/analyze", response_model=TxnAnalyzeResponse)
async def analyze_transactions(
    customer_id: str,
    body: TxnAnalyzeRequest,
    repo: Any = Depends(get_customers_repo),
    cassandra: Any = Depends(get_cassandra),
    scorer: Any = Depends(get_scorer),
    txn_service: Any = Depends(get_txn_intelligence),
    principal: Principal = Depends(require_role("ANALYST")),
) -> TxnAnalyzeResponse:
    """Classify + aggregate raw transactions into canonical EWS overrides."""

    await _get_customer(repo, customer_id)
    with timed() as clock:
        analysis = await _analyze_transactions(txn_service, body.transactions)

    overrides = analysis.get("overrides") or {}
    overrides = {str(key): float(value) for key, value in overrides.items() if _is_number(value)}

    score: WhatIfResponse | None = None
    if body.apply_to_score and overrides:
        history = await _history(cassandra, customer_id, limit=12)
        observation_week = _observed_week(history, body.observation_week)
        score = await _run_what_if(
            scorer=scorer,
            customer_id=customer_id,
            observation_week=observation_week,
            history=history,
            overrides=overrides,
            explain_seq=body.explain_seq,
        )

    return TxnAnalyzeResponse(
        customer_id=customer_id,
        transaction_count=len(body.transactions),
        transactions=jsonable(analysis.get("transactions") or []),
        overrides=overrides,
        score=score,
        latency_ms=round(clock.ms, 3),
        categories=jsonable(analysis.get("categories") or {}),
    )


async def _analyze_transactions(service: Any, transactions: list[dict[str, Any]]) -> dict[str, Any]:
    try:
        result = await service.analyze_transactions(transactions=transactions)
    except ServiceUnavailable:
        raise
    except Exception as exc:  # noqa: BLE001
        raise ServiceUnavailable(
            "Transaction intelligence failed", detail={"error": repr(exc)}
        ) from exc
    data = to_mapping(result)
    merged: dict[str, Any] = {}
    for key in ("overrides", "ews_overrides", "transactions", "categories", "summary"):
        value = data.get(key)
        if value is not None:
            merged[key] = value
    if not merged:
        merged = {"overrides": data}
    # Accept a flat canonical-feature dict as the overrides payload.
    # The txn-intelligence pipeline emits canonical EWS feature keys as
    # ``ews_overrides`` (LLD §5.2); the API contract calls them ``overrides``.
    if not merged.get("overrides") and merged.get("ews_overrides"):
        merged["overrides"] = merged["ews_overrides"]
    if not merged.get("overrides"):
        numeric = {
            key: value
            for key, value in data.items()
            if _is_number(value) and key not in {"latency_ms", "week_count"}
        }
        merged["overrides"] = numeric
    return merged


def _is_number(value: Any) -> bool:
    if isinstance(value, bool) or value is None:
        return False
    try:
        number = float(value)
    except (TypeError, ValueError):
        return False
    return number == number


