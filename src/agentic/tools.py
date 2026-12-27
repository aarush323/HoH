"""Read-only agentic tools bound to ScorerService + storage repos (LLD §6.3).

Dependencies are injected — the toolkit never constructs connections itself,
so unit tests run without DB/ML. The three tools are exposed both as plain
async methods (used inside LangGraph nodes) and as LangChain `StructuredTool`
wrappers (compatible with langgraph prebuilt tool-calling agents).

Repo protocol expected (duck-typed, injectable):
    history_repo:     `await fetch_latest_window(customer_id, limit=12) -> list[dict]`
    predictions_repo: `await get_prediction(customer_id, observation_week) -> dict`
    customers_repo:   `await get_customer(customer_id) -> dict`

ScorerService protocol expected (LLD §5.1):
    `await simulate_relief(hist_df_or_rows, method) -> (risk_before, risk_after, delta, new_tier)`
    or a dict / ScoreResult-like object carrying the same fields.
"""

from __future__ import annotations

from dataclasses import dataclass
from typing import Any, Optional

import pandas as pd
from langchain_core.tools import StructuredTool

from src.core.utils import call_maybe_async
from src.domain.enums import InterventionMethod


def normalize_method(method: Any) -> str:
    """Accept enum or str; return canonical snake_case method value."""
    value = getattr(method, "value", method)
    return InterventionMethod(str(value)).value


def _history_for_scorer(history: Any, customer_id: str) -> Any:
    """Coerce storage rows into the canonical chronological DataFrame the EWS expects."""
    if hasattr(history, "columns"):
        frame = history.copy(deep=True)
    else:
        rows = [dict(row) for row in (history or [])]
        if not rows:
            return history
        frame = pd.DataFrame(rows)
        if "observation_week" in frame.columns:
            frame = frame.sort_values("observation_week", kind="stable").reset_index(drop=True)
    if "customer_id" not in frame.columns:
        frame = frame.assign(customer_id=customer_id)
    return frame


def _normalize_relief_result(raw: Any, method: str) -> dict[str, Any]:
    """Normalize ScorerService.simulate_relief output to a stable dict."""
    if isinstance(raw, dict):
        before = raw.get("risk_before", raw.get("before"))
        after = raw.get("risk_after", raw.get("after"))
        delta = raw.get("risk_delta", raw.get("delta"))
        new_tier = raw.get("new_tier", raw.get("tier_after"))
    elif isinstance(raw, (tuple, list)) and len(raw) >= 4:
        before, after, delta, new_tier = raw[0], raw[1], raw[2], raw[3]
    else:  # ScoreResult-like object
        before = getattr(raw, "risk_before", None)
        after = getattr(raw, "risk_after", None)
        delta = getattr(raw, "risk_delta", None)
        new_tier = getattr(raw, "new_tier", None)
    before = float(before) if before is not None else None
    after = float(after) if after is not None else None
    if delta is None and before is not None and after is not None:
        delta = after - before
    delta = float(delta) if delta is not None else None
    return {
        "method": method,
        "risk_before": before,
        "risk_after": after,
        "risk_delta": delta,
        "new_tier": str(new_tier) if new_tier is not None else None,
    }


@dataclass
class AgenticToolkit:
    """Stateless read-only tool bundle over the EWS scorer and storage repositories."""

    scorer: Any = None
    history_repo: Any = None
    predictions_repo: Any = None
    customers_repo: Any = None
    default_history_limit: int = 12

    # ------------------------------------------------------------------
    # Tool 1: customer history (Cassandra DESC window, chronological ASC)
    # ------------------------------------------------------------------
    async def get_customer_history(
        self, customer_id: str, limit: Optional[int] = None
    ) -> list[dict[str, Any]]:
        if self.history_repo is None:
            return []
        limit = limit or self.default_history_limit
        window = await self.history_repo.fetch_latest_window(customer_id, limit=limit)
        return [dict(r) for r in (window or [])]

    # ------------------------------------------------------------------
    # Tool 2: score explanation (model_predictions + SHAP / fired rules)
    # ------------------------------------------------------------------
    async def get_score_explanation(
        self, customer_id: str, week: Optional[str] = None
    ) -> dict[str, Any]:
        if self.predictions_repo is None:
            return {}
        pred = await self.predictions_repo.get_prediction(customer_id, week)
        pred = dict(pred) if pred else {}
        # Expose only explanation-relevant fields; keep SHAP additive drivers.
        return {
            "customer_id": customer_id,
            "observation_week": pred.get("observation_week", week),
            "risk_score": pred.get("risk_score"),
            "risk_tier": pred.get("risk_tier"),
            "lgb_prob": pred.get("lgb_prob"),
            "gru_prob": pred.get("gru_prob"),
            "model_version": pred.get("model_version"),
            "top_factors": pred.get("top_factors") or [],
            "fired_rules": pred.get("fired_rules") or [],
            "attention_weights": pred.get("attention_weights") or [],
        }

    # ------------------------------------------------------------------
    # Tool 3: counterfactual relief What-If via the calibrated EWS ensemble
    # ------------------------------------------------------------------
    async def simulate_relief_what_if(
        self, customer_id: str, method: Any, *, history: Any = None
    ) -> dict[str, Any]:
        if self.scorer is None:
            raise RuntimeError("AgenticToolkit.scorer is not configured")
        method_value = normalize_method(method)
        if history is None:
            history = await self.get_customer_history(customer_id)
        history = _history_for_scorer(history, customer_id)
        raw = await call_maybe_async(self.scorer.simulate_relief, history, method_value)
        return _normalize_relief_result(raw, method_value)

    async def simulate_relief_batch_what_if(
        self, customer_id: str, methods: Any, *, history: Any = None
    ) -> list[dict[str, Any]]:
        """Counterfactuals for several methods in one scoring session.

        Falls back to per-method calls when the scorer has no batch entry point.
        Methods without a deterministic relief mapping are omitted, matching the
        per-method loop's "log and continue" behaviour.
        """
        if self.scorer is None:
            raise RuntimeError("AgenticToolkit.scorer is not configured")
        values = [normalize_method(m) for m in methods]
        if history is None:
            history = await self.get_customer_history(customer_id)
        history = _history_for_scorer(history, customer_id)
        batch = getattr(self.scorer, "simulate_relief_batch", None)
        if batch is None:
            return [await self.simulate_relief_what_if(customer_id, v, history=history)
                    for v in values]
        raws = await call_maybe_async(batch, history, values)
        by_method = {str(r.get("method")): r for r in (raws or [])}
        return [_normalize_relief_result(by_method[v], v)
                for v in values if v in by_method]

    # ------------------------------------------------------------------
    # LangChain tool wrappers (langgraph-compatible StructuredTools)
    # ------------------------------------------------------------------
    def as_langchain_tools(self) -> list[StructuredTool]:
        async def _what_if_tool(customer_id: str, method: str) -> dict[str, Any]:
            return await self.simulate_relief_what_if(customer_id, method)

        return [
            StructuredTool.from_function(
                coroutine=self.get_customer_history,
                name="get_customer_history",
                description=(
                    "Fetch the latest weekly telemetry window for a customer "
                    "(chronological, max 12 weeks) from the feature store."
                ),
            ),
            StructuredTool.from_function(
                coroutine=self.get_score_explanation,
                name="get_score_explanation",
                description=(
                    "Fetch the calibrated risk score, tier, SHAP top factors and "
                    "fired early-warning rules for a customer observation week."
                ),
            ),
            StructuredTool.from_function(
                coroutine=_what_if_tool,
                name="simulate_relief_what_if",
                description=(
                    "Counterfactual: re-score the customer's calibrated 4-week "
                    "default probability under a relief method "
                    "(payment_holiday | restructuring | financial_counseling | rm_call) "
                    "and return risk_before / risk_after / delta / new_tier."
                ),
            ),
        ]
