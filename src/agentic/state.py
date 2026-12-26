"""Typed LangGraph case state (docs/LLD.md §6.3).

Every key is snake_case and consistent with the `interventions` table columns
so node outputs can be persisted verbatim. `counterfactual_results` uses an
`operator.add` reducer so concurrent/partial updates append safely.
"""

from __future__ import annotations

import operator
from typing import Annotated, Any, Optional

try:  # PEP 692 typing on 3.9+
    from typing_extensions import TypedDict
except ImportError:  # pragma: no cover
    from typing import TypedDict


class CaseState(TypedDict, total=False):
    """Durable agentic case state flowing through the LangGraph workflow."""

    # ---- case identity (from risk.scored event / run_case payload) ----
    customer_id: str
    observation_week: str
    prediction_id: Optional[int]
    risk_score: Optional[float]
    risk_tier: Optional[str]
    product_type: Optional[str]
    account_vintage_months: Optional[int]
    missed_emi_count_rolling: Optional[int]
    fired_rules: list[str]
    correlation_id: Optional[str]
    graph_thread_id: str

    # ---- policy gate (deterministic, never LLM-derived) ----
    compliance_flags: dict[str, bool]
    policy_decision: dict[str, Any]
    eligible_methods: list[str]
    channel: str
    hard_stop_reason: Optional[str]

    # ---- strategist: counterfactual What-If simulations (EWS scorer) ----
    counterfactual_results: Annotated[list[dict[str, Any]], operator.add]
    recommended_method: Optional[str]
    counterfactual_before: Optional[float]
    counterfactual_after: Optional[float]
    counterfactual_summary: Optional[str]

    # ---- draft outreach (single structured LLM call) ----
    stress_narrative: Optional[str]
    chosen_method: Optional[str]
    message_tone: Optional[str]
    outreach_message: Optional[str]
    llm_provider: Optional[str]

    # ---- HITL approval + persistence ----
    intervention_id: Optional[int]
    status: Optional[str]
    case_summary: Optional[str]
    approval_decision: Optional[str]
    edited_message: Optional[str]
    decision_actor: Optional[str]
    rejection_reason: Optional[str]
    idempotency_key: Optional[str]

    # ---- error channel (nodes never raise blindly; they record and end) ----
    error: Optional[str]


def initial_state(payload: dict[str, Any], graph_thread_id: str) -> CaseState:
    """Build the entry state for `run_case` from a risk.scored-derived payload."""
    return CaseState(
        customer_id=payload["customer_id"],
        observation_week=str(payload.get("observation_week", "")),
        prediction_id=payload.get("prediction_id"),
        risk_score=payload.get("risk_score"),
        risk_tier=payload.get("risk_tier"),
        product_type=payload.get("product_type"),
        account_vintage_months=payload.get("account_vintage_months"),
        missed_emi_count_rolling=payload.get("missed_emi_count_rolling"),
        fired_rules=list(payload.get("fired_rules") or []),
        correlation_id=payload.get("correlation_id"),
        graph_thread_id=graph_thread_id,
        compliance_flags=dict(payload.get("compliance_flags") or {}),
        counterfactual_results=[],
        status=None,
        error=None,
    )
