"""LangGraph agentic case workflow with HITL approval (docs/LLD.md §6.3).

Topology (max 2 LLM calls — actually 1 structured call; the strategist node
is purely deterministic tool execution over the EWS What-If scorer):

    START -> policy_gate_node (deterministic PolicyEngine — hard stops can
             NEVER be bypassed: strategist/draft are unreachable on hard-stop)
          -> persist_hard_stop_node -> END            (hard stop)
          -> strategist_agent_node (counterfactual What-If per eligible method)
          -> draft_outreach_node (single structured LLM call via gateway)
          -> hitl_approval_node (persist PENDING_APPROVAL + interrupt())
          -> APPROVED -> dispatch_handoff_node -> END
          -> REJECTED -> record_rejection_node -> END

Production checkpointer is `AsyncPostgresSaver` (tables created by
`scripts/migrate.py`); tests inject a `MemorySaver` via `build_graph(checkpointer=...)`.

Interventions repo protocol (injectable; the storage worker adapts the real
Postgres repo to these methods):

    upsert_hard_stop(customer_id, observation_week, prediction_id, hard_stop_reason,
        correlation_id=None) -> int
    upsert_pending_approval(customer_id, observation_week, prediction_id,
        graph_thread_id, stress_narrative, chosen_method, eligible_methods,
        channel, outreach_message, message_tone, counterfactual_before,
        counterfactual_after, counterfactual_summary, correlation_id=None) -> int   # idempotent
    mark_approved(intervention_id, approved_by=None, edited_message=None,
        correlation_id=None) -> bool
    mark_rejected(intervention_id, rejected_by=None, rejection_reason=None,
        correlation_id=None) -> bool
"""

from __future__ import annotations

import asyncio
import contextlib
import json
import time
from dataclasses import dataclass, field
from datetime import date
from typing import Any, Callable, Optional

from langchain_core.runnables import RunnableConfig
from langgraph.checkpoint.memory import MemorySaver
from langgraph.graph import END, START, StateGraph
from langgraph.types import Command, interrupt
from pydantic import BaseModel, Field

from src.agentic.executors.base import deterministic_idempotency_key
from src.agentic.llm_gateway import LLMGateway
from src.agentic.state import CaseState, initial_state
from src.agentic.tools import AgenticToolkit
from src.core.config import get_settings
from src.core.logging import get_logger
from src.core.metrics import (
    observe_agent_workflow_node,
    record_agent_workflow_node_failure,
    record_agent_workflow_run,
)
from src.core.utils import await_maybe

logger = get_logger(__name__)

WORKFLOW_NAME = "agent_case"


class WorkflowTimeoutError(TimeoutError):
    """Raised when a LangGraph workflow invocation exceeds its deadline."""

    def __init__(self, operation: str, timeout_seconds: float) -> None:
        self.operation = operation
        self.timeout_seconds = timeout_seconds
        super().__init__(
            f"agent workflow {operation} exceeded {timeout_seconds:.1f}s timeout"
        )

try:  # AsyncPostgresSaver is production-only; guarded so tests never need it.
    from langgraph.checkpoint.postgres.aio import AsyncPostgresSaver
except ImportError:  # pragma: no cover - optional dependency
    AsyncPostgresSaver = None  # type: ignore[assignment]

try:  # Pooled checkpointer connections (production concurrency).
    from psycopg.rows import dict_row
    from psycopg_pool import AsyncConnectionPool
except ImportError:  # pragma: no cover - optional dependency
    AsyncConnectionPool = None  # type: ignore[assignment]
    dict_row = None  # type: ignore[assignment]

from src.domain.enums import Channel, InterventionStatus, ProductType, RiskTier
from src.domain.policy import PolicyEngine
from src.domain.schemas import ComplianceFlags, FiredRule

# Status constants (canonical InterventionStatus values).
PENDING_APPROVAL = InterventionStatus.PENDING_APPROVAL.value
APPROVED = InterventionStatus.APPROVED.value
REJECTED = InterventionStatus.REJECTED.value
HARD_STOPPED = InterventionStatus.HARD_STOPPED.value
MONITOR_ONLY = "monitor_only"
TERMINAL_STATUSES = frozenset({HARD_STOPPED, MONITOR_ONLY, APPROVED, REJECTED})


# ---------------------------------------------------------------------------
# Structured LLM schema (the ONE structured LLM call in the workflow)
# ---------------------------------------------------------------------------
class DraftOutreach(BaseModel):
    """Structured output of `draft_outreach_node` (validated by the gateway)."""

    stress_narrative: str = Field(description="2-3 sentence diagnosis grounded in provided numbers")
    chosen_method: str = Field(description="Relief method recommended; must equal the provided recommendation")
    message_tone: str = Field(description="e.g. empathetic, reassuring, encouraging")
    outreach_message: str = Field(description="Personalized compliant outreach copy, <120 words")


DRAFT_SYSTEM_PROMPT = (
    "You are Early Signal's retail-banking risk-ops outreach assistant. "
    "Write empathetic, compliant, non-coercive outreach for a pre-delinquent customer. "
    "Use ONLY the numbers provided in the context — never invent figures, promises, or waivers. "
    "chosen_method MUST be exactly the recommended_method from the context. "
    "Respond only with the structured fields."
)


def _template_draft(state: dict[str, Any]) -> DraftOutreach:
    """Deterministic template fallback (no LLM): honest, numbers-grounded copy."""
    tier = state.get("risk_tier") or "Unknown"
    score = state.get("risk_score")
    score_txt = f"{float(score):.1%}" if score is not None else "unavailable"
    rec = state.get("recommended_method") or MONITOR_ONLY
    cf = state.get("counterfactual_results") or []
    chosen = next((r for r in cf if r.get("method") == rec), cf[0] if cf else None)
    if chosen and chosen.get("risk_after") is not None:
        relief = (
            f" Our analysis shows {rec.replace('_', ' ')} lowers your modeled "
            f"4-week default probability from {float(chosen['risk_before']):.1%} "
            f"to {float(chosen['risk_after']):.1%}."
        )
    else:
        relief = ""
    rule_txt = ", ".join(
        str(r.get("rule_name") or r.get("rule_id")) if isinstance(r, dict) else str(r)
        for r in (state.get("fired_rules") or [])
    )
    rules = rule_txt or "behavioural early-warning signals"
    narrative = (
        f"{tier}-tier risk (modeled 4-week default probability {score_txt}) driven by {rules}."
        f"{relief}"
    )
    message = (
        "Hello, this is your bank's Early Signal team. We noticed recent stress in your "
        "account activity and want to help before it becomes a problem."
        f"{relief} Reply to speak with our team about {rec.replace('_', ' ')} — "
        "there is no penalty for reaching out."
    )
    return DraftOutreach(
        stress_narrative=narrative,
        chosen_method=rec,
        message_tone="empathetic",
        outreach_message=message,
    )


# ---------------------------------------------------------------------------
# Shared context helpers
# ---------------------------------------------------------------------------
def _coerce_fired_rules(rules: Any) -> list[FiredRule]:
    """Coerce event JSONB / rule-id strings into canonical FiredRule models."""
    out: list[FiredRule] = []
    for rule in rules or []:
        if isinstance(rule, FiredRule):
            out.append(rule)
        elif isinstance(rule, dict):
            try:
                out.append(
                    FiredRule(
                        **{k: v for k, v in rule.items() if k in FiredRule.model_fields}
                    )
                )
            except Exception:
                out.append(
                    FiredRule(
                        rule_id=str(rule.get("rule_id", "unknown")),
                        rule_name=str(rule.get("rule_name", "unknown")),
                    )
                )
        else:
            out.append(FiredRule(rule_id=str(rule), rule_name=str(rule)))
    return out


def _coerce_week(value: Any) -> date | None:
    if value in (None, ""):
        return None
    if isinstance(value, date):
        return value
    try:
        return date.fromisoformat(str(value)[:10])
    except ValueError:
        return None


def _fmt_pct(value: Any) -> str:
    try:
        return f"{float(value):.1%}"
    except (TypeError, ValueError):
        return "n/a"


# ---------------------------------------------------------------------------
# Workflow dependencies (all injectable — unit tests run without DB/LLM)
# ---------------------------------------------------------------------------
@dataclass
class WorkflowDeps:
    toolkit: AgenticToolkit
    interventions_repo: Any = None
    customers_repo: Any = None
    gateway: Optional[LLMGateway] = None
    policy_engine: Any = field(default_factory=PolicyEngine)
    event_producer: Optional[Callable[[dict[str, Any]], Any]] = None


async def _acustomer_context(deps: WorkflowDeps, state: dict[str, Any]) -> dict[str, Any]:
    """Merge real customer columns (product, vintage, EMI, compliance flags)."""
    if deps.customers_repo is None:
        return {}
    row = await await_maybe(deps.customers_repo.get_customer(state["customer_id"]))
    return dict(row or {})


def _counterfactual_summary(results: list[dict[str, Any]]) -> str:
    parts = []
    for r in results:
        if r.get("risk_before") is None or r.get("risk_after") is None:
            continue
        delta_pp = (float(r["risk_after"]) - float(r["risk_before"])) * 100
        parts.append(
            f"{str(r['method']).replace('_', ' ')}: "
            f"{_fmt_pct(r['risk_before'])} -> {_fmt_pct(r['risk_after'])} "
            f"({delta_pp:+.1f}pp)"
        )
    return "; ".join(parts) if parts else "No relief simulation data available"


# ---------------------------------------------------------------------------
# Nodes
# ---------------------------------------------------------------------------
def _make_policy_gate_node(deps: WorkflowDeps):
    async def policy_gate_node(state: dict[str, Any]) -> dict[str, Any]:
        """Deterministic compliance + eligibility gate. ZERO LLM. Unbypassable:
        the ONLY path to strategist/draft runs through this node's eligible
        branch, and the decision comes solely from the real PolicyEngine."""
        customer = await _acustomer_context(deps, state)
        flags_src = dict(state.get("compliance_flags") or {})
        for key in ("fraud_flag", "legal_npa_flag", "existing_restructuring", "kyc_lapsed"):
            if key in customer:
                flags_src.setdefault(key, bool(customer[key]))
        try:
            flags = ComplianceFlags(
                fraud_flag=bool(flags_src.get("fraud_flag")),
                legal_npa_flag=bool(flags_src.get("legal_npa_flag")),
                existing_restructuring=bool(flags_src.get("existing_restructuring")),
                kyc_lapsed=bool(flags_src.get("kyc_lapsed")),
            )
            risk_tier = RiskTier(str(state.get("risk_tier")))
            fired_rules = _coerce_fired_rules(state.get("fired_rules"))
        except Exception as exc:
            logger.error("policy_gate_input_coercion_failed", error=str(exc))
            return {"error": f"policy evaluation failed: {exc}"}

        product_raw = customer.get("product_type") or state.get("product_type")
        try:
            product_type = ProductType(str(product_raw)) if product_raw else None
        except ValueError:
            product_type = None

        # Compliance hard-stop first: it never depends on product/EMI data.
        hard_stop, _reason = deps.policy_engine.check_compliance(flags)
        if product_type is None:
            if hard_stop:
                # Placeholder never influences a hard-stop outcome (eligible
                # methods are always [] and channel NONE).
                product_type = ProductType.PERSONAL_LOAN
            else:
                return {
                    "error": (
                        "customer product_type unavailable — inject customers_repo "
                        "or include product_type in the case payload"
                    )
                }

        try:
            decision = deps.policy_engine.evaluate_flags(
                risk_tier=risk_tier,
                risk_score=float(state.get("risk_score") or 0.0),
                product_type=product_type,
                account_vintage_months=int(
                    customer.get("account_vintage_months")
                    or state.get("account_vintage_months")
                    or 0
                ),
                missed_emi_count_rolling=int(
                    customer.get("missed_emi_count_rolling")
                    or state.get("missed_emi_count_rolling")
                    or 0
                ),
                customer_id=state["customer_id"],
                observation_week=_coerce_week(state.get("observation_week")),
                fraud_flag=flags.fraud_flag,
                legal_npa_flag=flags.legal_npa_flag,
                existing_restructuring=flags.existing_restructuring,
                kyc_lapsed=flags.kyc_lapsed,
                fired_rules=fired_rules,
            )
        except Exception as exc:
            logger.error("policy_gate_evaluation_failed", error=str(exc))
            return {"error": f"policy evaluation failed: {exc}"}

        policy_json = decision.model_dump(mode="json")
        update: dict[str, Any] = {
            "compliance_flags": flags_src,
            "policy_decision": policy_json,
            "eligible_methods": [m.value for m in decision.eligible_methods],
            "channel": decision.channel.value,
        }
        if decision.hard_stop:
            # Absolute stop: no method, no channel, no outreach. END-bound.
            update.update(
                status=HARD_STOPPED,
                hard_stop_reason=decision.hard_stop_reason,
                chosen_method=None,
                recommended_method=None,
            )
        elif decision.is_monitor_only:
            update.update(status=MONITOR_ONLY, chosen_method=MONITOR_ONLY)
        else:
            # Policy's initial recommendation is the ordered-first eligible
            # method; the strategist may override it with measured relief.
            update["recommended_method"] = decision.recommended_method.value
        return update

    return policy_gate_node


def _make_persist_hard_stop_node(deps: WorkflowDeps):
    async def persist_hard_stop_node(state: dict[str, Any]) -> dict[str, Any]:
        reason = state.get("hard_stop_reason") or "Compliance hard-stop"
        update: dict[str, Any] = {"status": HARD_STOPPED, "case_summary": reason}
        if deps.interventions_repo is not None:
            intervention_id = await deps.interventions_repo.upsert_hard_stop(
                customer_id=state["customer_id"],
                observation_week=state.get("observation_week"),
                prediction_id=state.get("prediction_id"),
                hard_stop_reason=reason,
                correlation_id=state.get("correlation_id"),
            )
            update["intervention_id"] = intervention_id
        return update

    return persist_hard_stop_node


def _make_strategist_node(deps: WorkflowDeps):
    async def strategist_agent_node(state: dict[str, Any]) -> dict[str, Any]:
        """Counterfactual relief simulation across eligible methods using the
        calibrated EWS ensemble; recommendation = best measured risk drop."""
        eligible = [
            m for m in (state.get("eligible_methods") or []) if m != MONITOR_ONLY
        ]
        if not eligible:
            return {"status": MONITOR_ONLY, "chosen_method": MONITOR_ONLY}

        results: list[dict[str, Any]] = []
        if deps.toolkit.scorer is not None:
            history_ok = True
            history: Any = None
            try:
                history = await deps.toolkit.get_customer_history(state["customer_id"])
            except Exception as exc:
                history_ok = False
                logger.warning(
                    "strategist_history_failed",
                    error=str(exc),
                )
            if history_ok:
                batch = getattr(deps.toolkit, "simulate_relief_batch_what_if", None)
                try:
                    if batch is not None:
                        results = list(await batch(
                            state["customer_id"], eligible, history=history))
                    else:
                        for method in eligible:
                            try:
                                result = await deps.toolkit.simulate_relief_what_if(
                                    state["customer_id"], method, history=history
                                )
                                results.append(result)
                            except Exception as exc:
                                logger.warning(
                                    "strategist_what_if_failed",
                                    method=method,
                                    error=str(exc),
                                )
                except Exception as exc:
                    logger.warning("strategist_what_if_batch_failed", error=str(exc))
        else:
            logger.warning("strategist_scorer_missing")

        update: dict[str, Any] = {"counterfactual_results": results}
        ranked = [r for r in results if r.get("risk_before") is not None and r.get("risk_after") is not None]
        if ranked:
            # Max calibrated reduction (risk_before - risk_after); ties keep
            # policy's declared order (stable sort by -reduction).
            best = sorted(
                ranked,
                key=lambda r: -(float(r["risk_before"]) - float(r["risk_after"])),
            )[0]
            update.update(
                recommended_method=best["method"],
                counterfactual_before=best["risk_before"],
                counterfactual_after=best["risk_after"],
                counterfactual_summary=_counterfactual_summary(results),
            )
        return update

    return strategist_agent_node


def _make_draft_node(deps: WorkflowDeps):
    async def draft_outreach_node(state: dict[str, Any]) -> dict[str, Any]:
        """The workflow's single structured LLM call (template fallback is
        deterministic and tagged template_fallback by the gateway)."""
        rec = state.get("recommended_method") or MONITOR_ONLY
        context = {
            "customer_id": state.get("customer_id"),
            "risk_tier": state.get("risk_tier"),
            "risk_score_4w_default_probability": state.get("risk_score"),
            "fired_rules": state.get("fired_rules") or [],
            "channel": state.get("channel"),
            "recommended_method": rec,
            "counterfactual_results": state.get("counterfactual_results") or [],
        }
        prompt = (
            "Case context (authoritative numbers):\n"
            f"{json.dumps(context, default=str, indent=2)}\n\n"
            f"Produce the structured outreach draft. chosen_method must be exactly "
            f"'{rec}'. Ground stress_narrative and outreach_message in the "
            "counterfactual results above."
        )
        gateway = deps.gateway or LLMGateway.get_instance()
        draft, provider = await gateway.structured(
            DraftOutreach,
            prompt,
            system=DRAFT_SYSTEM_PROMPT,
            fallback=lambda: _template_draft(state),
        )
        # Deterministic guard: the LLM never gets to pick an ineligible method.
        eligible = set(state.get("eligible_methods") or []) | {rec}
        chosen = draft.chosen_method if draft.chosen_method in eligible else rec
        return {
            "stress_narrative": draft.stress_narrative,
            "chosen_method": chosen,
            "message_tone": draft.message_tone,
            "outreach_message": draft.outreach_message,
            "llm_provider": provider,
        }

    return draft_outreach_node


def _make_persist_pending_node(deps: WorkflowDeps):
    async def persist_pending_approval_node(state: dict[str, Any]) -> dict[str, Any]:
        """Persist PENDING_APPROVAL (+ graph_thread_id) BEFORE the interrupt —
        state updates from an interrupted node are never committed, so this
        is its own node (upsert is idempotent on (customer_id, week))."""
        customer = await _acustomer_context(deps, state)
        full_name = customer.get("full_name") or state["customer_id"]
        summary = (
            f"Customer {full_name} | week {state.get('observation_week')} | "
            f"tier {state.get('risk_tier')} | "
            f"recommended {state.get('recommended_method')} via {state.get('channel')} | "
            f"risk {_fmt_pct(state.get('counterfactual_before'))} -> "
            f"{_fmt_pct(state.get('counterfactual_after'))}"
        )
        update: dict[str, Any] = {"case_summary": summary, "status": PENDING_APPROVAL}
        if deps.interventions_repo is not None:
            intervention_id = await deps.interventions_repo.upsert_pending_approval(
                customer_id=state["customer_id"],
                observation_week=state.get("observation_week"),
                prediction_id=state.get("prediction_id"),
                graph_thread_id=state.get("graph_thread_id"),
                stress_narrative=state.get("stress_narrative"),
                chosen_method=state.get("chosen_method"),
                eligible_methods=state.get("eligible_methods") or [],
                channel=state.get("channel"),
                outreach_message=state.get("outreach_message"),
                message_tone=state.get("message_tone"),
                counterfactual_before=state.get("counterfactual_before"),
                counterfactual_after=state.get("counterfactual_after"),
                counterfactual_summary=state.get("counterfactual_summary"),
                correlation_id=state.get("correlation_id"),
            )
            update["intervention_id"] = intervention_id
            update["case_summary"] = f"[#{intervention_id}] {summary}"
        return update

    return persist_pending_approval_node


def _make_hitl_node(deps: WorkflowDeps):
    async def hitl_approval_node(state: dict[str, Any]) -> dict[str, Any]:
        """Pause the graph via native interrupt(); on resume this node
        re-executes and interrupt() returns the operator's payload."""
        summary = state.get("case_summary") or "Agentic case awaiting approval"

        resume: Any = interrupt(summary)
        if not isinstance(resume, dict):
            resume = {"decision": str(resume or "").upper() or REJECTED}
        decision = str(resume.get("decision", "")).upper() or REJECTED
        return {
            "approval_decision": decision,
            "edited_message": resume.get("edited_message"),
            "decision_actor": resume.get("decided_by") or resume.get("actor_id"),
            "rejection_reason": resume.get("reason") or resume.get("rejection_reason"),
        }

    return hitl_approval_node


def _make_dispatch_handoff_node(deps: WorkflowDeps):
    async def dispatch_handoff_node(state: dict[str, Any]) -> dict[str, Any]:
        """APPROVED: mark approved; hand off to dispatch worker (non-voice) or
        Voice Studio (voice channel). Emits an event when a producer is wired."""
        message = state.get("edited_message") or state.get("outreach_message")
        update: dict[str, Any] = {"status": APPROVED, "outreach_message": message}
        if deps.interventions_repo is not None:
            await deps.interventions_repo.mark_approved(
                intervention_id=state.get("intervention_id"),
                approved_by=state.get("decision_actor"),
                edited_message=message if state.get("edited_message") else None,
                correlation_id=state.get("correlation_id"),
            )
        if deps.event_producer is not None:
            event = {
                "intervention_id": state.get("intervention_id"),
                "customer_id": state.get("customer_id"),
                "observation_week": state.get("observation_week"),
                "status": APPROVED,
                "channel": state.get("channel"),
                "method": state.get("chosen_method"),
                "idempotency_key": deterministic_idempotency_key(
                    state.get("intervention_id") or 0,
                    state.get("customer_id") or "",
                    state.get("channel") or "none",
                ),
            }
            await await_maybe(deps.event_producer(event))
        return update

    return dispatch_handoff_node


def _make_record_rejection_node(deps: WorkflowDeps):
    async def record_rejection_node(state: dict[str, Any]) -> dict[str, Any]:
        update: dict[str, Any] = {"status": REJECTED}
        if deps.interventions_repo is not None:
            await deps.interventions_repo.mark_rejected(
                intervention_id=state.get("intervention_id"),
                rejected_by=state.get("decision_actor"),
                rejection_reason=state.get("rejection_reason"),
                correlation_id=state.get("correlation_id"),
            )
        return update

    return record_rejection_node


# ---------------------------------------------------------------------------
# Graph assembly
# ---------------------------------------------------------------------------
def _instrument_node(name: str, node_fn: Callable[..., Any]) -> Callable[..., Any]:
    """Wrap a graph node with duration/outcome metrics and failure logs."""

    async def wrapped(state: dict[str, Any]) -> dict[str, Any]:
        started = time.perf_counter()
        try:
            result = await node_fn(state)
        except asyncio.CancelledError:
            raise
        except Exception as exc:
            elapsed = time.perf_counter() - started
            if exc.__class__.__name__ in {"GraphInterrupt", "GraphBubbleUp"}:
                observe_agent_workflow_node(
                    workflow=WORKFLOW_NAME,
                    node=name,
                    outcome="interrupted",
                    seconds=elapsed,
                )
                raise
            observe_agent_workflow_node(
                workflow=WORKFLOW_NAME,
                node=name,
                outcome="error",
                seconds=elapsed,
            )
            record_agent_workflow_node_failure(
                workflow=WORKFLOW_NAME,
                node=name,
                error_type=exc.__class__.__name__,
            )
            logger.warning(
                "agent_workflow_node_failed",
                workflow=WORKFLOW_NAME,
                node=name,
                error_type=exc.__class__.__name__,
                error=str(exc),
            )
            raise
        observe_agent_workflow_node(
            workflow=WORKFLOW_NAME,
            node=name,
            outcome="ok",
            seconds=time.perf_counter() - started,
        )
        return result

    wrapped.__name__ = f"instrumented_{name}"
    return wrapped


def build_graph(
    deps: WorkflowDeps,
    checkpointer: Any = None,
):
    """Compile the case workflow. Pass a MemorySaver (or fake) in tests; in
    production pass an AsyncPostgresSaver, an explicit dsn, or use
    AgenticCaseWorkflow (production builders pass the derived Settings DSN)."""
    graph = StateGraph(CaseState)

    policy_gate = _make_policy_gate_node(deps)
    persist_hard_stop = _make_persist_hard_stop_node(deps)
    strategist = _make_strategist_node(deps)
    draft = _make_draft_node(deps)
    persist_pending = _make_persist_pending_node(deps)
    hitl = _make_hitl_node(deps)
    dispatch = _make_dispatch_handoff_node(deps)
    reject = _make_record_rejection_node(deps)

    graph.add_node("policy_gate_node", _instrument_node("policy_gate_node", policy_gate))
    graph.add_node(
        "persist_hard_stop_node",
        _instrument_node("persist_hard_stop_node", persist_hard_stop),
    )
    graph.add_node(
        "strategist_agent_node", _instrument_node("strategist_agent_node", strategist)
    )
    graph.add_node("draft_outreach_node", _instrument_node("draft_outreach_node", draft))
    graph.add_node(
        "persist_pending_approval_node",
        _instrument_node("persist_pending_approval_node", persist_pending),
    )
    graph.add_node("hitl_approval_node", _instrument_node("hitl_approval_node", hitl))
    graph.add_node(
        "dispatch_handoff_node", _instrument_node("dispatch_handoff_node", dispatch)
    )
    graph.add_node(
        "record_rejection_node", _instrument_node("record_rejection_node", reject)
    )

    def route_after_policy(state: dict[str, Any]) -> str:
        if state.get("error"):
            return END
        if state.get("status") == HARD_STOPPED:
            return "persist_hard_stop_node"
        if state.get("status") == MONITOR_ONLY:
            return END
        return "strategist_agent_node"

    def route_after_hitl(state: dict[str, Any]) -> str:
        return "dispatch_handoff_node" if state.get("approval_decision") == APPROVED else "record_rejection_node"

    graph.add_edge(START, "policy_gate_node")
    graph.add_conditional_edges(
        "policy_gate_node",
        route_after_policy,
        {
            "persist_hard_stop_node": "persist_hard_stop_node",
            "strategist_agent_node": "strategist_agent_node",
            END: END,
        },
    )
    graph.add_edge("persist_hard_stop_node", END)
    graph.add_edge("strategist_agent_node", "draft_outreach_node")
    graph.add_edge("draft_outreach_node", "persist_pending_approval_node")
    graph.add_edge("persist_pending_approval_node", "hitl_approval_node")
    graph.add_conditional_edges(
        "hitl_approval_node",
        route_after_hitl,
        {"dispatch_handoff_node": "dispatch_handoff_node", "record_rejection_node": "record_rejection_node"},
    )
    graph.add_edge("dispatch_handoff_node", END)
    graph.add_edge("record_rejection_node", END)

    return graph.compile(checkpointer=checkpointer or MemorySaver())


def create_postgres_checkpointer(dsn: str):
    """Production checkpointer factory (guarded import; setup() is run by
    scripts/migrate.py, not here)."""
    if AsyncPostgresSaver is None:
        raise RuntimeError(
            "langgraph-checkpoint-postgres is not installed; cannot use AsyncPostgresSaver"
        )
    return AsyncPostgresSaver.from_conn_string(dsn)


# ---------------------------------------------------------------------------
# High-level workflow facade
# ---------------------------------------------------------------------------
def _psycopg_dsn(dsn: str) -> str:
    """Normalise SQLAlchemy URLs (``postgresql+psycopg2://``) for psycopg."""
    return dsn.replace("postgresql+psycopg2://", "postgresql://").replace(
        "postgresql+psycopg://", "postgresql://"
    ).replace("postgresql+asyncpg://", "postgresql://")


class AgenticCaseWorkflow:
    """Entry points used by the agent worker and the approvals API."""

    def __init__(
        self,
        *,
        deps: Optional[WorkflowDeps] = None,
        checkpointer: Any = None,
        dsn: Optional[str] = None,
        timeout_seconds: Optional[float] = None,
        **dep_kwargs: Any,
    ) -> None:
        self.deps = deps or WorkflowDeps(**dep_kwargs)
        self._provided_checkpointer = checkpointer
        self._dsn = dsn
        settings = get_settings()
        default_timeout = getattr(settings, "agent_workflow_timeout_seconds", 45.0)
        self.timeout_seconds = float(
            timeout_seconds if timeout_seconds is not None else default_timeout
        )
        if self.timeout_seconds <= 0:
            raise ValueError("workflow timeout_seconds must be > 0")
        self._pool_min_size = int(
            getattr(settings, "langgraph_checkpoint_pool_min_size", 2)
        )
        self._pool_max_size = int(
            getattr(settings, "langgraph_checkpoint_pool_max_size", 10)
        )
        self._pool_open_timeout = float(
            getattr(settings, "postgres_connect_timeout_seconds", 10)
        )
        self._checkpointer_cm: Any = None
        self._pool: Any = None
        self._graph: Any = None

    @property
    def graph(self) -> Any:
        return self._graph

    async def _open_checkpointer(self, dsn: str) -> Any:
        """Open a pooled AsyncPostgresSaver (falls back to a single connection
        when psycopg_pool is unavailable)."""
        if AsyncConnectionPool is not None:
            pool = AsyncConnectionPool(
                conninfo=dsn,
                min_size=self._pool_min_size,
                max_size=self._pool_max_size,
                open=False,
                # Must match AsyncPostgresSaver.from_conn_string semantics.
                kwargs={
                    "autocommit": True,
                    "prepare_threshold": 0,
                    "row_factory": dict_row,
                },
            )
            await pool.open(wait=True, timeout=self._pool_open_timeout)
            self._pool = pool
            logger.info(
                "langgraph_checkpointer_pool_opened",
                min_size=self._pool_min_size,
                max_size=self._pool_max_size,
            )
            return AsyncPostgresSaver(pool)
        cm = AsyncPostgresSaver.from_conn_string(dsn)
        if hasattr(cm, "__aenter__"):
            checkpointer = await cm.__aenter__()
            self._checkpointer_cm = cm
            return checkpointer
        return cm

    async def ensure_graph(self) -> Any:
        if self._graph is not None:
            return self._graph
        checkpointer = self._provided_checkpointer
        if checkpointer is None and AsyncPostgresSaver is not None:
            dsn = self._dsn or get_settings().database_url
            if dsn:
                checkpointer = await self._open_checkpointer(_psycopg_dsn(dsn))
        self._graph = build_graph(self.deps, checkpointer=checkpointer)
        return self._graph

    async def aclose(self) -> None:
        """Release the checkpointer pool/connection if this workflow opened one."""
        self._graph = None
        if self._pool is not None:
            pool, self._pool = self._pool, None
            with contextlib.suppress(Exception):
                await pool.close()
            logger.info("langgraph_checkpointer_pool_closed")
        if self._checkpointer_cm is not None:
            cm, self._checkpointer_cm = self._checkpointer_cm, None
            await cm.__aexit__(None, None, None)

    def _config(self, graph_thread_id: str) -> RunnableConfig:
        return {"configurable": {"thread_id": graph_thread_id}}

    def thread_id_for(self, payload: dict[str, Any]) -> str:
        return payload.get("graph_thread_id") or (
            f"case:{payload['customer_id']}:{payload.get('observation_week', '')}"
        )

    async def _invoke_bounded(
        self,
        *,
        operation: str,
        payload_or_command: Any,
        thread_id: str,
    ) -> dict[str, Any]:
        started = time.perf_counter()
        try:
            graph = await self.ensure_graph()
            final = await asyncio.wait_for(
                graph.ainvoke(
                    payload_or_command, config=self._config(thread_id)
                ),
                timeout=self.timeout_seconds,
            )
        except TimeoutError as exc:
            elapsed = time.perf_counter() - started
            record_agent_workflow_run(
                workflow=WORKFLOW_NAME,
                operation=operation,
                outcome="timeout",
                seconds=elapsed,
            )
            logger.error(
                "agent_workflow_timeout",
                workflow=WORKFLOW_NAME,
                operation=operation,
                thread_id=thread_id,
                timeout_s=self.timeout_seconds,
                elapsed_s=round(elapsed, 3),
            )
            raise WorkflowTimeoutError(operation, self.timeout_seconds) from exc
        except asyncio.CancelledError:
            raise
        except Exception as exc:
            elapsed = time.perf_counter() - started
            record_agent_workflow_run(
                workflow=WORKFLOW_NAME,
                operation=operation,
                outcome="error",
                seconds=elapsed,
            )
            logger.warning(
                "agent_workflow_failed",
                workflow=WORKFLOW_NAME,
                operation=operation,
                thread_id=thread_id,
                error_type=exc.__class__.__name__,
                error=str(exc),
            )
            raise
        else:
            elapsed = time.perf_counter() - started
            record_agent_workflow_run(
                workflow=WORKFLOW_NAME,
                operation=operation,
                outcome="ok",
                seconds=elapsed,
            )
            logger.info(
                "agent_workflow_completed",
                workflow=WORKFLOW_NAME,
                operation=operation,
                thread_id=thread_id,
                duration_ms=round(elapsed * 1000, 2),
            )
        final.pop("__interrupt__", None)
        return dict(final)

    async def _state_snapshot(self, graph: Any, thread_id: str) -> Any:
        """Read the persisted checkpoint, tolerating test doubles without
        `aget_state` (fake graphs only implement `ainvoke`)."""
        getter = getattr(graph, "aget_state", None)
        if getter is None:
            return None
        try:
            return await getter(self._config(thread_id))
        except Exception as exc:  # checkpoint read is advisory, never fatal
            logger.warning(
                "agent_workflow_state_lookup_failed",
                thread_id=thread_id,
                error_type=exc.__class__.__name__,
                error=str(exc),
            )
            return None

    @staticmethod
    def _pending_interrupt(snapshot: Any) -> bool:
        if snapshot is None:
            return False
        for task in getattr(snapshot, "tasks", ()) or ():
            if getattr(task, "interrupts", ()) or ():
                return True
        return bool(getattr(snapshot, "interrupts", ()) or ())

    async def _replay(
        self, *, operation: str, thread_id: str, snapshot: Any
    ) -> dict[str, Any]:
        """Return persisted state without re-executing nodes (duplicate
        risk.scored deliveries must not spend LLM calls or double-persist)."""
        record_agent_workflow_run(
            workflow=WORKFLOW_NAME,
            operation=operation,
            outcome="replayed",
            seconds=0.0,
        )
        logger.info(
            "agent_workflow_replayed",
            workflow=WORKFLOW_NAME,
            operation=operation,
            thread_id=thread_id,
            status=(getattr(snapshot, "values", None) or {}).get("status"),
        )
        return dict(getattr(snapshot, "values", None) or {})

    async def run_case(self, payload: dict[str, Any]) -> dict[str, Any]:
        """Run a new (or crash-recovered) case through policy -> strategy ->
        draft -> HITL interrupt. Idempotent per (customer, week) thread:

        - paused on a pending interrupt -> replay the persisted state
        - finished (terminal status, nothing pending) -> replay
        - checkpointed mid-flight after a crash -> resume with None
        - no checkpoint -> start from the initial state
        """
        thread_id = self.thread_id_for(payload)
        graph = await self.ensure_graph()
        snapshot = await self._state_snapshot(graph, thread_id)
        values = dict(getattr(snapshot, "values", None) or {}) if snapshot is not None else {}
        if values:
            if self._pending_interrupt(snapshot):
                return await self._replay(
                    operation="run", thread_id=thread_id, snapshot=snapshot
                )
            if (
                not getattr(snapshot, "next", ())
                and values.get("status") in TERMINAL_STATUSES
            ):
                return await self._replay(
                    operation="run", thread_id=thread_id, snapshot=snapshot
                )
            # Interrupted by a crash/timeout with work still scheduled.
            return await self._invoke_bounded(
                operation="recover",
                payload_or_command=None,
                thread_id=thread_id,
            )
        state = initial_state(payload, thread_id)
        return await self._invoke_bounded(
            operation="run",
            payload_or_command=state,
            thread_id=thread_id,
        )

    async def resume_case(
        self, graph_thread_id: str, decision_payload: dict[str, Any]
    ) -> dict[str, Any]:
        """Resume a paused case: Command(resume={"decision": "APPROVED"|"REJECTED", ...})."""
        return await self._invoke_bounded(
            operation="resume",
            payload_or_command=Command(resume=decision_payload),
            thread_id=graph_thread_id,
        )
