"""Narrow dependency ports and contract normalisation for streaming workers.

Every external dependency (Cassandra feature store, EWS scorer, PostgreSQL
repositories, Redis publisher, policy engine, LangGraph workflow, channel
executors) is expressed here as a small protocol so the workers are fully
unit-testable with fakes and so parallel workers building the sibling packages
can evolve their internals without breaking the streaming tier.

Production implementations live in :mod:`src.streaming.wiring`; they adapt the
documented repository/service contracts to these ports.
"""

from __future__ import annotations

from dataclasses import dataclass, field
from typing import Any, Mapping, Protocol, Sequence, runtime_checkable

from src.core.utils import (
    as_str,
    coerce_float,
    normalize_token,
    pick,
    to_mapping,
)


def canonical_tier(value: Any) -> str:
    """Normalise ``High``/``HIGH``/``RiskTier.HIGH`` to the display value."""
    token = normalize_token(value)
    return {"high": "High", "medium": "Medium", "low": "Low"}.get(
        token, as_str(value) or "Low"
    )

# ---------------------------------------------------------------------------
# Dependency protocols
# ---------------------------------------------------------------------------
@runtime_checkable
class FeatureStore(Protocol):
    """Cassandra time-series feature store (docs/LLD.md section 3.2)."""

    async def upsert_weekly_snapshot(
        self, customer_id: str, record: Mapping[str, Any]
    ) -> Any: ...

    async def fetch_latest_window(
        self,
        customer_id: str,
        up_to_week: Any | None = None,
        limit: int = 12,
    ) -> Any: ...

    async def insert_score_trace(
        self, customer_id: str, observation_week: Any, trace: Mapping[str, Any]
    ) -> Any: ...


@runtime_checkable
class Scorer(Protocol):
    """EWS scorer (``ScorerService.score_from_history``)."""

    def score_from_history(
        self, history: Any, overrides: Mapping[str, Any] | None = None, explain_seq: bool = True
    ) -> Any: ...


@runtime_checkable
class ScorePersistence(Protocol):
    """Atomic PostgreSQL upsert of ``customers`` + ``model_predictions``."""

    async def persist_score(
        self,
        *,
        customer_id: str,
        observation_week: Any,
        week_idx: int,
        record: Mapping[str, Any],
        score: "ScoreView",
        correlation_id: str | None = None,
    ) -> Any: ...


@runtime_checkable
class EventPublisher(Protocol):
    """Redis Pub/Sub publisher for the SSE fan-out channel."""

    async def publish(self, channel: str, payload: Mapping[str, Any]) -> Any: ...


@runtime_checkable
class ComplianceReader(Protocol):
    """Loads real compliance flags/profile from PostgreSQL ``customers``."""

    async def get_customer_context(self, customer_id: str) -> Mapping[str, Any]: ...

    async def get_compliance_flags(self, customer_id: str) -> Mapping[str, Any]: ...


@runtime_checkable
class PolicyEvaluator(Protocol):
    """Deterministic PolicyEngine (``src.domain.policy``)."""

    async def evaluate(
        self,
        *,
        customer_id: str,
        risk_tier: str,
        risk_score: float,
        fired_rules: Sequence[Any],
        compliance_flags: Mapping[str, Any],
        observation_week: Any | None = None,
        product_type: str | None = None,
        account_vintage_months: int = 0,
        missed_emi_count_rolling: int = 0,
    ) -> Any: ...


@runtime_checkable
class CaseWorkflow(Protocol):
    """LangGraph agentic case workflow (``src.agentic.graph``)."""

    async def run_case(
        self,
        *,
        customer_id: str,
        observation_week: Any,
        risk_tier: str,
        risk_score: float,
        prediction_id: Any,
        fired_rules: Sequence[Any],
        policy: "PolicyView",
        compliance_flags: Mapping[str, Any],
        correlation_id: str | None = None,
    ) -> Any: ...


@runtime_checkable
class InterventionWriter(Protocol):
    """PostgreSQL unified intervention state machine."""

    async def record_hard_stop(
        self,
        *,
        customer_id: str,
        observation_week: Any,
        prediction_id: Any,
        reason: str,
        risk_score: float,
        risk_tier: str,
        correlation_id: str | None = None,
        idempotency_key: str | None = None,
    ) -> Any: ...

    async def record_pending(
        self,
        *,
        customer_id: str,
        observation_week: Any,
        prediction_id: Any,
        case: "CaseView",
        policy: "PolicyView",
        correlation_id: str | None = None,
        idempotency_key: str | None = None,
    ) -> Any: ...

    async def begin_dispatch(
        self,
        *,
        intervention_id: Any,
        idempotency_key: str,
        channel: str,
    ) -> Any: ...

    async def mark_executed(
        self, *, intervention_id: Any, provider_message_id: str | None
    ) -> Any: ...

    async def mark_failed(self, *, intervention_id: Any, error: str) -> Any: ...


@runtime_checkable
class ExecutionAdapter(Protocol):
    """Channel executor (WhatsApp / Email) from ``src.agentic.executors``."""

    async def execute(
        self,
        *,
        intervention_id: Any,
        customer_id: str,
        recipient: str | None,
        message: str | None,
        idempotency_key: str,
    ) -> Any: ...


# ---------------------------------------------------------------------------
# Normalised contract views
# ---------------------------------------------------------------------------
@dataclass(slots=True)
class ScoreView:
    risk_score: float
    risk_tier: str
    lgb_prob: float | None = None
    gru_prob: float | None = None
    model_version: str = "unknown"
    top_factors: list[Any] = field(default_factory=list)
    fired_rules: list[Any] = field(default_factory=list)
    attention_weights: list[Any] = field(default_factory=list)
    total_ms: float | None = None
    trace: dict[str, Any] = field(default_factory=dict)
    raw: Any = None


@dataclass(slots=True)
class PolicyView:
    hard_stop: bool = False
    hard_stop_reason: str | None = None
    channel: str = "none"
    eligible_methods: list[str] = field(default_factory=list)
    recommended_method: str | None = None
    monitor_only: bool = False
    raw: Any = None

    @property
    def actionable(self) -> bool:
        return not self.hard_stop and not self.monitor_only


@dataclass(slots=True)
class CaseView:
    status: str = "PENDING_APPROVAL"
    intervention_id: Any = None
    graph_thread_id: str | None = None
    summary: Any = None
    raw: Any = None


@dataclass(slots=True)
class ExecutionView:
    executed: bool = False
    status: str = "failed"
    provider_message_id: str | None = None
    error: str | None = None
    raw: Any = None


# ---------------------------------------------------------------------------
# Normalisers: tolerate dicts, Pydantic models and domain dataclasses
# ---------------------------------------------------------------------------
def normalize_score(result: Any) -> ScoreView:
    if isinstance(result, (int, float)):
        data: dict[str, Any] = {"risk_score": result}
    else:
        data = to_mapping(result)
    risk_score = coerce_float(
        pick(
            data,
            "risk_score",
            "calibrated_probability",
            "calibrated_prob",
            "probability",
            "score",
        ),
        default=0.0,
    )
    trace = pick(data, "trace", "trace_payload", "stages_json", default={}) or {}
    trace_map = to_mapping(trace)
    stages = pick(trace_map, "stages", "stage_timings", default=None)
    total_ms = coerce_float(
        pick(data, "total_ms", "latency_ms", "elapsed_ms", default=None)
    )
    if total_ms is None:
        total_ms = coerce_float(trace_map.get("total_ms"))
    model_version = as_str(
        pick(data, "model_version", "model_ver", "version")
    ) or "unknown"
    return ScoreView(
        risk_score=float(risk_score or 0.0),
        risk_tier=canonical_tier(pick(data, "risk_tier", "tier")),
        lgb_prob=coerce_float(pick(data, "lgb_prob", "lgb_probability")),
        gru_prob=coerce_float(pick(data, "gru_prob", "gru_probability")),
        model_version=model_version,
        top_factors=list(
            pick(
                data,
                "top_factors",
                "drivers",
                "contributions",
                "shap_top",
                "explanation",
                default=[],
            )
            or []
        ),
        fired_rules=list(
            pick(data, "fired_rules", "rules_fired", "rules", default=[]) or []
        ),
        attention_weights=list(
            pick(
                data,
                "attention_weights",
                "week_attention",
                "attention",
                default=[],
            )
            or []
        ),
        total_ms=total_ms,
        trace={"total_ms": total_ms, "stages": list(stages or [])},
        raw=result,
    )


def normalize_policy(result: Any) -> PolicyView:
    data = to_mapping(result)
    reason = pick(
        data, "hard_stop_reason", "hard_stop_detail", "reason", "stop_reason"
    )
    hard_stop_value = pick(
        data, "hard_stop", "hard_stopped", "is_hard_stop", "hardstop", default=None
    )
    # A reason without an explicit flag still denotes a hard stop.
    hard_stop = bool(hard_stop_value) if hard_stop_value is not None else bool(reason)
    eligible = [
        normalize_token(item)
        for item in (pick(data, "eligible_methods", "eligible", "methods", "eligible_offers", default=[]) or [])
    ]
    channel = normalize_token(pick(data, "channel", "recommended_channel")) or "none"
    recommended = normalize_token(
        pick(data, "recommended_method", "method", "selected_method")
    ) or (eligible[0] if eligible else None)
    monitor_only = bool(
        pick(
            data,
            "monitor_only",
            default=(channel in {"none", ""} and not eligible),
        )
    )
    return PolicyView(
        hard_stop=hard_stop,
        hard_stop_reason=as_str(reason),
        channel=channel,
        eligible_methods=eligible,
        recommended_method=recommended,
        monitor_only=monitor_only,
        raw=result,
    )


def normalize_case(result: Any) -> CaseView:
    data = to_mapping(result)
    status = as_str(
        pick(data, "status", "intervention_status", "decision")
    ) or "PENDING_APPROVAL"
    return CaseView(
        status=status,
        intervention_id=pick(data, "intervention_id", "id"),
        graph_thread_id=as_str(pick(data, "graph_thread_id", "thread_id")),
        summary=pick(data, "case_summary", "summary", "brief"),
        raw=result,
    )


def normalize_execution(result: Any) -> ExecutionView:
    data = to_mapping(result)
    executed = bool(pick(data, "executed", "success", "ok", default=False))
    status = normalize_token(pick(data, "status", "delivery_status"))
    if not status:
        status = "executed" if executed else "failed"
    error = pick(data, "error", "error_message")
    if error is None:
        detail = data.get("detail")
        if isinstance(detail, Mapping):
            error = detail.get("reason") or detail.get("error") or detail.get("message")
        elif isinstance(detail, str):
            error = detail
    return ExecutionView(
        executed=executed,
        status=status,
        provider_message_id=as_str(
            pick(data, "provider_message_id", "message_id", "sid", "external_id")
        ),
        error=as_str(error) if error is not None else None,
        raw=result,
    )


_CLAIM_ALIASES = {
    "claimed": "claimed",
    "claim": "claimed",
    "in_progress": "claimed",
    "claimed_in_progress": "claimed",
    "started": "claimed",
    "duplicate": "duplicate",
    "already_executed": "duplicate",
    "already_in_progress": "duplicate",
    "skipped": "duplicate",
    "not_approved": "not_approved",
    "invalid_state": "not_approved",
    "missing": "missing",
    "not_found": "missing",
}


def normalize_claim(result: Any) -> str:
    """Normalise a dispatch claim outcome to ``claimed``/``duplicate``/..."""
    if result is None:
        return "claimed"
    if isinstance(result, bool):
        return "claimed" if result else "duplicate"
    data = to_mapping(result)
    raw = pick(data, "status", "state", "outcome", "result", default=None)
    if raw is None:
        claimed = pick(data, "claimed", "ok", default=None)
        if claimed is not None:
            return "claimed" if bool(claimed) else "duplicate"
        raw = result if isinstance(result, str) else None
    token = normalize_token(raw)
    if token in _CLAIM_ALIASES:
        return _CLAIM_ALIASES[token]
    if token in {"approved", "executed"}:
        return "duplicate" if token == "executed" else "not_approved"
    if token in {"failed", "error"}:
        return "not_approved"
    return "claimed" if not token else token
