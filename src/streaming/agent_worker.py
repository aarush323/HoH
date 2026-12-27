"""Agentic case worker: ``risk.scored`` -> PolicyEngine + LangGraph -> HITL.

For every scored customer-week whose tier is HIGH/MEDIUM (or that fired an
early-warning rule) the worker:

1. loads the **real** compliance flags from PostgreSQL ``customers``;
2. runs the deterministic :class:`PolicyEngine` (zero LLM hard-stops first);
3. on a hard stop, atomically inserts a ``HARD_STOPPED`` intervention plus an
   audit event and emits the outcome (no LangGraph call is made);
4. otherwise runs ``AgenticCaseWorkflow.run_case()`` which persists the case and
   pauses on ``interrupt()`` as ``PENDING_APPROVAL``;
5. emits ``InterventionEvent`` to ``interventions.events`` and a lightweight
   ``approval_created`` delta to Redis ``sse:live``;
6. returns so the base class commits the offset only after full success.

The workflow, policy engine, repositories and Redis publisher are injectable
dependencies (see :mod:`src.streaming.ports`) for fast, broker-free tests.
"""

from __future__ import annotations

import asyncio
import hashlib
from datetime import date
from typing import Any, Mapping, Sequence

from src.core.config import Settings, get_settings
from src.core.logging import configure_logging, get_logger, normalize_correlation_id
from src.core.metrics import (
    record_agent_case,
    record_policy_decision,
    record_sse_publish_failure,
)
from src.core.utils import (
    call_maybe_async,
    coerce_float,
    coerce_int,
    new_id,
    normalize_token,
    parse_date,
    pick,
    to_mapping,
    utcnow,
)
from src.domain.events import (
    EVENT_TYPE_INTERVENTION,
    InterventionEvent,
    RiskScoredEvent,
)
from .kafka_base import KafkaWorker, MessageContext, NonRetryableError
from .ports import (
    CaseWorkflow,
    ComplianceReader,
    EventPublisher,
    InterventionWriter,
    PolicyEvaluator,
    PolicyView,
    canonical_tier,
    normalize_case,
    normalize_policy,
)


def _requires_case(tier: Any, fired_rules: Sequence[Any] | None = None) -> bool:
    """Agentic worker trigger rule: HIGH/MEDIUM tier or fired warning rules."""
    return normalize_token(tier) in {"high", "medium"} or bool(fired_rules)


def _extract_intervention_id(value: Any) -> int | str | None:
    if isinstance(value, (int, str)) and not isinstance(value, bool):
        return value
    mapping = to_mapping(value)
    return pick(mapping, "intervention_id", "id")


def _coerce_id(value: Any) -> int | str | None:
    if value is None or isinstance(value, bool):
        return None
    if isinstance(value, int):
        return value
    text = str(value)
    return int(text) if text.isdigit() else text


def _idempotency_key(
    customer_id: str, week: date | None, channel: str, method: str | None
) -> str:
    raw = f"{customer_id}:{week.isoformat() if week else 'na'}:{channel}:{method or 'na'}"
    return hashlib.sha256(raw.encode("utf-8")).hexdigest()[:48]


class AgentWorker(KafkaWorker):
    """Consumes ``risk.scored`` and drives the bounded-agent HITL pipeline."""

    name = "agent-worker"

    def __init__(
        self,
        *,
        compliance: ComplianceReader,
        policy: PolicyEvaluator,
        workflow: CaseWorkflow,
        interventions: InterventionWriter,
        publisher: EventPublisher | None = None,
        **kwargs: Any,
    ) -> None:
        super().__init__(**kwargs)
        self.topics = (self.settings.kafka_topic_risk_scored,)
        self.group_id = self.settings.kafka_agent_group_id
        self._compliance = compliance
        self._policy = policy
        self._workflow = workflow
        self._interventions = interventions
        self._publisher = publisher

    # -- handler -----------------------------------------------------------
    async def handle(self, ctx: MessageContext, value: Any) -> None:
        event = RiskScoredEvent.model_validate(value)
        fields = to_mapping(event)
        customer_id = pick(fields, "customer_id")
        if not customer_id:
            raise NonRetryableError("risk.scored event is missing customer_id")
        customer_id = str(customer_id)
        risk_tier = canonical_tier(pick(fields, "risk_tier", "tier"))
        risk_score = coerce_float(pick(fields, "risk_score", "risk_probability"), 0.0) or 0.0
        fired_rules = list(pick(fields, "fired_rules", "rules_fired", default=[]) or [])
        week = parse_date(pick(fields, "observation_week"))
        prediction_id = _coerce_id(pick(fields, "prediction_id"))
        correlation_id = (
            normalize_correlation_id(
                ctx.correlation_id or fields.get("correlation_id")
            )
            or new_id()
        )

        if not _requires_case(risk_tier, fired_rules):
            record_agent_case(outcome="skipped", tier=risk_tier)
            self.log.info(
                "case_skipped",
                customer_id=customer_id,
                risk_tier=risk_tier,
                fired_rules=len(fired_rules),
            )
            return

        customer_context = await self._load_customer_context(customer_id)
        raw_flags = dict(customer_context.get("compliance_flags") or {})
        compliance_flags = {
            key: bool(customer_context.get(key, raw_flags.get(key, False)))
            for key in (
                "fraud_flag",
                "legal_npa_flag",
                "existing_restructuring",
                "kyc_lapsed",
            )
        }
        profile = {
            "product_type": customer_context.get("product_type"),
            "account_vintage_months": coerce_int(
                customer_context.get("account_vintage_months"), 0
            ),
            "missed_emi_count_rolling": coerce_int(
                customer_context.get("missed_emi_count_rolling"), 0
            ),
        }

        decision_raw = await call_maybe_async(
            self._policy.evaluate,
            customer_id=customer_id,
            risk_tier=risk_tier,
            risk_score=risk_score,
            fired_rules=fired_rules,
            compliance_flags=compliance_flags,
            observation_week=week,
            product_type=profile["product_type"],
            account_vintage_months=profile["account_vintage_months"],
            missed_emi_count_rolling=profile["missed_emi_count_rolling"],
        )
        decision = normalize_policy(decision_raw)
        record_policy_decision(
            channel=decision.channel,
            severity=risk_tier,
            hard_stop=decision.hard_stop,
        )
        idempotency_key = _idempotency_key(
            customer_id, week, decision.channel, decision.recommended_method
        )

        if decision.hard_stop:
            await self._handle_hard_stop(
                ctx=ctx,
                customer_id=customer_id,
                week=week,
                prediction_id=prediction_id,
                risk_score=risk_score,
                risk_tier=risk_tier,
                decision=decision,
                correlation_id=correlation_id,
                idempotency_key=idempotency_key,
            )
            return

        if decision.monitor_only and not decision.eligible_methods:
            record_agent_case(outcome="monitor_only", tier=risk_tier)
            self.log.info(
                "case_monitor_only",
                customer_id=customer_id,
                risk_tier=risk_tier,
                channel=decision.channel,
            )
            return

        case_raw = await call_maybe_async(
            self._workflow.run_case,
            customer_id=customer_id,
            observation_week=week,
            risk_tier=risk_tier,
            risk_score=risk_score,
            prediction_id=prediction_id,
            fired_rules=fired_rules,
            policy=decision,
            compliance_flags=compliance_flags,
            correlation_id=correlation_id,
            product_type=profile["product_type"],
            account_vintage_months=profile["account_vintage_months"],
            missed_emi_count_rolling=profile["missed_emi_count_rolling"],
        )
        case = normalize_case(case_raw)
        if normalize_token(case.status) == "hard_stopped":
            await self._handle_hard_stop(
                ctx=ctx,
                customer_id=customer_id,
                week=week,
                prediction_id=prediction_id,
                risk_score=risk_score,
                risk_tier=risk_tier,
                decision=PolicyView(
                    hard_stop=True,
                    hard_stop_reason="Workflow policy gate returned HARD_STOPPED",
                    raw=case.raw,
                ),
                correlation_id=correlation_id,
                idempotency_key=idempotency_key,
                intervention_id=case.intervention_id,
            )
            return

        intervention_id = _coerce_id(case.intervention_id)
        if intervention_id is None:
            # Some workflow versions persist the case without returning its id;
            # ``record_pending`` is an idempotent upsert guarded to
            # status=PENDING_APPROVAL, so this is safe to call.
            outcome = await call_maybe_async(
                self._interventions.record_pending,
                customer_id=customer_id,
                observation_week=week,
                prediction_id=prediction_id,
                case=case,
                policy=decision,
                correlation_id=correlation_id,
                idempotency_key=idempotency_key,
            )
            intervention_id = _coerce_id(_extract_intervention_id(outcome))

        await self._emit_intervention(
            customer_id=customer_id,
            week=week,
            intervention_id=intervention_id,
            status=case.status or "PENDING_APPROVAL",
            channel=decision.channel,
            method=decision.recommended_method,
            actor_id=None,
            idempotency_key=idempotency_key,
            correlation_id=correlation_id,
            sse_payload={
                "type": "approval_created",
                "intervention_id": intervention_id,
                "customer_id": customer_id,
                "observation_week": week.isoformat() if week else None,
                "risk_tier": risk_tier,
                "risk_score": risk_score,
                "channel": decision.channel,
                "recommended_method": decision.recommended_method,
                "graph_thread_id": case.graph_thread_id,
            },
        )
        record_agent_case(outcome="pending_approval", tier=risk_tier)
        self.log.info(
            "case_pending_approval",
            customer_id=customer_id,
            intervention_id=intervention_id,
            risk_tier=risk_tier,
            channel=decision.channel,
            method=decision.recommended_method,
            graph_thread_id=case.graph_thread_id,
        )

    # -- paths -------------------------------------------------------------
    async def on_stop(self) -> None:
        """Release the LangGraph checkpointer pool when the worker drains."""
        closer = getattr(self._workflow, "aclose", None)
        if closer is None:
            return
        try:
            await call_maybe_async(closer)
            self.log.info("agent_workflow_closed")
        except Exception as exc:  # shutdown best-effort; never mask exit
            self.log.warning("agent_workflow_close_failed", error=str(exc))

    async def _load_customer_context(self, customer_id: str) -> dict[str, Any]:
        """Compliance flags plus policy profile fields from PostgreSQL."""
        raw = await call_maybe_async(self._compliance.get_customer_context, customer_id)
        mapping = to_mapping(raw)
        nested = mapping.get("compliance_flags")
        if isinstance(nested, Mapping):
            mapping.update(dict(nested))
        return mapping

    async def _handle_hard_stop(
        self,
        *,
        ctx: MessageContext,
        customer_id: str,
        week: date | None,
        prediction_id: int | str | None,
        risk_score: float,
        risk_tier: str,
        decision: PolicyView,
        correlation_id: str,
        idempotency_key: str,
        intervention_id: Any = None,
    ) -> None:
        reason = decision.hard_stop_reason or "Compliance hard stop"
        if intervention_id is None:
            outcome = await call_maybe_async(
                self._interventions.record_hard_stop,
                customer_id=customer_id,
                observation_week=week,
                prediction_id=prediction_id,
                reason=reason,
                risk_score=risk_score,
                risk_tier=risk_tier,
                correlation_id=correlation_id,
                idempotency_key=idempotency_key,
            )
            intervention_id = _coerce_id(_extract_intervention_id(outcome))
        await self._emit_intervention(
            customer_id=customer_id,
            week=week,
            intervention_id=intervention_id,
            status="HARD_STOPPED",
            channel="none",
            method=None,
            actor_id=None,
            idempotency_key=idempotency_key,
            correlation_id=correlation_id,
            sse_payload={
                "type": "hard_stopped",
                "intervention_id": intervention_id,
                "customer_id": customer_id,
                "observation_week": week.isoformat() if week else None,
                "risk_tier": risk_tier,
                "risk_score": risk_score,
                "reason": reason,
            },
        )
        record_agent_case(outcome="hard_stopped", tier=risk_tier)
        self.log.warning(
            "case_hard_stopped",
            customer_id=customer_id,
            intervention_id=intervention_id,
            reason=reason,
        )

    async def _emit_intervention(
        self,
        *,
        customer_id: str,
        week: date | None,
        intervention_id: Any,
        status: str,
        channel: str,
        method: str | None,
        actor_id: str,
        idempotency_key: str,
        correlation_id: str,
        sse_payload: Mapping[str, Any],
    ) -> None:
        if intervention_id is not None:
            event = InterventionEvent(
                event_id=new_id(),
                correlation_id=correlation_id,
                occurred_at=utcnow(),
                intervention_id=intervention_id,
                customer_id=customer_id,
                observation_week=week,
                status=status,
                channel=channel,
                method=method,
                actor_id=actor_id,
                idempotency_key=idempotency_key,
            )
            await self.send_event(
                self.settings.kafka_topic_interventions,
                event,
                key=customer_id,
                correlation_id=correlation_id,
                event_type=EVENT_TYPE_INTERVENTION,
            )
        else:  # pragma: no cover - defensive; the graph always persists a case
            self.log.error(
                "intervention_event_skipped_missing_id",
                customer_id=customer_id,
                status=status,
            )
        await self._publish_sse(sse_payload)

    async def _publish_sse(self, payload: Mapping[str, Any]) -> None:
        if self._publisher is None:
            return
        try:
            await call_maybe_async(
                self._publisher.publish, self.settings.redis_sse_channel, payload
            )
        except Exception as exc:  # noqa: BLE001 - SSE is best-effort
            self.log.warning("sse_publish_failed", error=str(exc))
            record_sse_publish_failure(worker=self.name)


def build_agent_worker(
    settings: Settings | None = None, **overrides: Any
) -> AgentWorker:
    """Compose the production worker from canonical adapters."""
    from .wiring import (
        PostgresComplianceReader,
        PostgresInterventionWriter,
        resolve_policy,
        resolve_publisher,
        resolve_workflow,
    )

    settings = settings or get_settings()
    compliance = overrides.pop("compliance", None) or PostgresComplianceReader()
    policy = overrides.pop("policy", None) or resolve_policy()
    workflow = overrides.pop("workflow", None) or resolve_workflow()
    interventions = overrides.pop("interventions", None) or PostgresInterventionWriter()
    publisher = overrides.pop("publisher", None)
    if publisher is None:
        publisher = resolve_publisher()
    return AgentWorker(
        settings=settings,
        compliance=compliance,
        policy=policy,
        workflow=workflow,
        interventions=interventions,
        publisher=publisher,
        health_port=overrides.pop("health_port", settings.agent_worker_health_port),
        **overrides,
    )


def main(argv: Any = None) -> int:
    settings = get_settings()
    configure_logging(
        level=settings.log_level,
        json_logs=settings.log_json,
        service_name=settings.service_name,
    )
    logger = get_logger("early_signal.streaming.agent_worker")
    logger.info(
        "starting_worker",
        worker="agent-worker",
        bootstrap_servers=settings.kafka_bootstrap_servers,
        topic=settings.kafka_topic_risk_scored,
    )
    worker = build_agent_worker(settings=settings)
    try:
        asyncio.run(worker.run())
    except KeyboardInterrupt:  # pragma: no cover
        pass
    return 0


if __name__ == "__main__":  # pragma: no cover
    raise SystemExit(main())
