"""Production wiring for the Kafka worker tier.

The workers themselves only know the narrow protocols in
:mod:`src.streaming.ports`. This module adapts the canonical storage, ML,
domain and agentic implementations to those protocols through explicit
contracts - no runtime module/attribute probing or signature adaptation.
"""

from __future__ import annotations

import hashlib
from contextlib import asynccontextmanager
from typing import Any, Mapping, Sequence

from src.core.config import Settings, get_settings
from src.core.utils import (
    call_maybe_async,
    jsonable,
    normalize_token,
    pick,
    to_mapping,
    uuid_or_none,
)
from .ports import (
    CaseWorkflow,
    ComplianceReader,
    EventPublisher,
    ExecutionAdapter,
    FeatureStore,
    InterventionWriter,
    PolicyEvaluator,
    ScorePersistence,
    Scorer,
)

# ---------------------------------------------------------------------------
# PostgreSQL session scope
# ---------------------------------------------------------------------------
@asynccontextmanager
async def _session_scope():
    """Yield an async SQLAlchemy session owned by this adapter boundary."""
    from src.storage.postgres.engine import async_session_scope

    async with async_session_scope() as session:
        yield session


# ---------------------------------------------------------------------------
# Cassandra feature store
# ---------------------------------------------------------------------------
class CassandraFeatureStoreAdapter:
    """Adapts ``src.storage.cassandra.store.CassandraStore`` to ``FeatureStore``."""

    def __init__(self, store: Any) -> None:
        self._store = store

    async def upsert_weekly_snapshot(
        self, customer_id: str, record: Mapping[str, Any]
    ) -> Any:
        payload = dict(record)
        payload.setdefault("customer_id", customer_id)
        return await call_maybe_async(self._store.upsert_weekly_snapshot, payload)

    async def fetch_latest_window(
        self, customer_id: str, up_to_week: Any | None = None, limit: int = 12
    ) -> Any:
        return await call_maybe_async(
            self._store.fetch_latest_window,
            customer_id,
            up_to_week=up_to_week,
            limit=limit,
        )

    async def insert_score_trace(
        self, customer_id: str, observation_week: Any, trace: Mapping[str, Any]
    ) -> Any:
        return await call_maybe_async(
            self._store.insert_score_trace,
            customer_id,
            observation_week,
            scored_at=trace.get("scored_at"),
            model_version=trace.get("model_version", "unknown"),
            total_ms=float(trace.get("total_ms") or 0.0),
            stages=trace.get("stages") or [],
            attention_weights=trace.get("attention_weights") or [],
        )


def resolve_cassandra_store() -> Any:
    from src.storage.cassandra.store import get_cassandra_store

    return get_cassandra_store()


# ---------------------------------------------------------------------------
# EWS scorer
# ---------------------------------------------------------------------------
_SCORER_CACHE: Scorer | None = None


def resolve_scorer() -> Scorer:
    """Return the process-wide scorer (models load once per worker process)."""
    global _SCORER_CACHE
    if _SCORER_CACHE is None:
        from src.ml.service import ScorerService

        _SCORER_CACHE = ScorerService()
    return _SCORER_CACHE


# ---------------------------------------------------------------------------
# PostgreSQL score persistence
# ---------------------------------------------------------------------------
def _demo_mode_enabled() -> bool:
    return get_settings().demo_mode


def _demo_contact_profile(customer_id: str) -> dict[str, str]:
    """Deterministic, clearly synthetic contact identity for the anonymised dataset.

    The telemetry dataset intentionally carries no PII, so demo-mode dispatches
    need a customer-master stand-in to resolve a channel recipient. Never used
    outside DEMO_MODE; production relies on the CRM customer master.
    """
    digest = hashlib.sha256(customer_id.encode("utf-8")).hexdigest()
    phone = f"+9198{int(digest[:12], 16) % 10**8:08d}"
    local = "".join(ch for ch in customer_id.lower() if ch.isalnum())[:40] or "demo"
    return {
        "full_name": f"Demo Customer {customer_id}",
        "phone_e164": phone,
        "email": f"{local}@demo.earlysignal.local",
    }


class PostgresScorePersistence:
    """Atomic upsert of ``customers`` latest risk + ``model_predictions``."""

    async def persist_score(
        self,
        *,
        customer_id: str,
        observation_week: Any,
        week_idx: int,
        record: Mapping[str, Any],
        score: Any,
        correlation_id: str | None = None,
    ) -> Any:
        from src.storage.postgres.repos import customers, predictions

        profile = {
            column: record.get(column)
            for column in customers.PROFILE_COLUMNS
            if record.get(column) is not None
        }
        if _demo_mode_enabled():
            for column, value in _demo_contact_profile(customer_id).items():
                profile.setdefault(column, value)
        risk = {
            "observation_week": observation_week,
            "risk_score": score.risk_score,
            "risk_tier": score.risk_tier,
            "shock_type": record.get("shock_type"),
        }
        async with _session_scope() as session:
            await customers.upsert_from_telemetry(
                session,
                customer_id,
                profile=profile,
                risk=risk,
                commit=False,
            )
            persisted = await predictions.upsert_prediction(
                session,
                customer_id,
                observation_week,
                score.model_version,
                score.risk_score,
                score.risk_tier,
                week_idx=week_idx,
                lgb_prob=score.lgb_prob,
                gru_prob=score.gru_prob,
                meta_raw_prob=None,
                fired_rules=jsonable(score.fired_rules),
                top_factors=jsonable(score.top_factors),
                attention_weights=jsonable(score.attention_weights),
                commit=False,
            )
            await session.commit()
        return persisted


# ---------------------------------------------------------------------------
# Compliance flags
# ---------------------------------------------------------------------------
class PostgresComplianceReader:
    """Reads real compliance flags + policy profile fields from PostgreSQL."""

    async def get_customer_context(self, customer_id: str) -> Mapping[str, Any]:
        from src.storage.postgres.repos import customers

        async with _session_scope() as session:
            row = await customers.get(session, customer_id)
        mapping = to_mapping(row)
        flags = {
            key: bool(mapping.get(key, False))
            for key in customers.COMPLIANCE_FLAG_COLUMNS
        }
        context = dict(mapping)
        context.update(flags)
        context["compliance_flags"] = flags
        return context

    async def get_compliance_flags(self, customer_id: str) -> Mapping[str, Any]:
        from src.storage.postgres.repos import customers

        async with _session_scope() as session:
            flags = await customers.get_compliance_flags(session, customer_id)
        return dict(flags)


# ---------------------------------------------------------------------------
# Deterministic policy engine
# ---------------------------------------------------------------------------
class PolicyEngineAdapter:
    """Adapts ``PolicyEngine.evaluate_flags`` to the async ``PolicyEvaluator`` port."""

    def __init__(self, engine: Any) -> None:
        self._engine = engine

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
    ) -> Any:
        flags = dict(compliance_flags or {})
        kwargs = {
            "customer_id": customer_id,
            "observation_week": observation_week,
            "risk_tier": risk_tier,
            "risk_score": risk_score,
            "product_type": product_type,
            "account_vintage_months": account_vintage_months,
            "missed_emi_count_rolling": missed_emi_count_rolling,
            "fraud_flag": bool(flags.get("fraud_flag", False)),
            "legal_npa_flag": bool(flags.get("legal_npa_flag", False)),
            "existing_restructuring": bool(flags.get("existing_restructuring", False)),
            "kyc_lapsed": bool(flags.get("kyc_lapsed", False)),
            "fired_rules": jsonable(list(fired_rules)),
        }
        return self._engine.evaluate_flags(
            **{key: value for key, value in kwargs.items() if value is not None}
        )


def _policy_engine_instance() -> Any:
    from src.domain.policy import policy_engine

    return policy_engine


def resolve_policy() -> PolicyEvaluator:
    """Resolve the deterministic policy engine singleton."""
    return PolicyEngineAdapter(_policy_engine_instance())


# ---------------------------------------------------------------------------
# LangGraph workflow
# ---------------------------------------------------------------------------
class AgenticCaseWorkflowAdapter:
    """Adapts ``AgenticCaseWorkflow.run_case(payload)`` to the port."""

    def __init__(self, workflow: Any) -> None:
        self._workflow = workflow

    async def run_case(
        self,
        *,
        customer_id: str,
        observation_week: Any,
        risk_tier: str,
        risk_score: float,
        prediction_id: Any,
        fired_rules: Sequence[Any],
        policy: Any,
        compliance_flags: Mapping[str, Any],
        correlation_id: str | None = None,
        product_type: str | None = None,
        account_vintage_months: int = 0,
        missed_emi_count_rolling: int = 0,
    ) -> Any:
        week = (
            observation_week.isoformat()
            if hasattr(observation_week, "isoformat")
            else str(observation_week)
        )
        payload = {
            "customer_id": customer_id,
            "observation_week": week,
            "prediction_id": prediction_id,
            "risk_score": risk_score,
            "risk_tier": risk_tier,
            "product_type": product_type,
            "account_vintage_months": account_vintage_months,
            "missed_emi_count_rolling": missed_emi_count_rolling,
            "fired_rules": jsonable(list(fired_rules)),
            "correlation_id": correlation_id,
            "compliance_flags": dict(compliance_flags),
            "graph_thread_id": f"case:{customer_id}:{week}",
        }
        return await call_maybe_async(self._workflow.run_case, payload)

    async def aclose(self) -> None:
        """Forward shutdown to the wrapped workflow (checkpointer pool)."""
        closer = getattr(self._workflow, "aclose", None)
        if closer is not None:
            await call_maybe_async(closer)


def resolve_workflow() -> CaseWorkflow:
    """Resolve (or construct) the LangGraph agentic case workflow."""
    return AgenticCaseWorkflowAdapter(build_agentic_workflow())


def build_agentic_workflow() -> Any:
    """Construct the production workflow with canonical tools, repos and DSN."""
    from src.agentic.graph import AgenticCaseWorkflow, WorkflowDeps
    from src.agentic.tools import AgenticToolkit

    feature_store = CassandraFeatureStoreAdapter(resolve_cassandra_store())
    customers_repo = _AgenticCustomersRepo()
    toolkit = AgenticToolkit(
        scorer=resolve_scorer(),
        history_repo=AgenticHistoryRepo(feature_store),
        predictions_repo=AgenticPredictionsRepo(),
        customers_repo=customers_repo,
    )
    deps = WorkflowDeps(
        toolkit=toolkit,
        interventions_repo=PostgresInterventionWriter(),
        customers_repo=customers_repo,
        gateway=None,
        policy_engine=_policy_engine_instance(),
    )
    return AgenticCaseWorkflow(deps=deps, dsn=get_settings().postgres_dsn)


class AgenticHistoryRepo:
    """Toolkit-facing history adapter (list of row dicts, causal window)."""

    def __init__(self, store: FeatureStore) -> None:
        self._store = store

    async def fetch_latest_window(
        self, customer_id: str, limit: int = 12, up_to_week: Any | None = None
    ) -> list[dict[str, Any]]:
        window = await self._store.fetch_latest_window(
            customer_id, up_to_week=up_to_week, limit=limit
        )
        if hasattr(window, "to_dict"):
            return list(window.to_dict("records"))
        return [dict(row) for row in (window or [])]


class AgenticPredictionsRepo:
    """Toolkit-facing prediction lookups for score explanations."""

    async def get_prediction(
        self, customer_id: str, week: Any | None = None
    ) -> dict[str, Any]:
        from src.storage.postgres.repos import predictions

        async with _session_scope() as session:
            row = await predictions.latest(session, customer_id)
        return to_mapping(row)


class _AgenticCustomersRepo:
    """``get_customer`` adapter used by the LangGraph customer-context helper."""

    async def get_customer(self, customer_id: str) -> dict[str, Any]:
        from src.storage.postgres.repos import customers

        async with _session_scope() as session:
            row = await customers.get(session, customer_id)
        return to_mapping(row)


class PostgresInterventionWriter:
    """The one Postgres adapter for both the streaming and agentic writer ports."""

    async def _write_hard_stop(
        self,
        *,
        customer_id: str,
        observation_week: Any,
        prediction_id: Any,
        reason: str,
        correlation_id: str | None,
    ) -> Any:
        from src.storage.postgres.repos import interventions

        async with _session_scope() as session:
            row = await interventions.create_hard_stop(
                session,
                customer_id,
                observation_week,
                reason,
                prediction_id=prediction_id,
                correlation_id=uuid_or_none(correlation_id),
                commit=False,
            )
            if row is not None:
                await session.commit()
        return row

    async def _write_pending(
        self,
        *,
        customer_id: str,
        observation_week: Any,
        prediction_id: Any,
        graph_thread_id: str | None,
        stress_narrative: str | None,
        recommended_method: str | None,
        eligible_methods: list | None,
        channel: str | None,
        outreach_message: str | None = None,
        message_tone: str | None = None,
        counterfactual_before: float | None = None,
        counterfactual_after: float | None = None,
        counterfactual_summary: str | None = None,
        correlation_id: str | None,
    ) -> Any:
        from src.storage.postgres.repos import interventions

        async with _session_scope() as session:
            row, created = await interventions.upsert_pending(
                session,
                customer_id,
                observation_week,
                prediction_id=prediction_id,
                graph_thread_id=graph_thread_id,
                stress_narrative=stress_narrative,
                recommended_method=recommended_method,
                eligible_methods=eligible_methods,
                channel=channel,
                outreach_message=outreach_message,
                message_tone=message_tone,
                counterfactual_risk_before=counterfactual_before,
                counterfactual_risk_after=counterfactual_after,
                counterfactual_summary=counterfactual_summary,
                correlation_id=uuid_or_none(correlation_id),
                commit=False,
            )
            if created and row is not None:
                await session.commit()
        return row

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
    ) -> Any:
        return await self._write_hard_stop(
            customer_id=customer_id,
            observation_week=observation_week,
            prediction_id=prediction_id,
            reason=reason,
            correlation_id=correlation_id,
        )

    async def record_pending(
        self,
        *,
        customer_id: str,
        observation_week: Any,
        prediction_id: Any,
        case: Any,
        policy: Any,
        correlation_id: str | None = None,
        idempotency_key: str | None = None,
    ) -> Any:
        return await self._write_pending(
            customer_id=customer_id,
            observation_week=observation_week,
            prediction_id=prediction_id,
            graph_thread_id=case.graph_thread_id,
            stress_narrative=None,
            recommended_method=policy.recommended_method,
            eligible_methods=list(policy.eligible_methods),
            channel=policy.channel,
            correlation_id=correlation_id,
        )

    async def upsert_hard_stop(
        self,
        *,
        customer_id: str,
        observation_week: Any,
        prediction_id: Any,
        hard_stop_reason: str,
        correlation_id: str | None = None,
    ) -> int:
        row = await self._write_hard_stop(
            customer_id=customer_id,
            observation_week=observation_week,
            prediction_id=prediction_id,
            reason=hard_stop_reason,
            correlation_id=correlation_id,
        )
        return _required_row_id(row, operation="hard-stop upsert")

    async def upsert_pending_approval(
        self,
        *,
        customer_id: str,
        observation_week: Any,
        prediction_id: Any = None,
        graph_thread_id: str | None = None,
        stress_narrative: str | None = None,
        chosen_method: str | None = None,
        recommended_method: str | None = None,
        eligible_methods: list | None = None,
        channel: str | None = None,
        outreach_message: str | None = None,
        message_tone: str | None = None,
        counterfactual_before: float | None = None,
        counterfactual_after: float | None = None,
        counterfactual_summary: str | None = None,
        correlation_id: str | None = None,
    ) -> int:
        row = await self._write_pending(
            customer_id=customer_id,
            observation_week=observation_week,
            prediction_id=prediction_id,
            graph_thread_id=graph_thread_id,
            stress_narrative=stress_narrative,
            recommended_method=chosen_method or recommended_method,
            eligible_methods=eligible_methods,
            channel=channel,
            outreach_message=outreach_message,
            message_tone=message_tone,
            counterfactual_before=counterfactual_before,
            counterfactual_after=counterfactual_after,
            counterfactual_summary=counterfactual_summary,
            correlation_id=correlation_id,
        )
        return _required_row_id(row, operation="pending-approval upsert")

    async def mark_approved(
        self,
        intervention_id: int,
        *,
        approved_by: Any = None,
        edited_message: str | None = None,
        correlation_id: str | None = None,
    ) -> bool:
        from src.storage.postgres.repos import interventions

        async with _session_scope() as session:
            row = await interventions.approve(
                session,
                intervention_id,
                actor_id=approved_by,
                actor_role="APPROVER",
                edited_message=edited_message,
                correlation_id=uuid_or_none(correlation_id),
                commit=False,
            )
            if row is not None:
                await session.commit()
        return row is not None

    async def mark_rejected(
        self,
        intervention_id: int,
        *,
        rejected_by: Any = None,
        rejection_reason: str | None = None,
        correlation_id: str | None = None,
    ) -> bool:
        from src.storage.postgres.repos import interventions

        async with _session_scope() as session:
            row = await interventions.reject(
                session,
                intervention_id,
                actor_id=rejected_by,
                actor_role="APPROVER",
                rejection_reason=rejection_reason,
                correlation_id=uuid_or_none(correlation_id),
                commit=False,
            )
            if row is not None:
                await session.commit()
        return row is not None

    async def begin_dispatch(
        self, *, intervention_id: Any, idempotency_key: str, channel: str
    ) -> Any:
        from src.storage.postgres.repos import customers, interventions

        async with _session_scope() as session:
            row = await interventions.claim_in_progress(
                session, intervention_id, commit=False
            )
            if row is None:
                current = await interventions.get_by_id(session, intervention_id)
                status = normalize_token(
                    pick(to_mapping(current), "status", default=None)
                )
                if status in {"in_progress", "executed"}:
                    return {"status": "duplicate"}
                return {"status": "not_approved"}
            row_map = to_mapping(row)
            customer = to_mapping(
                await customers.get(session, row_map.get("customer_id"))
            )
            recipient = (
                customer.get("phone_e164")
                if normalize_token(channel) == "whatsapp"
                else customer.get("email")
            )
            await session.commit()
        outcome = dict(row_map)
        outcome["status"] = "claimed"
        outcome["recipient"] = recipient
        outcome["outreach_message"] = row_map.get("outreach_message")
        return outcome

    async def mark_executed(
        self, *, intervention_id: Any, provider_message_id: str | None
    ) -> Any:
        from src.storage.postgres.repos import interventions

        async with _session_scope() as session:
            result = await interventions.mark_executed(
                session,
                intervention_id,
                provider_message_id=provider_message_id,
                commit=False,
            )
            if result is not None:
                await session.commit()
        return result

    async def mark_failed(self, *, intervention_id: Any, error: str) -> Any:
        from src.storage.postgres.repos import interventions

        async with _session_scope() as session:
            result = await interventions.mark_failed(
                session,
                intervention_id,
                last_error=error,
                commit=False,
            )
            if result is not None:
                await session.commit()
        return result


def _required_row_id(row: Any, *, operation: str) -> int:
    value = pick(to_mapping(row), "id", "intervention_id", default=None)
    if value is None:
        raise RuntimeError(f"intervention {operation} returned no row id")
    return int(value)


# ---------------------------------------------------------------------------
# Redis SSE publisher
# ---------------------------------------------------------------------------
def resolve_publisher() -> EventPublisher:
    from src.storage.redis.client import get_redis

    return get_redis()


# ---------------------------------------------------------------------------
# Channel executors
# ---------------------------------------------------------------------------
def _instantiate_executor(candidate: Any, channel: str) -> ExecutionAdapter:
    try:
        instance = candidate()
    except TypeError as exc:
        raise RuntimeError(
            f"streaming wiring: executor for '{channel}' cannot be constructed ({exc})"
        ) from exc
    if not isinstance(instance, ExecutionAdapter):
        raise RuntimeError(f"streaming wiring: invalid executor for channel '{channel}'")
    return instance


def resolve_executors() -> dict[str, ExecutionAdapter]:
    from src.agentic.executors.email import EmailExecutor
    from src.agentic.executors.whatsapp import TwilioWhatsAppExecutor

    return {
        "whatsapp": _instantiate_executor(TwilioWhatsAppExecutor, "whatsapp"),
        "email": _instantiate_executor(EmailExecutor, "email"),
    }
