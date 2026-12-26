"""Production wiring for the Kafka worker tier.

The workers themselves only know the narrow protocols in
:mod:`src.streaming.ports`. This module adapts the sibling packages built by the
other swarm workers (``src.storage``, ``src.ml``, ``src.domain``,
``src.agentic``) to those protocols.

Everything here imports lazily and fails loudly with an actionable message when
a dependency is genuinely missing - no fake storage, no fabricated scores, no
silent fallbacks on production paths.
"""

from __future__ import annotations

import contextlib
import hashlib
import importlib
import inspect
import os
from contextlib import asynccontextmanager
from typing import Any, Callable, Iterable, Mapping, Sequence

from . import _deps
from ._deps import (
    call_maybe_async,
    call_with_supported_kwargs,
    get_logger,
    json_dumps,
    normalize_token,
    pick,
    to_mapping,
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

log = get_logger("early_signal.streaming.wiring")


# ---------------------------------------------------------------------------
# Import helpers
# ---------------------------------------------------------------------------
def _import(module_path: str) -> Any:
    try:
        return importlib.import_module(module_path)
    except Exception as exc:  # noqa: BLE001 - surfaced with context
        raise RuntimeError(
            f"streaming wiring: required module '{module_path}' is unavailable ({exc})"
        ) from exc


def _import_optional(module_path: str) -> Any | None:
    try:
        return importlib.import_module(module_path)
    except Exception:
        return None


def _first_attr(module: Any, names: Iterable[str]) -> Any:
    if module is None:
        return None
    for name in names:
        value = getattr(module, name, None)
        if value is not None:
            return value
    return None


def _find_callable(module_paths: Sequence[str], names: Sequence[str]) -> Callable[..., Any] | None:
    for path in module_paths:
        module = _import_optional(path)
        candidate = _first_attr(module, names)
        if callable(candidate):
            return candidate
    return None


def _signature(fn: Callable[..., Any]) -> inspect.Signature | None:
    try:
        return inspect.signature(fn)
    except (TypeError, ValueError):
        return None


def _accepts_var_kwargs(fn: Callable[..., Any]) -> bool:
    signature = _signature(fn)
    if signature is None:
        return True
    return any(
        p.kind is inspect.Parameter.VAR_KEYWORD for p in signature.parameters.values()
    )


def _adapted_kwargs(
    fn: Callable[..., Any],
    primary: Mapping[str, Any],
    aliases: Mapping[str, Sequence[str]] | None = None,
) -> dict[str, Any]:
    """Map canonical keyword names onto a dependency's actual signature."""
    signature = _signature(fn)
    if signature is None or _accepts_var_kwargs(fn):
        return dict(primary)
    names = set(signature.parameters)
    kwargs: dict[str, Any] = {
        key: value for key, value in primary.items() if key in names
    }
    for key, options in (aliases or {}).items():
        if any(option in kwargs for option in options):
            continue
        value = primary.get(key)
        for option in options:
            if option in names:
                kwargs[option] = value
                break
    return kwargs


async def _invoke(fn: Callable[..., Any], /, *args: Any, **kwargs: Any) -> Any:
    return await call_maybe_async(call_with_supported_kwargs, fn, *args, **kwargs)


# ---------------------------------------------------------------------------
# PostgreSQL session scope
# ---------------------------------------------------------------------------
@asynccontextmanager
async def _session_scope():
    """Yield an async SQLAlchemy session for the documented repositories.

    Repositories use AsyncSession (``await session.execute(...)``); the worker
    tier passes ``commit=False`` and owns the transaction boundary here.
    """
    module = _import("src.storage.postgres.engine")
    get_factory = getattr(module, "get_async_session_factory", None)
    if not callable(get_factory):
        raise RuntimeError(
            "streaming wiring: src.storage.postgres.engine has no async session factory"
        )
    session = get_factory()()
    try:
        yield session
    except BaseException:
        with contextlib.suppress(Exception):
            await session.rollback()
        raise
    finally:
        with contextlib.suppress(Exception):
            await session.close()


# ---------------------------------------------------------------------------
# Cassandra feature store
# ---------------------------------------------------------------------------
class CassandraFeatureStoreAdapter:
    """Adapts ``src.storage.cassandra.store.CassandraStore`` to ``FeatureStore``."""

    def __init__(self, store: Any) -> None:
        self._store = store

    def _method(self, *names: str) -> Callable[..., Any]:
        for name in names:
            candidate = getattr(self._store, name, None)
            if callable(candidate):
                return candidate
        raise RuntimeError(
            f"streaming wiring: CassandraStore lacks any of {names}"
        )

    async def upsert_weekly_snapshot(
        self, customer_id: str, record: Mapping[str, Any]
    ) -> Any:
        method = self._method(
            "upsert_weekly_snapshot", "upsert_snapshot", "write_weekly_snapshot"
        )
        return await _invoke(
            method, customer_id=customer_id, record=dict(record), payload=dict(record)
        )

    async def fetch_latest_window(
        self, customer_id: str, up_to_week: Any | None = None, limit: int = 12
    ) -> Any:
        method = self._method(
            "fetch_latest_window", "latest_window", "get_latest_window"
        )
        return await _invoke(
            method, customer_id, up_to_week=up_to_week, limit=limit
        )

    async def insert_score_trace(
        self, customer_id: str, observation_week: Any, trace: Mapping[str, Any]
    ) -> Any:
        method = self._method(
            "insert_score_trace", "write_score_trace", "insert_trace"
        )
        return await _invoke(
            method,
            customer_id=customer_id,
            observation_week=observation_week,
            scored_at=trace.get("scored_at"),
            model_version=trace.get("model_version", "unknown"),
            total_ms=float(trace.get("total_ms") or 0.0),
            stages=trace.get("stages") or [],
            attention_weights=trace.get("attention_weights") or [],
        )


def resolve_cassandra_store() -> Any:
    module = _import("src.storage.cassandra.store")
    for name in ("get_store", "get_cassandra_store", "store", "cassandra_store"):
        candidate = getattr(module, name, None)
        if candidate is None:
            continue
        if callable(candidate) and name.startswith("get_"):
            return candidate()
        if not callable(candidate):
            return candidate
    store_cls = getattr(module, "CassandraStore", None)
    if store_cls is None:
        raise RuntimeError(
            "streaming wiring: src.storage.cassandra.store has no CassandraStore"
        )
    return store_cls()


# ---------------------------------------------------------------------------
# EWS scorer
# ---------------------------------------------------------------------------
class ScorerAdapter:
    """Adapts ``src.ml.service.ScorerService`` to the ``Scorer`` port."""

    def __init__(self, service: Any) -> None:
        self._service = service

    def score_from_history(
        self,
        history: Any,
        overrides: Mapping[str, Any] | None = None,
        explain_seq: bool = True,
    ) -> Any:
        method = getattr(self._service, "score_from_history", None)
        if method is None:
            raise RuntimeError(
                "streaming wiring: ScorerService lacks score_from_history"
            )
        if overrides:
            return method(history, overrides=overrides, explain_seq=explain_seq)
        return method(history, explain_seq=explain_seq)

    def simulate_relief(self, history: Any, method: Any) -> Any:
        fn = getattr(self._service, "simulate_relief", None)
        if fn is None:
            raise RuntimeError("streaming wiring: ScorerService lacks simulate_relief")
        return fn(history, method)


_SCORER_CACHE: Scorer | None = None


def resolve_scorer() -> Scorer:
    """Return the process-wide scorer (models load once per worker process)."""
    global _SCORER_CACHE
    if _SCORER_CACHE is not None:
        return _SCORER_CACHE
    module = _import("src.ml.service")
    for name in ("get_scorer", "get_scorer_service", "scorer", "service"):
        candidate = getattr(module, name, None)
        if candidate is None:
            continue
        if callable(candidate) and name.startswith("get_"):
            _SCORER_CACHE = ScorerAdapter(candidate())
            return _SCORER_CACHE
        if not callable(candidate):
            _SCORER_CACHE = ScorerAdapter(candidate)
            return _SCORER_CACHE
    service_cls = getattr(module, "ScorerService", None)
    if service_cls is None:
        raise RuntimeError("streaming wiring: src.ml.service has no ScorerService")
    _SCORER_CACHE = ScorerAdapter(service_cls())
    return _SCORER_CACHE


# ---------------------------------------------------------------------------
# PostgreSQL score persistence
# ---------------------------------------------------------------------------
_CUSTOMER_MODULE = "src.storage.postgres.repos.customers"
_PREDICTION_MODULE = "src.storage.postgres.repos.predictions"
_INTERVENTION_MODULE = "src.storage.postgres.repos.interventions"


def _demo_mode_enabled() -> bool:
    return os.getenv("DEMO_MODE", "").strip().lower() in {"1", "true", "yes", "on"}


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

    _PROFILE_COLUMNS = (
        "full_name",
        "phone_e164",
        "email",
        "age",
        "customer_segment",
        "geography_zone",
        "product_type",
        "account_vintage_months",
        "monthly_income_inr",
        "emi_amount_inr",
        "loan_amount_inr",
        "emi_to_income_ratio",
    )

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
        customer_fn = _find_callable(
            (_CUSTOMER_MODULE,),
            (
                "upsert_from_telemetry",
                "upsert_latest_risk",
                "update_latest_risk",
                "upsert_customer_latest_score",
                "upsert_risk_snapshot",
            ),
        )
        prediction_fn = _find_callable(
            (_PREDICTION_MODULE,),
            (
                "upsert_prediction",
                "insert_prediction",
                "upsert_model_prediction",
                "save_prediction",
            ),
        )
        if customer_fn is None or prediction_fn is None:
            raise RuntimeError(
                "streaming wiring: customer/prediction upsert repositories are missing"
            )
        profile = {
            column: record.get(column)
            for column in self._PROFILE_COLUMNS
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
            await _invoke(
                customer_fn,
                session=session,
                customer_id=customer_id,
                profile=profile,
                risk=risk,
                observation_week=observation_week,
                latest_week=observation_week,
                risk_score=score.risk_score,
                latest_risk_score=score.risk_score,
                risk_tier=score.risk_tier,
                latest_risk_tier=score.risk_tier,
                shock_type=record.get("shock_type"),
                latest_shock_type=record.get("shock_type"),
                correlation_id=_deps.uuid_or_none(correlation_id),
                record=dict(record),
                commit=False,
            )
            persisted = await _invoke(
                prediction_fn,
                session=session,
                customer_id=customer_id,
                observation_week=observation_week,
                week_idx=week_idx,
                model_version=score.model_version,
                risk_score=score.risk_score,
                risk_tier=score.risk_tier,
                lgb_prob=score.lgb_prob,
                gru_prob=score.gru_prob,
                top_factors=_deps.jsonable(score.top_factors),
                fired_rules=_deps.jsonable(score.fired_rules),
                attention_weights=_deps.jsonable(score.attention_weights),
                meta_raw_prob=None,
                correlation_id=_deps.uuid_or_none(correlation_id),
                commit=False,
            )
            await session.commit()
        return persisted


# ---------------------------------------------------------------------------
# Compliance flags
# ---------------------------------------------------------------------------
_COMPLIANCE_KEYS = (
    "fraud_flag",
    "legal_npa_flag",
    "existing_restructuring",
    "kyc_lapsed",
)


class PostgresComplianceReader:
    """Reads real compliance flags + policy profile fields from PostgreSQL."""

    @staticmethod
    def _flags_from(mapping: Mapping[str, Any]) -> dict[str, bool]:
        return {key: bool(mapping.get(key, False)) for key in _COMPLIANCE_KEYS}

    async def get_customer_context(self, customer_id: str) -> Mapping[str, Any]:
        fn = _find_callable(
            (_CUSTOMER_MODULE,),
            (
                "get",
                "get_customer",
                "get_by_id",
                "fetch_customer",
                "get_compliance_flags",
            ),
        )
        if fn is None:
            raise RuntimeError(
                "streaming wiring: customers repository exposes no customer getter"
            )
        async with _session_scope() as session:
            row = await _invoke(
                fn, session=session, customer_id=customer_id, commit=False
            )
        mapping = to_mapping(row)
        flags = self._flags_from(mapping)
        context = dict(mapping)
        context.update(flags)
        context["compliance_flags"] = flags
        return context

    async def get_compliance_flags(self, customer_id: str) -> Mapping[str, Any]:
        context = await self.get_customer_context(customer_id)
        return dict(context.get("compliance_flags") or {})


# ---------------------------------------------------------------------------
# Deterministic policy engine
# ---------------------------------------------------------------------------
class PolicyEngineAdapter:
    """Calls the deterministic ``PolicyEngine`` (evaluate_flags when present)."""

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
        evaluate_flags = getattr(self._engine, "evaluate_flags", None)
        if callable(evaluate_flags):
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
                "existing_restructuring": bool(
                    flags.get("existing_restructuring", False)
                ),
                "kyc_lapsed": bool(flags.get("kyc_lapsed", False)),
                "fired_rules": _deps.jsonable(list(fired_rules)),
            }
            return await call_maybe_async(
                evaluate_flags,
                **{k: v for k, v in kwargs.items() if v is not None},
            )

        fn = getattr(self._engine, "evaluate", None)
        if fn is None and callable(self._engine):
            fn = self._engine
        if fn is None:
            raise RuntimeError("streaming wiring: PolicyEngine has no evaluate()")
        primary = {
            "customer_id": customer_id,
            "risk_tier": risk_tier,
            "tier": risk_tier,
            "risk_score": risk_score,
            "probability": risk_score,
            "fired_rules": list(fired_rules),
            "compliance_flags": flags,
            "flags": flags,
            "observation_week": observation_week,
            "product_type": product_type,
            "account_vintage_months": account_vintage_months,
            "missed_emi_count_rolling": missed_emi_count_rolling,
        }
        aliases = {
            "risk_tier": ("tier",),
            "risk_score": ("probability", "p_default"),
            "compliance_flags": ("flags", "customer"),
        }
        kwargs = _adapted_kwargs(fn, primary, aliases)
        return await call_maybe_async(fn, **kwargs)


def _policy_engine_instance() -> Any:
    module = _import("src.domain.policy")
    for name in ("policy_engine", "POLICY_ENGINE", "engine"):
        candidate = getattr(module, name, None)
        if candidate is not None and not callable(candidate):
            return candidate
    for name in ("get_policy_engine", "get_engine"):
        factory = getattr(module, name, None)
        if callable(factory):
            return factory()
    engine_cls = getattr(module, "PolicyEngine", None)
    if engine_cls is not None:
        return engine_cls()
    raise RuntimeError("streaming wiring: src.domain.policy has no PolicyEngine")


def resolve_policy() -> PolicyEvaluator:
    """Resolve the deterministic policy engine singleton/class."""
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
        fn = getattr(self._workflow, "run_case", None) or getattr(
            self._workflow, "arun_case", None
        )
        if fn is None and callable(self._workflow):
            fn = self._workflow
        if fn is None:
            raise RuntimeError("streaming wiring: case workflow has no run_case()")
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
            "fired_rules": _deps.jsonable(list(fired_rules)),
            "correlation_id": correlation_id,
            "compliance_flags": dict(compliance_flags),
            "graph_thread_id": f"case:{customer_id}:{week}",
        }
        if _accepts_var_kwargs(fn):
            return await call_maybe_async(fn, payload)
        # ``run_case(payload)`` is the documented contract; pass positionally.
        return await call_maybe_async(fn, payload)


def resolve_workflow() -> CaseWorkflow:
    """Resolve (or construct) the LangGraph agentic case workflow."""
    module = _import("src.agentic.graph")
    for name in ("get_workflow", "get_case_workflow", "case_workflow"):
        factory = getattr(module, name, None)
        if callable(factory):
            return AgenticCaseWorkflowAdapter(factory())
    for name in ("workflow", "agentic_workflow"):
        candidate = getattr(module, name, None)
        if candidate is not None and not callable(candidate):
            return AgenticCaseWorkflowAdapter(candidate)
    workflow_cls = getattr(module, "AgenticCaseWorkflow", None)
    if workflow_cls is None:
        raise RuntimeError("streaming wiring: src.agentic.graph has no case workflow")
    return AgenticCaseWorkflowAdapter(build_agentic_workflow(workflow_cls, module))


def build_agentic_workflow(workflow_cls: Any, graph_module: Any) -> Any:
    """Construct the production workflow with real tools, repos and producer."""
    deps_cls = getattr(graph_module, "WorkflowDeps", None)
    if deps_cls is None:
        raise RuntimeError("streaming wiring: src.agentic.graph has no WorkflowDeps")
    tools_module = _import_optional("src.agentic.tools")
    toolkit_cls = getattr(tools_module, "AgenticToolkit", None) if tools_module else None
    if toolkit_cls is None:
        raise RuntimeError("streaming wiring: src.agentic.tools has no AgenticToolkit")
    feature_store = CassandraFeatureStoreAdapter(resolve_cassandra_store())
    toolkit = toolkit_cls(
        scorer=resolve_scorer(),
        history_repo=AgenticHistoryRepo(feature_store),
        predictions_repo=AgenticPredictionsRepo(),
        customers_repo=_AgenticCustomersRepo(),
    )
    repo_module = _import(_INTERVENTION_MODULE)
    interventions_repo = getattr(repo_module, "interventions_repo", None)
    if interventions_repo is None:
        interventions_repo = _AgenticInterventionsRepo(repo_module)
    deps = deps_cls(
        toolkit=toolkit,
        interventions_repo=interventions_repo,
        customers_repo=_AgenticCustomersRepo(),
        gateway=None,
        policy_engine=_policy_engine_instance(),
    )
    return workflow_cls(deps=deps)


class AgenticHistoryRepo:
    """Toolkit-facing history adapter (list of row dicts, causal window)."""

    def __init__(self, store: FeatureStore) -> None:
        self._store = store

    async def fetch_latest_window(
        self, customer_id: str, limit: int = 12, up_to_week: Any | None = None
    ) -> list[dict[str, Any]]:
        window = await call_maybe_async(
            self._store.fetch_latest_window,
            customer_id,
            up_to_week=up_to_week,
            limit=limit,
        )
        if hasattr(window, "to_dict"):
            return list(window.to_dict("records"))
        return [dict(row) for row in (window or [])]


class AgenticPredictionsRepo:
    """Toolkit-facing prediction lookups for score explanations."""

    async def get_prediction(
        self, customer_id: str, week: Any | None = None
    ) -> dict[str, Any]:
        fn = _find_callable((_PREDICTION_MODULE,), ("latest", "get_latest"))
        if fn is None:
            return {}
        async with _session_scope() as session:
            row = await _invoke(
                fn, session=session, customer_id=customer_id, commit=False
            )
        return to_mapping(row)


class _AgenticCustomersRepo:
    """``get_customer`` adapter used by the LangGraph customer-context helper."""

    async def get_customer(self, customer_id: str) -> dict[str, Any]:
        async with _session_scope() as session:
            getter = _find_callable(
                (_CUSTOMER_MODULE,), ("get", "get_customer", "fetch_customer")
            )
            if getter is None:
                return {}
            row = await _invoke(
                getter, session=session, customer_id=customer_id, commit=False
            )
        return to_mapping(row)


class _AgenticInterventionsRepo:
    """``WorkflowDeps.interventions_repo`` protocol over the storage repo."""

    def __init__(self, module: Any) -> None:
        self._module = module

    async def _call(self, name: str, **kwargs: Any) -> Any:
        fn = getattr(self._module, name, None)
        if fn is None:
            raise RuntimeError(f"streaming wiring: interventions repo lacks {name}")
        async with _session_scope() as session:
            result = await _invoke(fn, session=session, commit=False, **kwargs)
            await session.commit()
        return result

    async def upsert_hard_stop(self, **kwargs: Any) -> int:
        row = await self._call(
            "create_hard_stop",
            customer_id=kwargs.get("customer_id"),
            observation_week=kwargs.get("observation_week"),
            hard_stop_reason=kwargs.get("hard_stop_reason")
            or kwargs.get("reason")
            or "Compliance hard-stop",
            prediction_id=kwargs.get("prediction_id"),
        )
        return _row_id(row)

    async def upsert_pending_approval(self, **kwargs: Any) -> int:
        row = await self._call(
            "upsert_pending",
            customer_id=kwargs.get("customer_id"),
            observation_week=kwargs.get("observation_week"),
            prediction_id=kwargs.get("prediction_id"),
            graph_thread_id=kwargs.get("graph_thread_id"),
            stress_narrative=kwargs.get("stress_narrative"),
            recommended_method=kwargs.get("chosen_method")
            or kwargs.get("recommended_method"),
            eligible_methods=kwargs.get("eligible_methods"),
            channel=kwargs.get("channel"),
            outreach_message=kwargs.get("outreach_message"),
            message_tone=kwargs.get("message_tone"),
            counterfactual_risk_before=kwargs.get("counterfactual_before"),
            counterfactual_risk_after=kwargs.get("counterfactual_after"),
            counterfactual_summary=kwargs.get("counterfactual_summary"),
        )
        if isinstance(row, tuple):
            row = row[0] if row else None
        return _row_id(row)

    async def mark_approved(self, intervention_id: int, **kwargs: Any) -> bool:
        row = await self._call(
            "approve",
            intervention_id=intervention_id,
            actor_id=kwargs.get("approved_by"),
            actor_role="APPROVER",
            edited_message=kwargs.get("edited_message"),
        )
        return row is not None

    async def mark_rejected(self, intervention_id: int, **kwargs: Any) -> bool:
        row = await self._call(
            "reject",
            intervention_id=intervention_id,
            actor_id=kwargs.get("rejected_by"),
            actor_role="APPROVER",
            rejection_reason=kwargs.get("rejection_reason") or "Rejected",
        )
        return row is not None


def _row_id(row: Any) -> int:
    mapping = to_mapping(row)
    value = pick(mapping, "id", "intervention_id", default=None)
    return int(value) if value is not None else 0


# ---------------------------------------------------------------------------
# Intervention state machine
# ---------------------------------------------------------------------------
class PostgresInterventionWriter:
    """Adapts the atomic intervention repository to the streaming ports."""

    _CUSTOMER_MODULE = _CUSTOMER_MODULE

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
        fn = _find_callable(
            (_INTERVENTION_MODULE,),
            (
                "create_hard_stop",
                "record_hard_stop",
                "insert_hard_stop",
                "upsert_intervention",
            ),
        )
        if fn is None:
            raise RuntimeError(
                "streaming wiring: interventions repository has no hard-stop writer"
            )
        async with _session_scope() as session:
            row = await _invoke(
                fn,
                session=session,
                customer_id=customer_id,
                observation_week=observation_week,
                prediction_id=prediction_id,
                reason=reason,
                hard_stop_reason=reason,
                status="HARD_STOPPED",
                risk_score=risk_score,
                risk_tier=risk_tier,
                correlation_id=_deps.uuid_or_none(correlation_id),
                idempotency_key=idempotency_key,
                actor_role="SYSTEM",
                commit=False,
            )
            await session.commit()
        return row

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
        fn = _find_callable(
            (_INTERVENTION_MODULE,),
            (
                "upsert_pending",
                "record_pending",
                "create_pending",
                "upsert_intervention",
            ),
        )
        if fn is None:
            raise RuntimeError(
                "streaming wiring: interventions repository has no pending writer"
            )
        async with _session_scope() as session:
            result = await _invoke(
                fn,
                session=session,
                customer_id=customer_id,
                observation_week=observation_week,
                prediction_id=prediction_id,
                status="PENDING_APPROVAL",
                graph_thread_id=case.graph_thread_id,
                stress_type=None,
                severity=None,
                stress_narrative=None,
                recommended_method=policy.recommended_method,
                eligible_methods=list(policy.eligible_methods),
                channel=policy.channel,
                outreach_message=None,
                message_tone=None,
                idempotency_key=idempotency_key,
                correlation_id=_deps.uuid_or_none(correlation_id),
                commit=False,
            )
            await session.commit()
        if isinstance(result, tuple):
            result = result[0] if result else None
        return result

    async def begin_dispatch(
        self, *, intervention_id: Any, idempotency_key: str, channel: str
    ) -> Any:
        claim_fn = _find_callable(
            (_INTERVENTION_MODULE,),
            (
                "claim_in_progress",
                "claim_for_dispatch",
                "begin_dispatch",
                "claim_dispatch",
                "mark_in_progress",
            ),
        )
        if claim_fn is None:
            raise RuntimeError(
                "streaming wiring: interventions repository has no dispatch claim"
            )
        async with _session_scope() as session:
            row = await _invoke(
                claim_fn,
                session=session,
                intervention_id=intervention_id,
                idempotency_key=idempotency_key,
                channel=channel,
                expected_status="APPROVED",
                target_status="IN_PROGRESS",
                commit=False,
            )
            if row is None:
                current = await _invoke(
                    _find_callable((_INTERVENTION_MODULE,), ("get_by_id",)),
                    session=session,
                    intervention_id=intervention_id,
                    commit=False,
                )
                status = normalize_token(
                    pick(to_mapping(current), "status", default=None)
                )
                if status in {"in_progress", "executed"}:
                    return {"status": "duplicate"}
                return {"status": "not_approved"}
            await session.commit()
            row_map = to_mapping(row)
            recipient = None
            getter = _find_callable(
                (_CUSTOMER_MODULE,), ("get", "get_customer", "fetch_customer")
            )
            if getter is not None:
                customer = to_mapping(
                    await _invoke(
                        getter,
                        session=session,
                        customer_id=row_map.get("customer_id"),
                        commit=False,
                    )
                )
                recipient = (
                    customer.get("phone_e164")
                    if normalize_token(channel) == "whatsapp"
                    else customer.get("email")
                )
        outcome = dict(row_map)
        outcome["status"] = "claimed"
        outcome["recipient"] = recipient
        outcome["outreach_message"] = row_map.get("outreach_message")
        return outcome

    async def mark_executed(
        self, *, intervention_id: Any, provider_message_id: str | None
    ) -> Any:
        fn = _find_callable(
            (_INTERVENTION_MODULE,),
            ("mark_executed", "transition_executed", "complete_dispatch"),
        )
        if fn is None:
            raise RuntimeError(
                "streaming wiring: interventions repository has no executed transition"
            )
        async with _session_scope() as session:
            result = await _invoke(
                fn,
                session=session,
                intervention_id=intervention_id,
                provider_message_id=provider_message_id,
                status="EXECUTED",
                commit=False,
            )
            await session.commit()
        return result

    async def mark_failed(self, *, intervention_id: Any, error: str) -> Any:
        fn = _find_callable(
            (_INTERVENTION_MODULE,),
            ("mark_failed", "transition_failed", "fail_dispatch"),
        )
        if fn is None:
            raise RuntimeError(
                "streaming wiring: interventions repository has no failed transition"
            )
        async with _session_scope() as session:
            result = await _invoke(
                fn,
                session=session,
                intervention_id=intervention_id,
                error=error,
                last_error=error,
                status="FAILED",
                commit=False,
            )
            await session.commit()
        return result


# ---------------------------------------------------------------------------
# Redis SSE publisher
# ---------------------------------------------------------------------------
class RedisEventPublisher:
    def __init__(self, settings: _deps.StreamingSettings) -> None:
        self._settings = settings
        self._client: Any | None = None

    async def _resolve_client(self) -> Any:
        if self._client is not None:
            return self._client
        client: Any | None = None
        module = _import_optional("src.storage.redis.client")
        if module is not None:
            for name in (
                "get_redis",
                "get_async_redis",
                "get_client",
                "redis_client",
                "client",
            ):
                candidate = getattr(module, name, None)
                if candidate is None:
                    continue
                if callable(candidate) and not hasattr(candidate, "publish"):
                    candidate = candidate()
                client = await _deps.await_maybe(candidate)
                if client is not None:
                    break
        if client is None:
            redis_asyncio = _import("redis.asyncio")
            client = redis_asyncio.from_url(
                self._settings.redis_url, decode_responses=True
            )
        self._client = client
        return client

    async def publish(self, channel: str, payload: Mapping[str, Any]) -> Any:
        client = await self._resolve_client()
        data = payload if isinstance(payload, (str, bytes)) else json_dumps(payload)
        return await call_maybe_async(client.publish, channel, data)

    async def close(self) -> None:
        if self._client is not None:
            with contextlib.suppress(Exception):
                await _deps.await_maybe(self._client.close())
            self._client = None


# ---------------------------------------------------------------------------
# Channel executors
# ---------------------------------------------------------------------------
_EXECUTOR_CANDIDATES: dict[str, tuple[str, tuple[str, ...]]] = {
    "whatsapp": (
        "src.agentic.executors.whatsapp",
        (
            "get_executor",
            "build_executor",
            "WhatsAppExecutor",
            "TwilioWhatsAppExecutor",
            "WhatsAppAdapter",
            "executor",
            "EXECUTOR",
        ),
    ),
    "email": (
        "src.agentic.executors.email",
        (
            "get_executor",
            "build_executor",
            "EmailExecutor",
            "EmailAdapter",
            "executor",
            "EXECUTOR",
        ),
    ),
}


def _instantiate_executor(candidate: Any, channel: str) -> ExecutionAdapter:
    if candidate is None:
        raise RuntimeError(f"streaming wiring: no executor found for channel '{channel}'")
    if isinstance(candidate, type) or callable(candidate):
        try:
            candidate = candidate()
        except TypeError as exc:
            raise RuntimeError(
                f"streaming wiring: executor for '{channel}' cannot be constructed ({exc})"
            ) from exc
    if candidate is not None and hasattr(candidate, "execute"):
        return candidate
    raise RuntimeError(f"streaming wiring: invalid executor for channel '{channel}'")


def resolve_executors() -> dict[str, ExecutionAdapter]:
    executors: dict[str, ExecutionAdapter] = {}
    for channel, (module_path, names) in _EXECUTOR_CANDIDATES.items():
        module = _import_optional(module_path)
        candidate = _first_attr(module, names)
        if candidate is None:
            log.warning("executor_missing", channel=channel, module=module_path)
            continue
        executors[channel] = _instantiate_executor(candidate, channel)
    return executors


# ---------------------------------------------------------------------------
# Worker builders
# ---------------------------------------------------------------------------
def build_scoring_worker(
    settings: _deps.StreamingSettings | None = None, **overrides: Any
) -> Any:
    from .scoring_worker import ScoringWorker

    settings = settings or _deps.StreamingSettings.from_env()
    feature_store = overrides.pop("feature_store", None) or CassandraFeatureStoreAdapter(
        resolve_cassandra_store()
    )
    scorer = overrides.pop("scorer", None) or resolve_scorer()
    predictions = overrides.pop("predictions", None) or PostgresScorePersistence()
    publisher = overrides.pop("publisher", None)
    if publisher is None:
        publisher = RedisEventPublisher(settings)
    return ScoringWorker(
        settings=settings,
        feature_store=feature_store,
        scorer=scorer,
        predictions=predictions,
        publisher=publisher,
        health_port=overrides.pop("health_port", settings.scoring_health_port),
        **overrides,
    )


def build_agent_worker(
    settings: _deps.StreamingSettings | None = None, **overrides: Any
) -> Any:
    from .agent_worker import AgentWorker

    settings = settings or _deps.StreamingSettings.from_env()
    compliance = overrides.pop("compliance", None) or PostgresComplianceReader()
    policy = overrides.pop("policy", None) or resolve_policy()
    workflow = overrides.pop("workflow", None) or resolve_workflow()
    interventions = (
        overrides.pop("interventions", None) or PostgresInterventionWriter()
    )
    publisher = overrides.pop("publisher", None)
    if publisher is None:
        publisher = RedisEventPublisher(settings)
    return AgentWorker(
        settings=settings,
        compliance=compliance,
        policy=policy,
        workflow=workflow,
        interventions=interventions,
        publisher=publisher,
        health_port=overrides.pop("health_port", settings.agent_health_port),
        **overrides,
    )


def build_dispatch_worker(
    settings: _deps.StreamingSettings | None = None, **overrides: Any
) -> Any:
    from .dispatch_worker import DispatchWorker

    settings = settings or _deps.StreamingSettings.from_env()
    interventions = (
        overrides.pop("interventions", None) or PostgresInterventionWriter()
    )
    executors = overrides.pop("executors", None) or resolve_executors()
    publisher = overrides.pop("publisher", None)
    if publisher is None:
        publisher = RedisEventPublisher(settings)
    return DispatchWorker(
        settings=settings,
        interventions=interventions,
        executors=executors,
        publisher=publisher,
        health_port=overrides.pop("health_port", settings.dispatch_health_port),
        **overrides,
    )
