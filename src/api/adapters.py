"""API-side adapters binding the HTTP layer to the storage tier.

The storage worker exposes *async* module-level functions that take a SQLAlchemy
``AsyncSession`` (``src.storage.postgres.repos.*``).  The API wants small
collaborator objects it can inject/override, so each adapter here:

* owns its own async session/transaction boundary,
* calls the canonical repo functions directly,
* converts ``RowMapping``/model results into plain dicts,
* maps infrastructure failures to ``503`` and "row not found" to ``None``.

Nothing here imports SQLAlchemy at module import time, so the gateway boots (and
the contract tests run) with no database.
"""

from __future__ import annotations

import importlib
import inspect
import uuid
from typing import Any, Awaitable, Callable, Mapping, Sequence

from ..core.config import get_settings
from ..core.logging import get_logger
from ..core.utils import to_mapping
from .errors import ServiceUnavailable

__all__ = [
    "AuditAdapter",
    "CustomersAdapter",
    "DashboardAdapter",
    "GraphAdapter",
    "InterventionsAdapter",
    "PredictionsAdapter",
    "TxnIntelligenceAdapter",
    "UsersAdapter",
    "VoiceAdapter",
    "as_uuid",
    "build_default",
]

_log = get_logger("src.api.adapters")


def as_uuid(value: Any) -> uuid.UUID | None:
    """Coerce a JWT ``sub`` / header value into a UUID for FK columns."""

    if value is None or value == "":
        return None
    if isinstance(value, uuid.UUID):
        return value
    try:
        return uuid.UUID(str(value))
    except (ValueError, AttributeError, TypeError):
        return None


def _import(module_path: str) -> Any:
    try:
        return importlib.import_module(module_path)
    except Exception as exc:  # noqa: BLE001 - driver/deps missing in dev
        raise ServiceUnavailable(
            "Storage module is not available",
            detail={"module": module_path, "error": repr(exc)},
        ) from exc


def _row(value: Any) -> dict[str, Any] | None:
    data = to_mapping(value)
    return data or None


class _PostgresAdapter:
    """Shared async unit-of-work plumbing for the Postgres repos."""

    module_path: str = ""
    label: str = "repository"

    def __init__(self, session_factory: Callable[[], Any] | None = None) -> None:
        self._session_factory = session_factory

    # -- factories ---------------------------------------------------------
    def _async_factory(self) -> Callable[[], Any]:
        if self._session_factory is not None:
            return self._session_factory
        try:
            from src.storage.postgres.engine import get_async_session_factory

            return get_async_session_factory()
        except Exception as exc:  # noqa: BLE001
            raise ServiceUnavailable(
                "Postgres async engine is not available", detail={"error": repr(exc)}
            ) from exc

    def _repo(self) -> Any:
        return _import(self.module_path)

    def _fail(self, exc: Exception) -> ServiceUnavailable:
        _log.warning("repo_operation_failed", repo=self.label, error=repr(exc))
        return ServiceUnavailable(
            f"{self.label} operation failed",
            detail={"repo": self.label, "error": repr(exc)},
        )

    # -- execution ---------------------------------------------------------
    async def _run(
        self, operation: Callable[[Any], Awaitable[Any]], *, write: bool = False
    ) -> Any:
        """Execute ``operation(session)`` inside one async transaction scope."""

        factory = self._async_factory()
        async with factory() as session:
            result = await operation(session)
            if write:
                await session.commit()
            return result


# ---------------------------------------------------------------------------
# Users
# ---------------------------------------------------------------------------


class UsersAdapter(_PostgresAdapter):
    module_path = "src.storage.postgres.repos.users"
    label = "users repository"

    async def get_by_email(self, email: str) -> dict[str, Any] | None:
        repo = self._repo()
        try:
            return _row(await self._run(lambda s: repo.get_by_email(s, email)))
        except ServiceUnavailable:
            raise
        except Exception as exc:  # noqa: BLE001
            raise self._fail(exc) from exc

    async def get_by_id(self, user_id: Any) -> dict[str, Any] | None:
        identifier = as_uuid(user_id) or user_id
        repo = self._repo()
        try:
            return _row(await self._run(lambda s: repo.get_by_id(s, identifier)))
        except ServiceUnavailable:
            raise
        except Exception as exc:  # noqa: BLE001
            raise self._fail(exc) from exc

    async def authenticate(self, email: str, password: str) -> dict[str, Any] | None:
        """Delegate credential verification to the canonical repo function."""

        repo = self._repo()
        try:
            return _row(await self._run(lambda s: repo.authenticate(s, email, password)))
        except ServiceUnavailable:
            raise
        except Exception as exc:  # noqa: BLE001
            raise self._fail(exc) from exc


# ---------------------------------------------------------------------------
# Customers / predictions
# ---------------------------------------------------------------------------


class CustomersAdapter(_PostgresAdapter):
    module_path = "src.storage.postgres.repos.customers"
    label = "customers repository"

    async def get(self, customer_id: str) -> dict[str, Any] | None:
        repo = self._repo()
        try:
            return _row(await self._run(lambda s: repo.get(s, str(customer_id))))
        except ServiceUnavailable:
            raise
        except Exception as exc:  # noqa: BLE001
            raise self._fail(exc) from exc

    async def list_watchlist(
        self,
        *,
        tier: str | None = None,
        shock_type: str | None = None,
        geography: str | None = None,
        q: str | None = None,
        order_by: str = "risk_score",
        direction: str = "desc",
        limit: int = 50,
        offset: int = 0,
    ) -> dict[str, Any]:
        repo = self._repo()
        try:
            result = await self._run(
                lambda s: repo.list_watchlist(
                    s,
                    tier=tier,
                    shock_type=shock_type,
                    geography=geography,
                    q=q,
                    order_by=order_by,
                    direction=direction,
                    limit=limit,
                    offset=offset,
                )
            )
        except ServiceUnavailable:
            raise
        except Exception as exc:  # noqa: BLE001
            raise self._fail(exc) from exc
        data = dict(result or {})
        return {
            "items": [dict(item) for item in data.get("items", [])],
            "total": int(data.get("total") or 0),
        }

    async def get_compliance_flags(self, customer_id: str) -> dict[str, bool]:
        repo = self._repo()
        try:
            result = await self._run(lambda s: repo.get_compliance_flags(s, str(customer_id)))
        except ServiceUnavailable:
            raise
        except Exception as exc:  # noqa: BLE001
            raise self._fail(exc) from exc
        return dict(result or {})


class PredictionsAdapter(_PostgresAdapter):
    module_path = "src.storage.postgres.repos.predictions"
    label = "predictions repository"

    async def latest(
        self, customer_id: str, model_version: str | None = None
    ) -> dict[str, Any] | None:
        repo = self._repo()
        try:
            return _row(
                await self._run(lambda s: repo.latest(s, str(customer_id), model_version))
            )
        except ServiceUnavailable:
            raise
        except Exception as exc:  # noqa: BLE001
            raise self._fail(exc) from exc

    async def history(self, customer_id: str, limit: int = 12) -> list[dict[str, Any]]:
        repo = self._repo()
        try:
            rows = await self._run(lambda s: repo.history(s, str(customer_id), limit=limit))
        except ServiceUnavailable:
            raise
        except Exception as exc:  # noqa: BLE001
            raise self._fail(exc) from exc
        return [dict(row) for row in rows or []]


# ---------------------------------------------------------------------------
# Interventions / audit
# ---------------------------------------------------------------------------


_INTERVENTION_UPDATE_COLUMNS = frozenset(
    {
        "stress_type",
        "severity",
        "stress_narrative",
        "recommended_method",
        "eligible_methods",
        "channel",
        "outreach_message",
        "message_tone",
        "counterfactual_risk_before",
        "counterfactual_risk_after",
        "counterfactual_summary",
        "hard_stop_reason",
        "provider_message_id",
        "last_error",
    }
)


class InterventionsAdapter(_PostgresAdapter):
    module_path = "src.storage.postgres.repos.interventions"
    label = "interventions repository"

    async def get(self, intervention_id: int) -> dict[str, Any] | None:
        try:
            identifier = int(intervention_id)
        except (TypeError, ValueError) as exc:
            raise ServiceUnavailable("Invalid intervention id", detail={"error": repr(exc)}) from exc
        repo = self._repo()
        try:
            return _row(await self._run(lambda s: repo.get_by_id(s, identifier)))
        except ServiceUnavailable:
            raise
        except Exception as exc:  # noqa: BLE001
            raise self._fail(exc) from exc

    async def list_interventions(
        self,
        *,
        status: str | None = None,
        customer_id: str | None = None,
        limit: int = 50,
        offset: int = 0,
    ) -> dict[str, Any]:
        repo = self._repo()
        try:
            result = await self._run(
                lambda s: repo.list_interventions(
                    s, status=status, customer_id=customer_id, limit=limit, offset=offset
                )
            )
        except ServiceUnavailable:
            raise
        except Exception as exc:  # noqa: BLE001
            raise self._fail(exc) from exc
        data = dict(result or {})
        return {
            "items": [dict(item) for item in data.get("items", [])],
            "total": int(data.get("total") or 0),
            "summary": {str(k): int(v) for k, v in (data.get("summary") or {}).items()},
        }

    async def status_counts(self) -> dict[str, int]:
        result = await self.list_interventions(limit=1, offset=0)
        return dict(result.get("summary") or {})

    async def transition(
        self,
        intervention_id: int,
        *,
        allowed: Sequence[str],
        target_status: str,
        actor_id: Any = None,
        actor_role: str | None = None,
        correlation_id: Any = None,
        updates: Mapping[str, Any] | None = None,
        rejection_reason: str | None = None,
        last_error: str | None = None,
    ) -> dict[str, Any] | None:
        """Atomic conditional transition (``None`` == lost race)."""

        try:
            identifier = int(intervention_id)
        except (TypeError, ValueError) as exc:
            raise ServiceUnavailable("Invalid intervention id", detail={"error": repr(exc)}) from exc

        allowed_tuple = tuple(allowed)
        target = str(target_status or "")
        if not allowed_tuple or not target:
            raise ServiceUnavailable(
                "Transition requires allowed-from statuses and a target status",
                detail={"allowed": list(allowed_tuple), "target": target},
            )

        merged = dict(updates or {})
        merged.pop("status", None)
        merged.pop("id", None)
        rejection = merged.pop("rejection_reason", rejection_reason)
        failure = merged.pop("last_error", last_error)
        merged = {
            key: value
            for key, value in merged.items()
            if key in _INTERVENTION_UPDATE_COLUMNS
            and (value is not None or key == "last_error")
        }

        repo = self._repo()
        try:
            result = await self._run(
                lambda s: repo.transition(
                    s,
                    identifier,
                    allowed=allowed_tuple,
                    target_status=target,
                    actor_id=as_uuid(actor_id),
                    actor_role=actor_role,
                    correlation_id=as_uuid(correlation_id),
                    extra_updates=merged or None,
                    rejection_reason=rejection,
                    last_error=failure,
                    commit=False,
                ),
                write=True,
            )
        except ServiceUnavailable:
            raise
        except Exception as exc:  # noqa: BLE001
            raise self._fail(exc) from exc
        return _row(result) if result is not None else None


class AuditAdapter(_PostgresAdapter):
    module_path = "src.storage.postgres.repos.interventions"
    label = "audit repository"

    async def list_audit(
        self,
        *,
        entity_type: str | None = None,
        entity_id: str | None = None,
        limit: int = 50,
        offset: int = 0,
    ) -> dict[str, Any]:
        repo = self._repo()
        try:
            rows = await self._run(
                lambda s: repo.audit_list(
                    s,
                    entity_type=entity_type,
                    entity_id=entity_id,
                    limit=limit,
                    offset=offset,
                )
            )
            total = await self._count(entity_type, entity_id)
        except ServiceUnavailable:
            raise
        except Exception as exc:  # noqa: BLE001
            raise self._fail(exc) from exc
        items = [dict(row) for row in rows or []]
        return {
            "items": items,
            "total": int(total) if total is not None else offset + len(items),
        }

    async def _count(
        self, entity_type: str | None, entity_id: str | None
    ) -> int | None:
        async def _query(session: Any) -> int:
            from sqlalchemy import func, select

            from src.storage.postgres.tables import audit_events

            stmt = select(func.count()).select_from(audit_events)
            if entity_type:
                stmt = stmt.where(audit_events.c.entity_type == str(entity_type))
            if entity_id:
                stmt = stmt.where(audit_events.c.entity_id == str(entity_id))
            result = await session.execute(stmt)
            return int(result.scalar_one())

        try:
            return int(await self._run(_query))
        except Exception:  # noqa: BLE001 - total is advisory
            return None


# ---------------------------------------------------------------------------
# Voice sessions
# ---------------------------------------------------------------------------


class VoiceAdapter(_PostgresAdapter):
    module_path = "src.storage.postgres.repos.voice"
    label = "voice sessions repository"

    async def create_session(
        self,
        *,
        customer_id: str | None = None,
        intervention_id: int | None = None,
        max_turns: int | None = None,
        session_id: Any = None,
    ) -> dict[str, Any]:
        repo = self._repo()
        try:
            row = await self._run(
                lambda s: repo.create_session(
                    s,
                    str(customer_id or ""),
                    int(intervention_id) if intervention_id is not None else None,
                    session_id=as_uuid(session_id),
                    max_turns=int(max_turns or 6),
                    commit=False,
                ),
                write=True,
            )
        except ServiceUnavailable:
            raise
        except Exception as exc:  # noqa: BLE001
            raise self._fail(exc) from exc
        data = _row(row)
        if not data:
            raise ServiceUnavailable("Voice session insert returned no row")
        return data

    async def get(self, session_id: Any) -> dict[str, Any] | None:
        identifier: Any = as_uuid(session_id) or str(session_id)
        repo = self._repo()
        try:
            return _row(await self._run(lambda s: repo.get(s, identifier)))
        except ServiceUnavailable:
            raise
        except Exception as exc:  # noqa: BLE001
            raise self._fail(exc) from exc

    async def end_session(
        self,
        session_id: Any,
        *,
        status: str = "COMPLETED",
        outcome: str | None = None,
        escalate: bool | None = None,
        turns_taken: int | None = None,
        duration_sec: float | None = None,
        avg_asr_ms: float | None = None,
        avg_llm_ms: float | None = None,
        avg_tts_ms: float | None = None,
        transcript: Any = None,
    ) -> dict[str, Any] | None:
        identifier: Any = as_uuid(session_id) or str(session_id)
        repo = self._repo()
        try:
            row = await self._run(
                lambda s: repo.end_session(
                    s,
                    identifier,
                    status=status or "COMPLETED",
                    outcome=outcome,
                    escalate=escalate,
                    turns_taken=turns_taken,
                    duration_sec=duration_sec,
                    avg_asr_ms=avg_asr_ms,
                    avg_llm_ms=avg_llm_ms,
                    avg_tts_ms=avg_tts_ms,
                    transcript=transcript,
                    commit=False,
                ),
                write=True,
            )
        except ServiceUnavailable:
            raise
        except Exception as exc:  # noqa: BLE001
            raise self._fail(exc) from exc
        return _row(row)


# ---------------------------------------------------------------------------
# Dashboard
# ---------------------------------------------------------------------------


class DashboardAdapter(_PostgresAdapter):
    module_path = "src.storage.postgres.repos.dashboard"
    label = "dashboard repository"

    async def stats(self) -> dict[str, Any]:
        repo = self._repo()
        try:
            result = await self._run(lambda s: repo.full_snapshot(s))
        except ServiceUnavailable:
            raise
        except Exception as exc:  # noqa: BLE001
            raise self._fail(exc) from exc
        return {str(k): v for k, v in dict(result or {}).items()}

    async def shocks(self) -> dict[str, Any]:
        repo = self._repo()
        try:
            rows = [
                dict(row)
                for row in await self._run(lambda s: repo.shock_breakdown(s)) or []
            ]
        except ServiceUnavailable:
            raise
        except Exception as exc:  # noqa: BLE001
            raise self._fail(exc) from exc

        by_zone: dict[str, int] = {}
        for row in rows:
            zone = str(row.get("geography_zone") or row.get("zone") or "Unknown")
            count = row.get("customers") or row.get("count") or row.get("total") or 0
            try:
                by_zone[zone] = by_zone.get(zone, 0) + int(count)
            except (TypeError, ValueError):
                continue
        return {
            "shocks": rows,
            "by_geography": [
                {"geography_zone": zone, "customers": count}
                for zone, count in sorted(by_zone.items(), key=lambda item: -item[1])
            ],
            "total_shocked_customers": sum(by_zone.values()) if by_zone else None,
        }

    async def trends(self, weeks: int = 12) -> dict[str, Any]:
        repo = self._repo()
        try:
            rows = [
                dict(row)
                for row in await self._run(lambda s: repo.risk_trend(s, weeks=weeks)) or []
            ]
        except ServiceUnavailable:
            raise
        except Exception as exc:  # noqa: BLE001
            raise self._fail(exc) from exc
        return {"trend": rows, "weeks": weeks}


# ---------------------------------------------------------------------------
# Non-Postgres collaborators
# ---------------------------------------------------------------------------


class TxnIntelligenceAdapter:
    """Bind the synchronous transaction-intelligence pipeline behind an async seam."""

    async def analyze_transactions(self, transactions: list[dict[str, Any]]) -> dict[str, Any]:
        module = _import("src.ml.txn_intelligence")
        try:
            return dict(module.analyze_transactions(transactions) or {})
        except ServiceUnavailable:
            raise
        except Exception as exc:  # noqa: BLE001
            raise ServiceUnavailable(
                "Transaction analysis failed", detail={"error": repr(exc)}
            ) from exc


class GraphAdapter:
    """Resume LangGraph checkpoints through ``AgenticCaseWorkflow``.

    The agent worker owns graph execution; the API only re-enters an existing
    checkpoint after an atomic Postgres decision.  Because the API and the agent
    worker run in different processes, we build the graph facade with the
    Postgres checkpointer (LLD §6.3) so ``Command(resume=...)`` targets the
    persisted thread.
    """

    def __init__(self, workflow: Any = None, factory: Callable[[], Any] | None = None) -> None:
        self._obj = workflow
        self._factory = factory

    def _workflow(self) -> Any:
        if self._obj is not None:
            return self._obj
        module = _import("src.agentic.graph")
        if self._factory is not None:
            try:
                self._obj = self._factory()
            except Exception as exc:  # noqa: BLE001
                raise ServiceUnavailable(
                    "LangGraph workflow is not wired", detail={"error": repr(exc)}
                ) from exc
            return self._obj

        cls = getattr(module, "AgenticCaseWorkflow", None)
        if cls is None:
            raise ServiceUnavailable("src.agentic.graph.AgenticCaseWorkflow is missing")
        try:
            deps_cls = getattr(module, "WorkflowDeps", None)
            toolkit_cls = getattr(_import("src.agentic.tools"), "AgenticToolkit", None)
            kwargs: dict[str, Any] = {}
            if deps_cls is not None and toolkit_cls is not None:
                kwargs["deps"] = deps_cls(toolkit=toolkit_cls())
            kwargs["dsn"] = get_settings().postgres_dsn
            self._obj = cls(**kwargs)
        except Exception as exc:  # noqa: BLE001 - deps not wired in this process
            raise ServiceUnavailable(
                "LangGraph workflow is not wired in the API process",
                detail={"error": repr(exc), "hint": "inject app.state.graph"},
            ) from exc
        return self._obj

    async def ainvoke(self, payload: Any, config: Mapping[str, Any] | None = None) -> Any:
        thread_id = str(((config or {}).get("configurable") or {}).get("thread_id") or "")
        decision = getattr(payload, "resume", None)
        if decision is None and isinstance(payload, Mapping):
            decision = payload.get("resume")
        workflow = self._workflow()
        resume = getattr(workflow, "resume_case", None)
        if callable(resume):
            return await resume(thread_id, dict(decision or {}))
        graph = getattr(workflow, "graph", workflow)
        return await graph.ainvoke(payload, config=config)

    async def resume(self, thread_id: str, decision: Mapping[str, Any]) -> Any:
        resume = getattr(self._workflow(), "resume_case", None)
        if not callable(resume):
            raise ServiceUnavailable("Graph has no resume_case()")
        return await resume(thread_id, dict(decision))

    async def close(self) -> None:
        graph = getattr(self._obj, "graph", None)
        for candidate in (graph, self._obj):
            for name in ("aclose", "close"):
                closer = getattr(candidate, name, None)
                if callable(closer):
                    try:
                        result = closer()
                        if inspect.isawaitable(result):
                            await result
                    except Exception:  # noqa: BLE001
                        pass
                    return


# ---------------------------------------------------------------------------
# Registry
# ---------------------------------------------------------------------------

_ADAPTER_CLASSES: dict[str, type[_PostgresAdapter]] = {
    "users_repo": UsersAdapter,
    "customers_repo": CustomersAdapter,
    "predictions_repo": PredictionsAdapter,
    "interventions_repo": InterventionsAdapter,
    "voice_repo": VoiceAdapter,
    "dashboard_repo": DashboardAdapter,
    "audit_repo": AuditAdapter,
}


def build_default(name: str) -> Any | None:
    """Construct the default adapter for ``name`` (``None`` when not PG-backed)."""

    cls = _ADAPTER_CLASSES.get(name)
    return cls() if cls is not None else None
