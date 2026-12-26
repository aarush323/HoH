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

import uuid
from typing import Any, Awaitable, Callable, Mapping, Sequence

from ..core.config import get_settings
from ..core.logging import get_logger
from ..core.utils import call_maybe_async, to_mapping, uuid_or_none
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


def _load_users_repo() -> Any:
    from src.storage.postgres.repos import users

    return users


def _load_customers_repo() -> Any:
    from src.storage.postgres.repos import customers

    return customers


def _load_predictions_repo() -> Any:
    from src.storage.postgres.repos import predictions

    return predictions


def _load_interventions_repo() -> Any:
    from src.storage.postgres.repos import interventions

    return interventions


def _load_voice_repo() -> Any:
    from src.storage.postgres.repos import voice

    return voice


def _load_dashboard_repo() -> Any:
    from src.storage.postgres.repos import dashboard

    return dashboard


def _row(value: Any) -> dict[str, Any] | None:
    data = to_mapping(value)
    return data or None


class _PostgresAdapter:
    """Shared async unit-of-work plumbing for the Postgres repos."""

    repo_loader: Callable[[], Any]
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
        except Exception as exc:  # noqa: BLE001 - engine/config failure maps to 503
            _log.warning("async_engine_unavailable", repo=self.label, error=repr(exc))
            raise ServiceUnavailable(
                "Postgres async engine is not available", detail={"error": repr(exc)}
            ) from exc

    def _repo(self) -> Any:
        try:
            return self.repo_loader()
        except ImportError as exc:
            raise ServiceUnavailable(
                f"{self.label} is not available", detail={"error": repr(exc)}
            ) from exc

    def _fail(self, exc: Exception) -> ServiceUnavailable:
        _log.warning("repo_operation_failed", repo=self.label, error=repr(exc))
        return ServiceUnavailable(
            f"{self.label} operation failed",
            detail={"repo": self.label, "error": repr(exc)},
        )

    # -- execution ---------------------------------------------------------
    async def _run(
        self,
        operation: Callable[[Any], Awaitable[Any]],
        *,
        write: bool = False,
        commit_if: Callable[[Any], bool] | None = None,
    ) -> Any:
        """Execute ``operation(session)`` inside one async transaction scope."""
        from src.storage.postgres.engine import async_session_scope

        factory = self._async_factory()
        async with async_session_scope(factory) as session:
            result = await operation(session)
            if write and (commit_if is None or commit_if(result)):
                await session.commit()
            return result


# ---------------------------------------------------------------------------
# Users
# ---------------------------------------------------------------------------


class UsersAdapter(_PostgresAdapter):
    repo_loader = staticmethod(_load_users_repo)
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
    repo_loader = staticmethod(_load_customers_repo)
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
    repo_loader = staticmethod(_load_predictions_repo)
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
    repo_loader = staticmethod(_load_interventions_repo)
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
        repo = self._repo()
        try:
            result = await self._run(lambda s: repo.status_counts(s))
        except ServiceUnavailable:
            raise
        except Exception as exc:  # noqa: BLE001
            raise self._fail(exc) from exc
        return {str(key): int(value) for key, value in (to_mapping(result) or {}).items()}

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
                    correlation_id=uuid_or_none(correlation_id),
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
    repo_loader = staticmethod(_load_interventions_repo)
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

        async def _page(session: Any) -> tuple[list[Any], int]:
            rows = await repo.audit_list(
                session,
                entity_type=entity_type,
                entity_id=entity_id,
                limit=limit,
                offset=offset,
            )
            total = await repo.audit_count(
                session,
                entity_type=entity_type,
                entity_id=entity_id,
            )
            return list(rows or []), int(total)

        try:
            rows, total = await self._run(_page)
        except ServiceUnavailable:
            raise
        except Exception as exc:  # noqa: BLE001
            raise self._fail(exc) from exc
        items = [dict(row) for row in rows]
        return {"items": items, "total": total}


# ---------------------------------------------------------------------------
# Voice sessions
# ---------------------------------------------------------------------------


class VoiceAdapter(_PostgresAdapter):
    repo_loader = staticmethod(_load_voice_repo)
    interventions_loader = staticmethod(_load_interventions_repo)
    label = "voice sessions repository"

    def _interventions_repo(self) -> Any:
        try:
            return self.interventions_loader()
        except ImportError as exc:
            raise ServiceUnavailable(
                "interventions repository is not available", detail={"error": repr(exc)}
            ) from exc

    async def start_session(
        self,
        *,
        intervention_id: int,
        max_turns: int | None = None,
        actor_id: Any = None,
        actor_role: str | None = None,
        correlation_id: Any = None,
        session_id: Any = None,
    ) -> dict[str, Any]:
        """Atomically validate + claim the intervention and insert the session."""
        try:
            identifier = int(intervention_id)
        except (TypeError, ValueError) as exc:
            raise ServiceUnavailable(
                "Invalid intervention id", detail={"error": repr(exc)}
            ) from exc

        interventions = self._interventions_repo()
        voice = self._repo()

        async def _start(session: Any) -> dict[str, Any]:
            intervention = await interventions.get_by_id(session, identifier)
            if intervention is None:
                return {"outcome": "not_found"}
            current_status = str(intervention.get("status") or "")
            if current_status != "APPROVED":
                return {"outcome": "conflict", "current_status": current_status}
            claimed = await interventions.transition(
                session,
                identifier,
                allowed=("APPROVED",),
                target_status="IN_PROGRESS",
                actor_id=as_uuid(actor_id),
                actor_role=actor_role,
                correlation_id=uuid_or_none(correlation_id),
                commit=False,
            )
            if claimed is None:
                return {"outcome": "race"}
            customer_id = claimed.get("customer_id") or intervention.get("customer_id")
            row = await voice.create_session(
                session,
                str(customer_id or ""),
                identifier,
                session_id=as_uuid(session_id),
                max_turns=int(max_turns or 6),
                commit=False,
            )
            row_map = _row(row)
            if not row_map:
                raise RuntimeError("Voice session insert returned no row")
            return {"outcome": "started", "session": row_map, "intervention": dict(claimed)}

        try:
            return await self._run(
                _start,
                write=True,
                commit_if=lambda result: result.get("outcome") == "started",
            )
        except ServiceUnavailable:
            raise
        except Exception as exc:  # noqa: BLE001
            raise self._fail(exc) from exc

    async def get(self, session_id: Any) -> dict[str, Any] | None:
        identifier: Any = as_uuid(session_id) or str(session_id)
        repo = self._repo()
        try:
            return _row(await self._run(lambda s: repo.get(s, identifier)))
        except ServiceUnavailable:
            raise
        except Exception as exc:  # noqa: BLE001
            raise self._fail(exc) from exc

    async def finish_session(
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
        actor_id: Any = None,
        actor_role: str | None = None,
        correlation_id: Any = None,
    ) -> dict[str, Any] | None:
        """Atomically close the voice session and settle its intervention."""
        identifier: Any = as_uuid(session_id) or str(session_id)
        voice = self._repo()
        interventions = self._interventions_repo()

        async def _finish(session: Any) -> dict[str, Any] | None:
            row = await voice.end_session(
                session,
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
            )
            row_map = _row(row)
            if not row_map:
                return None
            intervention_id = row_map.get("intervention_id")
            intervention_status = None
            if intervention_id is not None:
                settled = await interventions.transition(
                    session,
                    int(intervention_id),
                    allowed=("IN_PROGRESS",),
                    target_status="EXECUTED",
                    actor_id=as_uuid(actor_id),
                    actor_role=actor_role,
                    correlation_id=uuid_or_none(correlation_id),
                    commit=False,
                )
                if settled is not None:
                    settled_map = _row(settled) or {}
                    intervention_status = str(settled_map.get("status") or "EXECUTED")
            return {"session": row_map, "intervention_status": intervention_status}

        try:
            return await self._run(
                _finish,
                write=True,
                commit_if=lambda result: result is not None,
            )
        except ServiceUnavailable:
            raise
        except Exception as exc:  # noqa: BLE001
            raise self._fail(exc) from exc


# ---------------------------------------------------------------------------
# Dashboard
# ---------------------------------------------------------------------------


class DashboardAdapter(_PostgresAdapter):
    repo_loader = staticmethod(_load_dashboard_repo)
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
            zone = str(row.get("geography_zone") or "Unknown")
            count = row.get("count", 0)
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
        try:
            from src.ml.txn_intelligence import analyze_transactions
        except ImportError as exc:
            raise ServiceUnavailable(
                "Transaction intelligence module is not available",
                detail={"error": repr(exc)},
            ) from exc
        try:
            analysis = await call_maybe_async(analyze_transactions, transactions)
            return dict(analysis or {})
        except Exception as exc:  # noqa: BLE001 - pipeline failure maps to 503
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
        if self._factory is not None:
            try:
                workflow = self._factory()
            except Exception as exc:  # noqa: BLE001
                raise ServiceUnavailable(
                    "LangGraph workflow is not wired", detail={"error": repr(exc)}
                ) from exc
            if workflow is None:
                raise ServiceUnavailable("LangGraph workflow factory returned None")
            self._obj = workflow
            return workflow
        try:
            from ..agentic.graph import AgenticCaseWorkflow, WorkflowDeps
            from ..agentic.tools import AgenticToolkit

            self._obj = AgenticCaseWorkflow(
                deps=WorkflowDeps(toolkit=AgenticToolkit()),
                dsn=get_settings().postgres_dsn,
            )
        except Exception as exc:  # noqa: BLE001 - deps not wired in this process
            raise ServiceUnavailable(
                "LangGraph workflow is not wired in the API process",
                detail={"error": repr(exc), "hint": "inject app.state.graph"},
            ) from exc
        return self._obj

    async def resume_case(self, thread_id: str, decision: Mapping[str, Any]) -> Any:
        workflow = self._workflow()
        return await workflow.resume_case(str(thread_id), dict(decision))

    async def ready(self) -> dict[str, Any]:
        try:
            workflow = self._workflow()
        except ServiceUnavailable as exc:
            return {"ok": False, "detail": exc.message}
        try:
            await workflow.ensure_graph()
        except Exception as exc:  # noqa: BLE001 - readiness reports the failure
            return {"ok": False, "detail": f"{exc.__class__.__name__}: {exc}"}
        return {"ok": True, "detail": "workflow compiled"}

    async def aclose(self) -> None:
        workflow, self._obj = self._obj, None
        if workflow is None:
            return
        try:
            await workflow.aclose()
        except Exception as exc:  # noqa: BLE001 - shutdown is best effort
            _log.warning("graph_workflow_close_failed", error=repr(exc))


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
