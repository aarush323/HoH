"""Unified interventions state machine + audit trail (LLD §4.1, §4.2).

Every transition is an atomic conditional UPDATE:

    UPDATE interventions SET ... WHERE id = :id AND status = ANY(:allowed) RETURNING *

and every transition inserts an ``audit_events`` row in the SAME transaction.
The upsert guard on (customer_id, observation_week) ensures re-scoring never
resurrects APPROVED / IN_PROGRESS / EXECUTED / REJECTED cases.
"""

from __future__ import annotations

import json
import uuid
from datetime import date
from typing import Any

from sqlalchemy import event, func, select, text
from sqlalchemy.dialects.postgresql import insert as pg_insert
from sqlalchemy.ext.asyncio import AsyncSession
from sqlalchemy.orm import Session

from src.core.metrics import record_intervention_transition
from src.storage.postgres.tables import audit_events, interventions

PENDING_APPROVAL = "PENDING_APPROVAL"
APPROVED = "APPROVED"
IN_PROGRESS = "IN_PROGRESS"
EXECUTED = "EXECUTED"
FAILED = "FAILED"
REJECTED = "REJECTED"
HARD_STOPPED = "HARD_STOPPED"

# Legal transitions (LLD §4.2)
_TRANSITIONS: dict[str, tuple[str, ...]] = {
    APPROVED: (PENDING_APPROVAL, FAILED),          # approve / retry
    REJECTED: (PENDING_APPROVAL,),
    IN_PROGRESS: (APPROVED,),                       # dispatch worker or voice start claims it
    EXECUTED: (IN_PROGRESS,),                       # only when adapter returned executed=True
    FAILED: (IN_PROGRESS,),                         # provider error / WS crash
}


# ------------------------------------------------------- transition metrics
# Metrics are emitted from SQLAlchemy's after_commit event so repository
# writes owned by outer transaction boundaries are counted exactly once and
# rolled-back writes are never counted.
_PENDING_METRICS_KEY = "interventions.pending_transition_metrics"


def _queue_transition_metric(session: Any, row: Any) -> None:
    if row is None:
        return
    session.info.setdefault(_PENDING_METRICS_KEY, []).append(
        (str(row["status"]), str(row.get("channel") or "none").lower())
    )


def _flush_transition_metrics(session: Session) -> None:
    for status, channel in session.info.pop(_PENDING_METRICS_KEY, ()):
        record_intervention_transition(status=status, channel=channel)


def _discard_transition_metrics(session: Session) -> None:
    session.info.pop(_PENDING_METRICS_KEY, None)


if not event.contains(Session, "after_commit", _flush_transition_metrics):
    event.listen(Session, "after_commit", _flush_transition_metrics)
if not event.contains(Session, "after_rollback", _discard_transition_metrics):
    event.listen(Session, "after_rollback", _discard_transition_metrics)


# ---------------------------------------------------------------- creation


async def upsert_pending(
    session: AsyncSession,
    customer_id: str,
    observation_week: date,
    *,
    prediction_id: int | None = None,
    graph_thread_id: str | None = None,
    stress_type: str | None = None,
    severity: str | None = None,
    stress_narrative: str | None = None,
    recommended_method: str | None = None,
    eligible_methods: list | None = None,
    channel: str | None = None,
    outreach_message: str | None = None,
    message_tone: str | None = None,
    counterfactual_risk_before: float | None = None,
    counterfactual_risk_after: float | None = None,
    counterfactual_summary: str | None = None,
    correlation_id: uuid.UUID | None = None,
    commit: bool = True,
) -> Any:
    """Create (or refresh, ONLY if still PENDING_APPROVAL) the weekly case row.

    Returns ``(row, created)``. When the existing row is in any other status
    the conflict-do-update guard leaves it untouched and ``(existing, False)``
    is returned.
    """
    week = observation_week if isinstance(observation_week, date) else date.fromisoformat(str(observation_week)[:10])
    idempotency_key = f"case:{customer_id}:{week.isoformat()}"

    values = {
        "customer_id": str(customer_id),
        "observation_week": week,
        "prediction_id": prediction_id,
        "graph_thread_id": graph_thread_id,
        "status": PENDING_APPROVAL,
        "stress_type": stress_type,
        "severity": severity,
        "stress_narrative": stress_narrative,
        "recommended_method": recommended_method,
        "eligible_methods": eligible_methods,
        "channel": channel,
        "outreach_message": outreach_message,
        "message_tone": message_tone,
        "counterfactual_risk_before": counterfactual_risk_before,
        "counterfactual_risk_after": counterfactual_risk_after,
        "counterfactual_summary": counterfactual_summary,
        "idempotency_key": idempotency_key,
        "updated_at": func.now(),
    }
    payload = {k: v for k, v in values.items() if k not in ("customer_id", "observation_week", "idempotency_key")}

    stmt = pg_insert(interventions).values(**values)
    # On refresh, only overwrite the columns THIS call actually provided —
    # re-scoring with fewer fields must never NULL out stored context
    # (graph_thread_id, narrative, counterfactuals, etc.).
    stmt = stmt.on_conflict_do_update(
        index_elements=[
            interventions.c.customer_id,
            interventions.c.observation_week,
        ],
        set_={col: stmt.excluded[col] for col in payload if values[col] is not None},
        # THE GUARD: only a still-pending case may be refreshed.
        where=text("interventions.status = 'PENDING_APPROVAL'"),
    )
    stmt = stmt.returning(interventions, text("(xmax = 0) AS _inserted"))
    raw = (await session.execute(stmt)).mappings().first()

    if raw is not None:
        inserted = bool(raw.get("_inserted"))
        row = {key: value for key, value in raw.items() if key != "_inserted"}
        await _audit(
            session,
            correlation_id=correlation_id,
            entity_type="intervention",
            entity_id=str(row["id"]),
            action="PENDING_APPROVAL_UPSERTED",
            payload={"customer_id": str(customer_id), "observation_week": week.isoformat(),
                     "status": row["status"], "channel": row["channel"]},
        )
        if inserted:
            _queue_transition_metric(session, row)
        if commit:
            await session.commit()
        return row, True

    # Guard blocked the update: case already advanced past PENDING_APPROVAL.
    existing = await get_by_customer_week(session, customer_id, week)
    return existing, False


async def create_hard_stop(
    session: AsyncSession,
    customer_id: str,
    observation_week: date,
    hard_stop_reason: str,
    *,
    prediction_id: int | None = None,
    correlation_id: uuid.UUID | None = None,
    commit: bool = True,
) -> Any:
    """Persist a compliance hard-stop (fraud / NPA / restructuring / KYC lapse)."""
    week = observation_week if isinstance(observation_week, date) else date.fromisoformat(str(observation_week)[:10])
    stmt = pg_insert(interventions).values(
        customer_id=str(customer_id),
        observation_week=week,
        prediction_id=prediction_id,
        status=HARD_STOPPED,
        hard_stop_reason=hard_stop_reason,
        idempotency_key=f"case:{customer_id}:{week.isoformat()}",
    )
    stmt = stmt.on_conflict_do_update(
        index_elements=[interventions.c.customer_id, interventions.c.observation_week],
        set_={"status": stmt.excluded.status,
              "hard_stop_reason": stmt.excluded.hard_stop_reason,
              "updated_at": func.now()},
        where=text("interventions.status = 'PENDING_APPROVAL'"),
    )
    row = (await session.execute(stmt.returning(interventions))).mappings().first()
    if row is not None:
        await _audit(
            session,
            correlation_id=correlation_id,
            entity_type="intervention",
            entity_id=str(row["id"]),
            action="HARD_STOPPED",
            payload={"reason": hard_stop_reason, "customer_id": str(customer_id)},
        )
    _queue_transition_metric(session, row)
    if commit:
        await session.commit()
    return row


# ------------------------------------------------------------- transitions
async def transition(
    session: AsyncSession,
    intervention_id: int,
    *,
    allowed: tuple[str, ...],
    target_status: str,
    actor_id: uuid.UUID | None = None,
    actor_role: str | None = None,
    correlation_id: uuid.UUID | None = None,
    extra_updates: dict | None = None,
    rejection_reason: str | None = None,
    last_error: str | None = None,
    commit: bool = True,
) -> Any | None:
    """Atomic conditional UPDATE ... WHERE status = ANY(:allowed) RETURNING *.

    Returns the updated row, or ``None`` when the current status was not in
    ``allowed`` (lost race) — the caller maps that to HTTP 409.
    An ``audit_events`` row is written in the same transaction.
    """
    updates: dict[str, Any] = {
        "status": target_status,
        "updated_at": func.now(),
    }
    if target_status == APPROVED:
        updates["approved_by"] = actor_id
        updates["approved_at"] = func.now()
        updates["last_error"] = None
    elif target_status == REJECTED:
        updates["rejected_by"] = actor_id
        updates["rejected_at"] = func.now()
        updates["rejection_reason"] = rejection_reason
    elif target_status == EXECUTED:
        updates["executed_at"] = func.now()
    elif target_status == FAILED:
        updates["last_error"] = last_error

    if extra_updates:
        unknown = set(extra_updates) - set(interventions.c.keys())
        if unknown:
            raise ValueError(f"unknown intervention columns: {sorted(unknown)}")
        updates.update(extra_updates)

    stmt = (
        interventions.update()
        .where(interventions.c.id == int(intervention_id))
        .where(interventions.c.status.in_(allowed))
        .values(**updates)
        .returning(interventions)
    )
    row = (await session.execute(stmt)).mappings().first()
    if row is None:
        return None  # lost race / illegal transition — nothing written

    await _audit(
        session,
        correlation_id=correlation_id,
        entity_type="intervention",
        entity_id=str(row["id"]),
        action=f"{row['status']}",
        actor_id=actor_id,
        actor_role=actor_role,
        payload={
            "from_allowed": list(allowed),
            "to": target_status,
            "customer_id": row["customer_id"],
            "observation_week": row["observation_week"].isoformat() if row["observation_week"] else None,
        },
    )
    _queue_transition_metric(session, row)
    if commit:
        await session.commit()
    return row


async def approve(session: AsyncSession, intervention_id: int, *, actor_id, actor_role,
                  edited_message: str | None = None, edited_method: str | None = None,
                  correlation_id: uuid.UUID | None = None, commit: bool = True) -> Any | None:
    """PENDING_APPROVAL (or FAILED retry) -> APPROVED with optional edited copy."""
    extra = {}
    if edited_message is not None:
        extra["outreach_message"] = edited_message
    if edited_method is not None:
        extra["recommended_method"] = edited_method
    return await transition(
        session, intervention_id,
        allowed=_TRANSITIONS[APPROVED], target_status=APPROVED,
        actor_id=actor_id, actor_role=actor_role, correlation_id=correlation_id,
        extra_updates=extra, commit=commit,
    )


async def reject(session: AsyncSession, intervention_id: int, *, actor_id, actor_role,
                 rejection_reason: str, correlation_id: uuid.UUID | None = None,
                 commit: bool = True) -> Any | None:
    """PENDING_APPROVAL -> REJECTED (reason required)."""
    return await transition(
        session, intervention_id,
        allowed=_TRANSITIONS[REJECTED], target_status=REJECTED,
        actor_id=actor_id, actor_role=actor_role, correlation_id=correlation_id,
        rejection_reason=rejection_reason, commit=commit,
    )


async def claim_in_progress(session: AsyncSession, intervention_id: int, *,
                            correlation_id: uuid.UUID | None = None,
                            commit: bool = True) -> Any | None:
    """APPROVED -> IN_PROGRESS (dispatch worker claims non-voice / voice starts)."""
    return await transition(
        session, intervention_id,
        allowed=_TRANSITIONS[IN_PROGRESS], target_status=IN_PROGRESS,
        correlation_id=correlation_id, commit=commit,
    )


async def mark_executed(session: AsyncSession, intervention_id: int, *,
                        provider_message_id: str | None = None,
                        correlation_id: uuid.UUID | None = None,
                        commit: bool = True) -> Any | None:
    """IN_PROGRESS -> EXECUTED (ONLY when the adapter returned executed=True)."""
    extra = {"provider_message_id": provider_message_id} if provider_message_id else None
    return await transition(
        session, intervention_id,
        allowed=_TRANSITIONS[EXECUTED], target_status=EXECUTED,
        correlation_id=correlation_id, extra_updates=extra, commit=commit,
    )


async def mark_failed(session: AsyncSession, intervention_id: int, *, last_error: str,
                      correlation_id: uuid.UUID | None = None,
                      commit: bool = True) -> Any | None:
    """IN_PROGRESS -> FAILED (stores last_error for operator Retry)."""
    return await transition(
        session, intervention_id,
        allowed=_TRANSITIONS[FAILED], target_status=FAILED,
        correlation_id=correlation_id, last_error=last_error, commit=commit,
    )


# ------------------------------------------------------------------ reads
async def get_by_id(session: AsyncSession, intervention_id: int) -> Any | None:
    row = (await session.execute(
        select(interventions).where(interventions.c.id == int(intervention_id))
    )).mappings().first()
    return row


async def get_by_customer_week(session: AsyncSession, customer_id: str, observation_week: date) -> Any | None:
    week = observation_week if isinstance(observation_week, date) else date.fromisoformat(str(observation_week)[:10])
    return (await session.execute(
        select(interventions)
        .where(interventions.c.customer_id == str(customer_id))
        .where(interventions.c.observation_week == week)
    )).mappings().first()


async def get_by_graph_thread_id(session: AsyncSession, graph_thread_id: str) -> Any | None:
    return (await session.execute(
        select(interventions).where(interventions.c.graph_thread_id == str(graph_thread_id))
    )).mappings().first()


async def get_by_idempotency_key(session: AsyncSession, idempotency_key: str) -> Any | None:
    return (await session.execute(
        select(interventions).where(interventions.c.idempotency_key == str(idempotency_key))
    )).mappings().first()


async def list_interventions(
    session: AsyncSession,
    *,
    status: str | None = None,
    customer_id: str | None = None,
    limit: int = 50,
    offset: int = 0,
) -> dict:
    """Paginated list + summary counts across every status (Approvals page).

    One round-trip: a filtered CTE feeds both the page and its total, while a
    second CTE aggregates the global status buckets. Returned shape is
    ``{"items", "total", "summary"}`` exactly as before.
    """
    clauses: list[str] = []
    params: dict[str, Any] = {"limit": int(limit), "offset": int(offset)}
    if status and str(status).upper() != "ALL":
        clauses.append("status = :status")
        params["status"] = str(status).upper()
    if customer_id:
        clauses.append("customer_id = :customer_id")
        params["customer_id"] = str(customer_id)
    where_sql = ("WHERE " + " AND ".join(clauses)) if clauses else ""

    sql = f"""
        WITH filtered AS (
            SELECT * FROM interventions {where_sql}
        ),
        page AS (
            SELECT * FROM filtered
            ORDER BY created_at DESC, id DESC
            LIMIT :limit OFFSET :offset
        ),
        buckets AS (
            SELECT status, count(*) AS count
            FROM interventions
            GROUP BY status
        )
        SELECT
            (SELECT coalesce(
                        json_agg(row_to_json(p) ORDER BY p.created_at DESC, p.id DESC),
                        '[]'::json
                    )::text
             FROM page p) AS items_json,
            (SELECT count(*) FROM filtered) AS total,
            (SELECT coalesce(
                        json_agg(row_to_json(b)), '[]'::json
                    )::text
             FROM buckets b) AS buckets_json
    """
    row = (await session.execute(text(sql), params)).mappings().one()
    items = json.loads(row["items_json"] or "[]")
    summary = {
        str(bucket["status"]): int(bucket["count"])
        for bucket in json.loads(row["buckets_json"] or "[]")
    }
    summary["ALL"] = int(sum(summary.values()))
    return {"items": items, "total": int(row["total"]), "summary": summary}


async def status_counts(session: AsyncSession) -> dict[str, int]:
    """Per-status intervention counts in one grouped query."""
    rows = (await session.execute(
        select(interventions.c.status, func.count().label("count"))
        .group_by(interventions.c.status)
    )).all()
    summary = {str(r[0]): int(r[1]) for r in rows}
    summary["ALL"] = int(sum(summary.values()))
    return summary


async def audit_list(
    session: AsyncSession,
    *,
    entity_type: str | None = None,
    entity_id: str | None = None,
    limit: int = 100,
    offset: int = 0,
) -> list[Any]:
    """Paginated immutable audit trail (LLD §8 GET /api/audit)."""
    stmt = select(audit_events)
    if entity_type:
        stmt = stmt.where(audit_events.c.entity_type == str(entity_type))
    if entity_id:
        stmt = stmt.where(audit_events.c.entity_id == str(entity_id))
    rows = (await session.execute(
        stmt.order_by(audit_events.c.id.desc()).limit(int(limit)).offset(int(offset))
    )).mappings().all()
    return list(rows)


async def audit_count(
    session: AsyncSession,
    *,
    entity_type: str | None = None,
    entity_id: str | None = None,
) -> int:
    """Total matching audit rows for the same snapshot as ``audit_list``."""
    stmt = select(func.count()).select_from(audit_events)
    if entity_type:
        stmt = stmt.where(audit_events.c.entity_type == str(entity_type))
    if entity_id:
        stmt = stmt.where(audit_events.c.entity_id == str(entity_id))
    return int((await session.execute(stmt)).scalar_one())


# ------------------------------------------------------------------ audit
async def _audit(
    session: AsyncSession,
    *,
    entity_type: str,
    entity_id: str,
    action: str,
    actor_id: uuid.UUID | None = None,
    actor_role: str | None = None,
    correlation_id: uuid.UUID | None = None,
    payload: dict | None = None,
) -> None:
    """Append-only audit insert. Runs inside the caller's transaction."""
    (await session.execute(
        audit_events.insert().values(
            correlation_id=correlation_id,
            entity_type=entity_type,
            entity_id=str(entity_id),
            action=action,
            actor_id=actor_id,
            actor_role=actor_role,
            payload=payload or {},
        )
    ))
