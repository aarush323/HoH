"""``/api/approvals`` + ``/api/audit`` — the HITL gate (LLD §4.2, §6.3).

Atomicity contract: the *only* way a decision is applied is
``repo.transition(id, from_status=[...], to_status=..., actor=JWT principal)``
which must map to a conditional ``UPDATE ... WHERE id=:id AND status=ANY(...)
RETURNING *``.  A ``None`` result means "someone else already moved this
case" -> ``409 Conflict``.  Postgres is the lock, so this is correct across
multiple API pods.

Only *after* the row is committed do we resume the LangGraph checkpoint and
hand the case to the Dispatch Worker (best effort, reported in the response —
never silently swallowed, never rolled back into a fake 200).
"""

from __future__ import annotations

from typing import Any

from fastapi import APIRouter, Depends, Query, Request

from ...core.logging import get_correlation_id, get_logger
from ...core.utils import jsonable, to_mapping, to_records
from ...domain.enums import intervention_statuses, status_value
from ...domain.events import TOPIC_INTERVENTIONS, kafka_headers
from ..auth import Principal, require_role
from ..deps import (
    get_audit_repo,
    get_graph,
    get_interventions_repo,
    get_kafka_producer,
)
from ..errors import Conflict, NotFound, ServiceUnavailable, UnprocessableEntity
from ..events import intervention_event, publish_best_effort
from ..schemas import (
    ApprovalActionResponse,
    ApprovalListResponse,
    ApproveRequest,
    AuditListResponse,
    RejectRequest,
)
router = APIRouter(prefix="/api", tags=["approvals"])
_log = get_logger("src.api.approvals")

# ---------------------------------------------------------------------------
# helpers
# ---------------------------------------------------------------------------


def _validate_status_filter(status: str) -> str | None:
    normalised = status_value(status or "ALL") or "ALL"
    if normalised == "ALL":
        return None
    if normalised not in intervention_statuses():
        raise UnprocessableEntity(
            "Unknown intervention status",
            detail={"status": status, "allowed": ["ALL", *intervention_statuses()]},
        )
    return normalised


async def _get_intervention(repo: Any, intervention_id: int) -> dict[str, Any]:
    try:
        result = await repo.get(intervention_id)
    except ServiceUnavailable:
        raise
    except Exception as exc:  # noqa: BLE001
        raise ServiceUnavailable(
            "Intervention lookup failed",
            detail={"intervention_id": intervention_id, "error": repr(exc)},
        ) from exc
    row = to_mapping(result)
    if not row:
        raise NotFound("Intervention not found", detail={"intervention_id": intervention_id})
    return row


async def _transition(
    repo: Any,
    intervention_id: int,
    *,
    from_status: list[str],
    to_status: str,
    principal: Principal,
    updates: dict[str, Any] | None = None,
    rejection_reason: str | None = None,
    last_error: str | None = None,
) -> dict[str, Any] | None:
    """Apply one conditional state transition; ``None`` == lost the race."""

    try:
        result = await repo.transition(
            intervention_id,
            allowed=tuple(from_status),
            target_status=to_status,
            actor_id=principal.user_id,
            actor_role=principal.role,
            updates=updates or None,
            rejection_reason=rejection_reason,
            last_error=last_error,
        )
    except ServiceUnavailable:
        raise
    except Exception as exc:  # noqa: BLE001
        raise ServiceUnavailable(
            "Intervention state transition failed",
            detail={"intervention_id": intervention_id, "error": repr(exc)},
        ) from exc
    if result is None or result is False:
        return None
    row = to_mapping(result)
    return row or None


async def _resume_graph(
    request: Request, row: dict[str, Any], decision: dict[str, Any]
) -> tuple[bool, str | None]:
    """Resume the LangGraph ``interrupt()`` for this case (post-commit)."""

    thread_id = row.get("graph_thread_id") or row.get("thread_id")
    if not thread_id:
        return False, "no_checkpoint_thread"

    try:
        graph = get_graph(request)
    except ServiceUnavailable:
        graph = None
    if graph is None:
        return False, "graph_unavailable"

    try:
        await graph.resume_case(str(thread_id), dict(decision))
    except Exception as exc:  # noqa: BLE001 - checkpoint errors are reported
        return False, f"{exc.__class__.__name__}: {exc}"
    return True, None


async def _emit_intervention(
    request: Request,
    row: dict[str, Any],
    *,
    status: str,
    actor_id: str,
) -> tuple[bool, str | None]:
    """Emit to ``interventions.events`` for non-voice channels."""

    channel = status_value(row.get("channel")).lower()
    if channel in {"voice", "none", ""}:
        return False, None

    try:
        producer = get_kafka_producer(request)
    except ServiceUnavailable as exc:
        return False, str(exc.message)

    correlation_id = get_correlation_id()
    if not correlation_id or correlation_id == "-":
        correlation_id = actor_id
    event = intervention_event(
        row, status=status, correlation_id=correlation_id, actor_id=actor_id
    )
    return await publish_best_effort(
        producer,
        TOPIC_INTERVENTIONS,
        event,
        key=str(row.get("customer_id") or ""),
        headers=kafka_headers(event),
    )


def _action_response(
    row: dict[str, Any],
    *,
    previous_status: str,
    principal: Principal,
    resumed: bool,
    resume_error: str | None,
    dispatched: bool,
) -> ApprovalActionResponse:
    return ApprovalActionResponse(
        id=row.get("id"),
        status=status_value(row.get("status")),
        previous_status=previous_status,
        actor_id=principal.user_id,
        actor_role=principal.role,
        resumed=resumed,
        resume_error=resume_error,
        dispatched=dispatched,
        intervention=jsonable(row),
    )


# ---------------------------------------------------------------------------
# listing
# ---------------------------------------------------------------------------


@router.get("/approvals", response_model=ApprovalListResponse)
async def list_approvals(
    status: str = Query(default="ALL"),
    customer_id: str | None = Query(default=None, max_length=64),
    limit: int = Query(default=50, ge=1, le=200),
    offset: int = Query(default=0, ge=0),
    repo: Any = Depends(get_interventions_repo),
    principal: Principal = Depends(require_role("ANALYST")),
) -> ApprovalListResponse:
    """Intervention queue filtered by status, with real per-status counts."""

    status_filter = _validate_status_filter(status)
    try:
        result = await repo.list_interventions(
            status=status_filter,
            customer_id=customer_id,
            limit=limit,
            offset=offset,
        )
    except ServiceUnavailable:
        raise
    except Exception as exc:  # noqa: BLE001
        raise ServiceUnavailable("Approvals query failed", detail={"error": repr(exc)}) from exc

    items, total = _page(result, offset=offset)
    payload = to_mapping(result)
    summary = _summary(payload.get("summary"))
    if not summary:
        try:
            summary = _summary(await repo.status_counts())
        except ServiceUnavailable:
            raise
        except Exception as exc:  # noqa: BLE001 - summary is optional context
            _log.warning("approvals_summary_failed", error=repr(exc))
            summary = {}
    if not summary:
        summary = {"ALL": total}
    else:
        summary.setdefault("ALL", sum(v for k, v in summary.items() if k != "ALL"))

    return ApprovalListResponse(
        items=items, total=total, limit=limit, offset=offset, summary=summary
    )


def _summary(value: Any) -> dict[str, int]:
    return {
        status_value(key): int(count)
        for key, count in to_mapping(value).items()
        if _is_int(count)
    }


def _is_int(value: Any) -> bool:
    try:
        int(value)
    except (TypeError, ValueError):
        return False
    return True


def _page(result: Any, *, offset: int) -> tuple[list[dict[str, Any]], int]:
    payload = to_mapping(result)
    records = to_records(payload.get("items") or [])
    total = payload.get("total")
    return records, int(total) if total is not None else offset + len(records)


# ---------------------------------------------------------------------------
# decisions
# ---------------------------------------------------------------------------


@router.post("/approvals/{intervention_id}/approve", response_model=ApprovalActionResponse)
async def approve(
    intervention_id: int,
    request: Request,
    body: ApproveRequest | None = None,
    repo: Any = Depends(get_interventions_repo),
    principal: Principal = Depends(require_role("APPROVER")),
) -> ApprovalActionResponse:
    """Atomic ``PENDING_APPROVAL -> APPROVED`` + optional edited copy + resume."""

    body = body or ApproveRequest()
    existing = await _get_intervention(repo, intervention_id)
    previous_status = status_value(existing.get("status"))

    updates: dict[str, Any] = {}
    if body.edited_message is not None and body.edited_message.strip():
        updates["outreach_message"] = body.edited_message.strip()
    if body.edited_method is not None and body.edited_method.strip():
        updates["recommended_method"] = body.edited_method.strip()

    row = await _transition(
        repo,
        intervention_id,
        from_status=["PENDING_APPROVAL"],
        to_status="APPROVED",
        principal=principal,
        updates=updates,
    )
    if row is None:
        raise Conflict(
            "Intervention is no longer pending approval",
            detail={"intervention_id": intervention_id, "current_status": previous_status},
        )

    resumed, resume_error = await _resume_graph(
        request,
        row,
        {
            "decision": "APPROVED",
            "approved_by": principal.user_id,
            "actor_role": principal.role,
            "edited_message": updates.get("outreach_message"),
            "edited_method": updates.get("recommended_method"),
            "note": body.note.strip() if body.note else None,
        },
    )
    dispatched, _dispatch_error = await _emit_intervention(
        request, row, status="APPROVED", actor_id=principal.user_id
    )

    return _action_response(
        row,
        previous_status=previous_status,
        principal=principal,
        resumed=resumed,
        resume_error=resume_error,
        dispatched=dispatched,
    )


@router.post("/approvals/{intervention_id}/reject", response_model=ApprovalActionResponse)
async def reject(
    intervention_id: int,
    request: Request,
    body: RejectRequest,
    repo: Any = Depends(get_interventions_repo),
    principal: Principal = Depends(require_role("APPROVER")),
) -> ApprovalActionResponse:
    """Atomic ``PENDING_APPROVAL -> REJECTED`` with a required reason."""

    existing = await _get_intervention(repo, intervention_id)
    previous_status = status_value(existing.get("status"))

    row = await _transition(
        repo,
        intervention_id,
        from_status=["PENDING_APPROVAL"],
        to_status="REJECTED",
        principal=principal,
        rejection_reason=body.reason.strip(),
    )
    if row is None:
        raise Conflict(
            "Intervention is no longer pending approval",
            detail={"intervention_id": intervention_id, "current_status": previous_status},
        )

    resumed, resume_error = await _resume_graph(
        request,
        row,
        {
            "decision": "REJECTED",
            "rejected_by": principal.user_id,
            "actor_role": principal.role,
            "reason": body.reason.strip(),
        },
    )
    return _action_response(
        row,
        previous_status=previous_status,
        principal=principal,
        resumed=resumed,
        resume_error=resume_error,
        dispatched=False,
    )


@router.post("/approvals/{intervention_id}/retry", response_model=ApprovalActionResponse)
async def retry(
    intervention_id: int,
    request: Request,
    repo: Any = Depends(get_interventions_repo),
    principal: Principal = Depends(require_role("APPROVER")),
) -> ApprovalActionResponse:
    """Atomic ``FAILED -> APPROVED`` and re-emit for dispatch."""

    existing = await _get_intervention(repo, intervention_id)
    previous_status = status_value(existing.get("status"))

    row = await _transition(
        repo,
        intervention_id,
        from_status=["FAILED"],
        to_status="APPROVED",
        principal=principal,
        updates={},
    )
    if row is None:
        raise Conflict(
            "Only FAILED interventions can be retried",
            detail={"intervention_id": intervention_id, "current_status": previous_status},
        )

    dispatched, _dispatch_error = await _emit_intervention(
        request, row, status="APPROVED", actor_id=principal.user_id
    )
    return _action_response(
        row,
        previous_status=previous_status,
        principal=principal,
        resumed=False,
        resume_error=None,
        dispatched=dispatched,
    )


# ---------------------------------------------------------------------------
# audit
# ---------------------------------------------------------------------------


@router.get("/audit", response_model=AuditListResponse)
async def audit_log(
    limit: int = Query(default=50, ge=1, le=200),
    offset: int = Query(default=0, ge=0),
    entity_type: str | None = Query(default=None, max_length=64),
    entity_id: str | None = Query(default=None, max_length=64),
    repo: Any = Depends(get_audit_repo),
    interventions_repo: Any = Depends(get_interventions_repo),
    principal: Principal = Depends(require_role("ANALYST")),
) -> AuditListResponse:
    """Append-only audit trail plus intervention/voice outcomes."""

    try:
        result = await repo.list_audit(
            limit=limit,
            offset=offset,
            entity_type=entity_type,
            entity_id=entity_id,
        )
    except ServiceUnavailable:
        raise
    except Exception as exc:  # noqa: BLE001
        raise ServiceUnavailable("Audit query failed", detail={"error": repr(exc)}) from exc

    items, total = _page(result, offset=offset)

    outcomes: dict[str, Any] = {}
    try:
        counts = await interventions_repo.status_counts()
        outcomes["status_counts"] = _summary(counts)
    except ServiceUnavailable:
        raise
    except Exception as exc:  # noqa: BLE001 - outcomes are additive context
        _log.warning("audit_outcomes_failed", error=repr(exc))
        outcomes = {}

    return AuditListResponse(
        items=items, total=total, limit=limit, offset=offset, outcomes=outcomes
    )
