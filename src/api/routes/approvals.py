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

from .._compat import (
    current_correlation_id,
    intervention_statuses,
    jsonify,
    status_value,
    to_dict,
)
from ..auth import Principal, require_role
from ..deps import get_audit_repo, get_interventions_repo
from ..errors import Conflict, NotFound, ServiceUnavailable, UnprocessableEntity
from ..events import INTERVENTIONS_TOPIC, build_headers, intervention_event, publish_best_effort
from ..schemas import (
    ApprovalActionResponse,
    ApprovalListResponse,
    ApproveRequest,
    AuditListResponse,
    RejectRequest,
)
from ..scoring import call_method

router = APIRouter(prefix="/api", tags=["approvals"])

_INTERVENTION_GET = ("get", "get_by_id", "fetch", "get_intervention")
_INTERVENTION_LIST = ("list_interventions", "list", "list_by_status", "fetch_all")
_COUNT_METHODS = ("status_counts", "get_status_counts", "summary", "counts")
_TRANSITION_METHODS = ("transition", "atomic_transition", "transition_status", "update_status")
_AUDIT_LIST = ("list_audit", "list_events", "list", "fetch")
_AUDIT_OUTCOMES = ("outcomes", "get_outcomes", "outcome_summary")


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
        result, _ = await call_method(
            repo, _INTERVENTION_GET, intervention_id=intervention_id, id=intervention_id
        )
    except ServiceUnavailable:
        raise
    except Exception as exc:  # noqa: BLE001
        raise ServiceUnavailable(
            "Intervention lookup failed",
            detail={"intervention_id": intervention_id, "error": repr(exc)},
        ) from exc
    row = to_dict(result)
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
) -> dict[str, Any] | None:
    """Apply one conditional state transition; ``None`` == lost the race."""

    fields = dict(updates or {})
    available = {
        "intervention_id": intervention_id,
        "id": intervention_id,
        "from_status": list(from_status),
        "from_statuses": list(from_status),
        "allowed_from": list(from_status),
        "allowed": list(from_status),
        "to_status": to_status,
        "new_status": to_status,
        "target_status": to_status,
        "actor_id": principal.user_id,
        "actor": principal.user_id,
        "actor_role": principal.role,
        "role": principal.role,
        "updates": fields,
        "fields": fields,
        **fields,
    }
    try:
        result, _ = await call_method(repo, _TRANSITION_METHODS, **available)
    except ServiceUnavailable:
        raise
    except Exception as exc:  # noqa: BLE001
        raise ServiceUnavailable(
            "Intervention state transition failed",
            detail={"intervention_id": intervention_id, "error": repr(exc)},
        ) from exc
    if result is None or result is False:
        return None
    row = to_dict(result)
    return row or None


async def _resume_graph(
    request: Request, row: dict[str, Any], decision: dict[str, Any]
) -> tuple[bool, str | None]:
    """Resume the LangGraph ``interrupt()`` for this case (post-commit)."""

    thread_id = row.get("graph_thread_id") or row.get("thread_id")
    if not thread_id:
        return False, "no_checkpoint_thread"

    from .._compat import import_optional, is_awaitable
    from ..deps import get_graph

    try:
        graph = get_graph(request)
    except ServiceUnavailable:
        graph = None
    if graph is None:
        return False, "graph_unavailable"

    payload: Any = {"resume": decision}
    types_module = import_optional("langgraph.types")
    command_cls = getattr(types_module, "Command", None) if types_module else None
    if command_cls is not None:
        try:
            payload = command_cls(resume=decision)
        except Exception:  # noqa: BLE001 - older langgraph signature
            payload = {"resume": decision}

    config = {"configurable": {"thread_id": str(thread_id)}}
    for name in ("ainvoke", "resume", "aresume", "invoke"):
        method = getattr(graph, name, None)
        if not callable(method):
            continue
        try:
            result = method(payload, config=config) if name in {"ainvoke", "invoke"} else method(
                str(thread_id), decision
            )
            if is_awaitable(result):
                await result
            return True, None
        except Exception as exc:  # noqa: BLE001 - checkpoint errors are reported
            return False, f"{exc.__class__.__name__}: {exc}"
    return False, "graph_has_no_invoke"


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

    from ..deps import get_kafka_producer

    try:
        producer = get_kafka_producer(request)
    except ServiceUnavailable as exc:
        return False, str(exc.message)

    correlation_id = current_correlation_id()
    if correlation_id in {"", "-"}:
        correlation_id = actor_id
    event = intervention_event(
        row, status=status, correlation_id=correlation_id, actor_id=actor_id
    )
    return await publish_best_effort(
        producer,
        INTERVENTIONS_TOPIC,
        event,
        key=str(row.get("customer_id") or ""),
        headers=build_headers("intervention", correlation_id),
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
        intervention=jsonify(row),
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
        result, _ = await call_method(
            repo,
            _INTERVENTION_LIST,
            status=status_filter,
            statuses=[status_filter] if status_filter else None,
            customer_id=customer_id,
            limit=limit,
            offset=offset,
        )
    except ServiceUnavailable:
        raise
    except Exception as exc:  # noqa: BLE001
        raise ServiceUnavailable("Approvals query failed", detail={"error": repr(exc)}) from exc

    items, total = _page(result, limit=limit, offset=offset)

    summary: dict[str, int] = {}
    try:
        counts, _ = await call_method(repo, _COUNT_METHODS)
        summary = {
            status_value(key): int(value)
            for key, value in to_dict(counts).items()
            if _is_int(value)
        }
    except Exception:  # noqa: BLE001 - summary is optional context
        summary = {}
    summary.setdefault("ALL", sum(summary.values()) if summary else total)

    return ApprovalListResponse(
        items=items, total=total, limit=limit, offset=offset, summary=summary
    )


def _is_int(value: Any) -> bool:
    try:
        int(value)
    except (TypeError, ValueError):
        return False
    return True


def _page(result: Any, *, limit: int, offset: int) -> tuple[list[dict[str, Any]], int]:
    from .._compat import to_records

    if isinstance(result, tuple) and len(result) == 2:
        return to_records(result[0]), int(result[1] or 0)
    if isinstance(result, dict):
        rows = result.get("items") or result.get("rows") or result.get("data") or []
        total = result.get("total")
        if total is None:
            total = result.get("count")
        records = to_records(rows)
        return records, int(total if total is not None else offset + len(records))
    records = to_records(result)
    return records, offset + len(records)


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
        updates={"rejection_reason": body.reason.strip()},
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
        result, _ = await call_method(
            repo,
            _AUDIT_LIST,
            limit=limit,
            offset=offset,
            entity_type=entity_type,
            entity_id=entity_id,
        )
    except ServiceUnavailable:
        raise
    except Exception as exc:  # noqa: BLE001
        raise ServiceUnavailable("Audit query failed", detail={"error": repr(exc)}) from exc

    items, total = _page(result, limit=limit, offset=offset)

    outcomes: dict[str, Any] = {}
    try:
        counts, _ = await call_method(interventions_repo, _COUNT_METHODS)
        outcomes["status_counts"] = {
            status_value(key): int(value)
            for key, value in to_dict(counts).items()
            if _is_int(value)
        }
    except Exception:  # noqa: BLE001 - outcomes are additive context
        outcomes = {}

    return AuditListResponse(
        items=items, total=total, limit=limit, offset=offset, outcomes=outcomes
    )
