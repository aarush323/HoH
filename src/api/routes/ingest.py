"""``/api/ingest``, ``/api/stream/replay`` and the ``/api/stream`` SSE feed."""

from __future__ import annotations

import uuid
from typing import Any, AsyncIterator

from fastapi import APIRouter, Body, Depends, Query, Request
from fastapi.responses import StreamingResponse

from .._compat import (
    current_correlation_id,
    get_logger,
    jsonify,
    optional_attr,
    role_level,
)
from ..auth import Principal, decode_token, principal_from_claims, require_role
from ..deps import (
    get_app_settings,
    get_kafka_producer,
    get_replay_controller,
    get_sse_hub,
)
from ..errors import Forbidden, ServiceUnavailable, Unauthorized, UnprocessableEntity
from ..events import TELEMETRY_TOPIC, build_headers, publish_json, telemetry_event
from ..schemas import IngestAcceptedResponse, ReplayRequest, ReplayResponse
from ..sse import SSEHubFull

router = APIRouter(tags=["ingest"])

_log = get_logger("src.api.ingest")

_IDENTITY_FIELDS = ("customer_id", "cust_id")
_TIME_FIELDS = ("observation_week", "week", "observation_date")


def _validate_telemetry(record: dict[str, Any]) -> dict[str, Any]:
    """Validate a payload against the canonical ``TelemetryRecord46`` contract."""

    model = optional_attr("src.domain.schemas", "TelemetryRecord46")
    if model is not None:
        try:
            instance = model(**record)
        except Exception as exc:  # pydantic.ValidationError or TypeError
            errors = getattr(exc, "errors", None)
            detail = (
                jsonify(errors()) if callable(errors) else {"errors": [{"msg": str(exc)}]}
            )
            raise UnprocessableEntity(
                "TelemetryRecord46 validation failed",
                detail=detail if isinstance(detail, dict) else {"errors": detail},
            ) from exc
        dumper = getattr(instance, "model_dump", None) or getattr(instance, "dict", None)
        if callable(dumper):
            payload = dumper(mode="json") if _accepts_mode(dumper) else dumper()
            return dict(payload)
        return dict(record)

    # Local fallback contract: identity + observation week are mandatory.
    if not any(record.get(field) not in (None, "") for field in _IDENTITY_FIELDS):
        raise UnprocessableEntity(
            "TelemetryRecord46 validation failed",
            detail={"errors": [{"loc": ["customer_id"], "msg": "field required"}]},
        )
    if not any(record.get(field) not in (None, "") for field in _TIME_FIELDS):
        raise UnprocessableEntity(
            "TelemetryRecord46 validation failed",
            detail={"errors": [{"loc": ["observation_week"], "msg": "field required"}]},
        )
    cleaned: dict[str, Any] = {}
    for key, value in record.items():
        if value is None:
            continue
        if isinstance(value, float) and (value != value):
            cleaned[key] = None
            continue
        cleaned[key] = value
    return cleaned


def _accepts_mode(dumper: Any) -> bool:  # pragma: no cover - pydantic version detail
    try:
        dumper(mode="json")
        return True
    except TypeError:
        return False


def _extract_record(payload: dict[str, Any]) -> dict[str, Any]:
    """Accept either a bare record or ``{"record": {...}}``."""

    if isinstance(payload.get("record"), dict):
        return payload["record"]
    return payload


def _customer_id(record: dict[str, Any]) -> str:
    for field in _IDENTITY_FIELDS:
        value = record.get(field)
        if value not in (None, ""):
            return str(value)
    return ""


@router.post("/api/ingest", status_code=202, response_model=IngestAcceptedResponse)
async def ingest(
    request: Request,
    payload: dict[str, Any] = Body(...),
    principal: Principal = Depends(require_role("ANALYST")),
    producer: Any = Depends(get_kafka_producer),
) -> IngestAcceptedResponse:
    """Validate one weekly telemetry record and produce it to Kafka."""

    record = _validate_telemetry(_extract_record(payload))
    customer_id = _customer_id(record)
    if not customer_id:
        raise UnprocessableEntity(
            "TelemetryRecord46 validation failed",
            detail={"errors": [{"loc": ["customer_id"], "msg": "field required"}]},
        )

    correlation_id = current_correlation_id()
    if correlation_id in ("", "-"):
        correlation_id = str(uuid.uuid4())

    event = telemetry_event(record, correlation_id=correlation_id)
    await publish_json(
        producer,
        TELEMETRY_TOPIC,
        event,
        key=customer_id,
        headers=build_headers("telemetry", correlation_id),
    )
    _log.info(
        "telemetry_ingested",
        customer_id=customer_id,
        event_id=event["event_id"],
        actor=principal.user_id,
    )
    return IngestAcceptedResponse(
        event_id=str(event["event_id"]),
        correlation_id=correlation_id,
        customer_id=customer_id,
        topic=TELEMETRY_TOPIC,
    )


@router.post("/api/stream/replay", response_model=ReplayResponse)
async def replay(
    request: Request,
    body: ReplayRequest,
    principal: Principal = Depends(require_role("ANALYST")),
    controller: Any = Depends(get_replay_controller),
) -> ReplayResponse:
    """Start or stop the controlled telemetry replay (Wave 2A producer)."""

    if body.action == "stop":
        state = controller.stop()
    else:
        producer = get_kafka_producer(request)
        state = controller.start(
            producer=producer,
            rate=body.rate,
            limit=body.limit,
            customer_ids=body.customer_ids,
        )

    if hasattr(state, "__await__"):
        state = await state

    payload = dict(state or {})
    return ReplayResponse(
        running=bool(payload.get("running", False)),
        status=str(payload.get("status") or ("running" if payload.get("running") else "idle")),
        rate=payload.get("rate", body.rate if body.action == "start" else None),
        limit=payload.get("limit", body.limit if body.action == "start" else None),
        processed=int(payload.get("processed") or 0),
        started_at=payload.get("started_at"),
        detail=payload.get("detail"),
    )


def _principal_from_token(request: Request, token: str | None) -> Principal:
    settings = get_app_settings(request)
    raw = None
    header = request.headers.get("authorization") or ""
    if header.lower().startswith("bearer "):
        raw = header[7:].strip()
    elif token:
        raw = token
    else:
        query_token = request.query_params.get("token")
        raw = query_token.strip() if query_token else None
    if not raw:
        raise Unauthorized("Missing bearer token", code="missing_token")
    claims = decode_token(raw, settings=settings, expected_type="access")
    principal = principal_from_claims(claims)
    if role_level(principal.role) < role_level("ANALYST"):
        raise Forbidden("Role ANALYST or higher required", code="insufficient_role")
    return principal


@router.get("/api/stream")
async def stream(
    request: Request,
    token: str | None = Query(default=None, description="Bearer token for EventSource clients"),
    hub: Any = Depends(get_sse_hub),
) -> StreamingResponse:
    """Server-Sent Events: Redis Pub/Sub fan-out, 15s heartbeat, zero DB queries."""

    principal = _principal_from_token(request, token)
    try:
        client = hub.register(meta={"user_id": principal.user_id, "role": principal.role})
    except SSEHubFull as exc:
        raise ServiceUnavailable(
            "SSE subscriber limit reached",
            detail={"max_clients": getattr(hub, "max_clients", None)},
        ) from exc

    async def _frames() -> AsyncIterator[str]:
        yield "retry: 3000\n\n"
        async for frame in hub.event_stream(client):
            yield frame

    return StreamingResponse(
        _frames(),
        media_type="text/event-stream",
        headers={
            "Cache-Control": "no-cache, no-transform",
            "Connection": "keep-alive",
            "X-Accel-Buffering": "no",
        },
    )
