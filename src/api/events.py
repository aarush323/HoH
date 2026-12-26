"""Kafka envelope construction and idempotent publishing for the API tier.

The API only *produces*: telemetry intake (``telemetry.weekly.raw``) and
approval/dispatch hand-offs (``interventions.events``).  Consumers own all
downstream persistence (HLD tenet #2 — no HTTP boomerang).

Envelope shapes, topics and headers come from the canonical
``src.domain.events`` contracts.
"""

from __future__ import annotations

import json
import uuid
from typing import Any, Iterable, Mapping

from src.core.logging import get_logger
from src.core.utils import json_dumps, to_mapping
from src.domain.enums import status_value
from src.domain.events import InterventionEvent, TelemetryEvent

from .errors import ServiceUnavailable

__all__ = [
    "intervention_event",
    "publish_best_effort",
    "publish_json",
    "telemetry_event",
]

_log = get_logger("src.api.events")


def telemetry_event(
    record: Mapping[str, Any],
    *,
    correlation_id: str,
    event_id: str | None = None,
) -> TelemetryEvent:
    """Build a canonical ``TelemetryEvent`` envelope (LLD §2.2)."""

    return TelemetryEvent(
        event_id=event_id or str(uuid.uuid4()),
        correlation_id=correlation_id,
        record=dict(record),
    )


def intervention_event(
    row: Mapping[str, Any],
    *,
    status: str,
    correlation_id: str,
    actor_id: str,
    event_id: str | None = None,
) -> InterventionEvent:
    """Build a canonical ``InterventionEvent`` envelope for dispatch hand-off."""

    data = to_mapping(row)
    return InterventionEvent(
        event_id=event_id or str(uuid.uuid4()),
        correlation_id=correlation_id,
        intervention_id=data.get("id"),
        customer_id=data.get("customer_id"),
        observation_week=data.get("observation_week"),
        status=status_value(status),
        channel=data.get("channel"),
        method=data.get("recommended_method"),
        actor_id=actor_id or None,
        idempotency_key=data.get("idempotency_key"),
    )


async def publish_json(
    producer: Any,
    topic: str,
    payload: Any,
    *,
    key: str | None = None,
    headers: Iterable[tuple[str, bytes]] | None = None,
) -> bool:
    """Publish one JSON record; raises ``503`` when the broker is unusable."""

    if producer is None:
        raise ServiceUnavailable(
            "Kafka producer is not available",
            detail={"topic": topic},
        )

    body = json_dumps(payload).encode("utf-8")
    key_bytes = key.encode("utf-8") if isinstance(key, str) else key
    header_list = list(headers or [])

    for method_name in ("send_and_wait", "send"):
        method = getattr(producer, method_name, None)
        if not callable(method):
            continue
        try:
            result = method(topic, value=body, key=key_bytes, headers=header_list)
        except TypeError:
            try:
                result = method(topic, body)
            except TypeError:
                continue
        except Exception as exc:
            _log.warning("kafka_publish_failed", topic=topic, error=repr(exc))
            raise ServiceUnavailable(
                "Kafka publish failed",
                detail={"topic": topic, "error": repr(exc)},
            ) from exc
        if hasattr(result, "__await__"):
            try:
                await result
            except Exception as exc:
                _log.warning("kafka_publish_failed", topic=topic, error=repr(exc))
                raise ServiceUnavailable(
                    "Kafka publish failed",
                    detail={"topic": topic, "error": repr(exc)},
                ) from exc
        return True

    raise ServiceUnavailable(
        "Kafka producer does not expose send()/send_and_wait()",
        detail={"topic": topic, "producer": type(producer).__name__},
    )


async def publish_best_effort(
    producer: Any,
    topic: str,
    payload: Any,
    *,
    key: str | None = None,
    headers: Iterable[tuple[str, bytes]] | None = None,
) -> tuple[bool, str | None]:
    """Publish without failing the already-committed HTTP transaction."""

    try:
        await publish_json(producer, topic, payload, key=key, headers=headers)
        return True, None
    except Exception as exc:  # noqa: BLE001 - reported, never raised
        _log.warning("kafka_publish_deferred", topic=topic, error=repr(exc))
        return False, str(exc)
