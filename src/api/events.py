"""Kafka envelope construction and idempotent publishing for the API tier.

The API only *produces*: telemetry intake (``telemetry.weekly.raw``) and
approval/dispatch hand-offs (``interventions.events``).  Consumers own all
downstream persistence (HLD tenet #2 — no HTTP boomerang).

Envelope shapes come from ``src.domain.events`` when that module exists; the
local builders mirror LLD §2.2 exactly so messages stay schema-compatible.
"""

from __future__ import annotations

import json
import uuid
from typing import Any, Iterable, Mapping

from ._compat import (
    get_logger,
    is_awaitable,
    jsonify,
    now_utc,
    optional_attr,
    status_value,
    to_dict,
)
from .errors import ServiceUnavailable

__all__ = [
    "DLQ_TOPIC",
    "INTERVENTIONS_TOPIC",
    "RISK_SCORED_TOPIC",
    "TELEMETRY_TOPIC",
    "build_headers",
    "intervention_event",
    "publish_json",
    "telemetry_event",
]

TELEMETRY_TOPIC = "telemetry.weekly.raw"
RISK_SCORED_TOPIC = "risk.scored"
INTERVENTIONS_TOPIC = "interventions.events"
DLQ_TOPIC = "predelinquency.dlq"

SCHEMA_VERSION = "1"

_log = get_logger("src.api.events")


def _uuid() -> str:
    return str(uuid.uuid4())


def build_headers(
    event_type: str,
    correlation_id: str,
    *,
    schema_version: str = SCHEMA_VERSION,
) -> list[tuple[str, bytes]]:
    """Kafka record headers required by LLD §2.2."""

    return [
        ("correlation_id", str(correlation_id).encode("utf-8")),
        ("event_type", str(event_type).encode("utf-8")),
        ("schema_version", str(schema_version).encode("utf-8")),
    ]


def _envelope_from_domain(model_name: str, payload: Mapping[str, Any]) -> dict[str, Any] | None:
    """Validate/emit through ``src.domain.events`` when available."""

    model = optional_attr("src.domain.events", model_name)
    if model is None:
        return None
    try:
        instance = model(**payload)
    except Exception:
        return None
    dumper = getattr(instance, "model_dump", None) or getattr(instance, "dict", None)
    if callable(dumper):
        try:
            return jsonify(dumper(mode="json"))
        except TypeError:
            return jsonify(dumper())
    return None


def telemetry_event(
    record: Mapping[str, Any],
    *,
    correlation_id: str,
    event_id: str | None = None,
) -> dict[str, Any]:
    """Build a ``TelemetryEvent`` envelope (LLD §2.2)."""

    payload = {
        "event_id": event_id or _uuid(),
        "correlation_id": correlation_id,
        "ingested_at": now_utc(),
        "record": dict(record),
    }
    return _envelope_from_domain("TelemetryEvent", payload) or {
        "event_id": payload["event_id"],
        "correlation_id": payload["correlation_id"],
        "ingested_at": payload["ingested_at"].isoformat(),
        "record": payload["record"],
    }


def intervention_event(
    row: Mapping[str, Any],
    *,
    status: str,
    correlation_id: str,
    actor_id: str,
    event_id: str | None = None,
) -> dict[str, Any]:
    """Build an ``InterventionEvent`` envelope for dispatch hand-off."""

    data = to_dict(row)
    payload = {
        "event_id": event_id or _uuid(),
        "correlation_id": correlation_id,
        "occurred_at": now_utc(),
        "intervention_id": data.get("id"),
        "customer_id": data.get("customer_id"),
        "observation_week": data.get("observation_week"),
        "status": status_value(status),
        "channel": data.get("channel"),
        "method": data.get("recommended_method"),
        "actor_id": actor_id,
        "idempotency_key": data.get("idempotency_key"),
    }
    return _envelope_from_domain("InterventionEvent", payload) or {
        **{key: jsonify(value) for key, value in payload.items() if key != "occurred_at"},
        "occurred_at": payload["occurred_at"].isoformat(),
    }


async def publish_json(
    producer: Any,
    topic: str,
    payload: Mapping[str, Any],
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

    body = json.dumps(jsonify(dict(payload)), separators=(",", ":"), default=str).encode("utf-8")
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
        if is_awaitable(result):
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
    payload: Mapping[str, Any],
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


__all__ += ["publish_best_effort"]
