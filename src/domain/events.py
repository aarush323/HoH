"""Kafka wire contracts: topics, envelopes, headers, and codecs.

Every message on the Early Signal backbone is UTF-8 JSON with the envelope
below and Kafka headers ``correlation_id``, ``schema_version`` and
``event_type``; the partition key is always ``customer_id.encode()`` (LLD §2.2).

This module owns the **single source of truth** for topic names, partition
counts and retention so the migrator, producers, consumers and the config
defaults cannot drift apart.
"""

from __future__ import annotations

from dataclasses import dataclass
from datetime import date, datetime, timezone
from typing import Any, ClassVar, TypeVar
from uuid import UUID, uuid4

from pydantic import BaseModel, ConfigDict, Field, field_validator

from src.domain.enums import (
    Channel,
    InterventionMethod,
    InterventionStatus,
    RiskTier,
)
from src.domain.schemas import Attribution, FiredRule, TelemetryRecord46

__all__ = [
    # Topics
    "TOPIC_TELEMETRY_RAW",
    "TOPIC_RISK_SCORED",
    "TOPIC_INTERVENTIONS",
    "TOPIC_DLQ",
    "ALL_TOPICS",
    "TopicSpec",
    "TOPIC_SPECS",
    "TOPIC_SPEC_BY_NAME",
    # Header / codec constants
    "SCHEMA_VERSION",
    "KafkaEnvelope",
    "TelemetryEvent",
    "RiskScoredEvent",
    "InterventionEvent",
    "DLQEnvelope",
    "EVENT_TYPE_TELEMETRY",
    "EVENT_TYPE_RISK_SCORED",
    "EVENT_TYPE_INTERVENTION",
    "EVENT_TYPE_DLQ",
    "kafka_headers",
    "encode_envelope",
    "decode_envelope",
    "partition_key",
]

TOPIC_TELEMETRY_RAW = "telemetry.weekly.raw"
TOPIC_RISK_SCORED = "risk.scored"
TOPIC_INTERVENTIONS = "interventions.events"
TOPIC_DLQ = "predelinquency.dlq"

#: Version stamped on every envelope header; bump on breaking schema changes.
SCHEMA_VERSION = "2.0"

DAY_MS = 86_400_000


@dataclass(frozen=True, slots=True)
class TopicSpec:
    """Immutable topic topology contract shared by migrator and workers."""

    name: str
    partitions: int
    retention_ms: int
    key_field: str = "customer_id"

    @property
    def retention_days(self) -> int:
        """Retention expressed in whole days."""
        return self.retention_ms // DAY_MS


TOPIC_SPECS: tuple[TopicSpec, ...] = (
    TopicSpec(name=TOPIC_TELEMETRY_RAW, partitions=6, retention_ms=7 * DAY_MS),
    TopicSpec(name=TOPIC_RISK_SCORED, partitions=6, retention_ms=7 * DAY_MS),
    TopicSpec(name=TOPIC_INTERVENTIONS, partitions=6, retention_ms=30 * DAY_MS),
    TopicSpec(name=TOPIC_DLQ, partitions=3, retention_ms=30 * DAY_MS),
)

TOPIC_SPEC_BY_NAME: dict[str, TopicSpec] = {spec.name: spec for spec in TOPIC_SPECS}
ALL_TOPICS: tuple[str, ...] = tuple(spec.name for spec in TOPIC_SPECS)

EVENT_TYPE_TELEMETRY = "telemetry.weekly.raw"
EVENT_TYPE_RISK_SCORED = "risk.scored"
EVENT_TYPE_INTERVENTION = "interventions.events"
EVENT_TYPE_DLQ = "predelinquency.dlq"

EnvelopeT = TypeVar("EnvelopeT", bound="KafkaEnvelope")


class KafkaEnvelope(BaseModel):
    """Common envelope every message carries (LLD §2.2)."""

    model_config = ConfigDict(extra="forbid")

    EVENT_TYPE: ClassVar[str] = "unknown"

    event_id: UUID = Field(default_factory=uuid4)
    correlation_id: str = Field(
        default_factory=lambda: str(uuid4()),
        min_length=1,
        max_length=128,
        description="Opaque trace token from the originating request or worker.",
    )

    @field_validator("event_id", mode="before")
    @classmethod
    def _normalise_event_id(cls, value: Any) -> Any:
        """Accept UUID objects or canonical UUID strings; reject anything else."""
        if isinstance(value, str):
            UUID(value)  # raises ValueError with a clear message
        return value

    @field_validator("correlation_id", mode="before")
    @classmethod
    def _normalise_correlation_id(cls, value: Any) -> Any:
        """Preserve opaque trace tokens; canonicalize UUIDs to strings."""
        if isinstance(value, UUID):
            return str(value)
        if isinstance(value, str):
            text = value.strip()
            if not text:
                raise ValueError("correlation_id must not be empty")
            return text
        raise ValueError("correlation_id must be a string or UUID")

    @property
    def event_type(self) -> str:
        """Stable ``event_type`` header value for this envelope class."""
        return self.EVENT_TYPE


class TelemetryEvent(KafkaEnvelope):
    """``telemetry.weekly.raw`` — one canonical customer-week record."""

    EVENT_TYPE: ClassVar[str] = EVENT_TYPE_TELEMETRY

    ingested_at: datetime = Field(default_factory=lambda: datetime.now(timezone.utc))
    record: TelemetryRecord46

    @field_validator("ingested_at")
    @classmethod
    def _tz_aware(cls, value: datetime) -> datetime:
        if value.tzinfo is None:
            raise ValueError("ingested_at must be timezone-aware (UTC)")
        return value

    @property
    def customer_id(self) -> str:
        """Kafka partition key."""
        return self.record.customer_id


class RiskScoredEvent(KafkaEnvelope):
    """``risk.scored`` — calibrated EWS output consumed by the agent worker."""

    EVENT_TYPE: ClassVar[str] = EVENT_TYPE_RISK_SCORED

    scored_at: datetime = Field(default_factory=lambda: datetime.now(timezone.utc))
    prediction_id: int | None = Field(default=None, ge=1)
    customer_id: str = Field(min_length=1, max_length=32)
    observation_week: date
    week_idx: int = Field(ge=0)
    risk_score: float = Field(ge=0.0, le=1.0)
    risk_tier: RiskTier
    lgb_prob: float = Field(ge=0.0, le=1.0)
    gru_prob: float = Field(ge=0.0, le=1.0)
    model_version: str = Field(min_length=1, max_length=64)
    top_factors: list[Attribution] = Field(default_factory=list)
    fired_rules: list[FiredRule] = Field(default_factory=list)

    @field_validator("scored_at")
    @classmethod
    def _tz_aware(cls, value: datetime) -> datetime:
        if value.tzinfo is None:
            raise ValueError("scored_at must be timezone-aware (UTC)")
        return value


class InterventionEvent(KafkaEnvelope):
    """``interventions.events`` — state-machine transition broadcast."""

    EVENT_TYPE: ClassVar[str] = EVENT_TYPE_INTERVENTION

    occurred_at: datetime = Field(default_factory=lambda: datetime.now(timezone.utc))
    intervention_id: int = Field(ge=1)
    customer_id: str = Field(min_length=1, max_length=32)
    observation_week: date
    status: InterventionStatus
    channel: Channel
    method: InterventionMethod | None = None
    actor_id: UUID | None = Field(
        default=None, description="Approver/rejecter user id; null for system transitions."
    )
    idempotency_key: str = Field(min_length=1, max_length=128)

    @field_validator("occurred_at")
    @classmethod
    def _tz_aware(cls, value: datetime) -> datetime:
        if value.tzinfo is None:
            raise ValueError("occurred_at must be timezone-aware (UTC)")
        return value


class DLQEnvelope(KafkaEnvelope):
    """``predelinquency.dlq`` — poisoned envelope plus failure forensics."""

    EVENT_TYPE: ClassVar[str] = EVENT_TYPE_DLQ

    failed_at: datetime = Field(default_factory=lambda: datetime.now(timezone.utc))
    source_topic: str = Field(min_length=1, max_length=128)
    partition: int = Field(ge=0)
    offset: int = Field(ge=0)
    retry_count: int = Field(ge=0)
    error_type: str = Field(min_length=1, max_length=200)
    error_message: str = Field(min_length=1, max_length=8000)
    raw_payload: str = Field(
        min_length=1,
        max_length=1_000_000,
        description="UTF-8 decoded original payload (invalid bytes use replacement).",
    )

    @field_validator("failed_at")
    @classmethod
    def _tz_aware(cls, value: datetime) -> datetime:
        if value.tzinfo is None:
            raise ValueError("failed_at must be timezone-aware (UTC)")
        return value


def kafka_headers(envelope: KafkaEnvelope) -> list[tuple[str, bytes]]:
    """Build the canonical Kafka headers for any envelope."""
    return [
        ("correlation_id", str(envelope.correlation_id).encode("utf-8")),
        ("schema_version", SCHEMA_VERSION.encode("utf-8")),
        ("event_type", envelope.event_type.encode("utf-8")),
    ]


def encode_envelope(envelope: KafkaEnvelope) -> bytes:
    """Serialize an envelope to compact UTF-8 JSON bytes."""
    return envelope.model_dump_json().encode("utf-8")


def decode_envelope(model: type[EnvelopeT], payload: bytes | str) -> EnvelopeT:
    """Validate raw Kafka bytes/JSON into a strongly typed envelope."""
    if isinstance(payload, bytes):
        payload = payload.decode("utf-8")
    return model.model_validate_json(payload)


def partition_key(customer_id: str) -> bytes:
    """Kafka partition key for every topic in the platform."""
    if not customer_id:
        raise ValueError("customer_id is required for Kafka partitioning")
    return customer_id.encode("utf-8")
