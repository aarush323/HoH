"""Broker-free integration tests for the Early Signal Kafka worker tier.

These tests exercise the real worker implementations (``kafka_base``,
``scoring_worker``, ``agent_worker``, ``dispatch_worker``) against in-memory
fakes for Kafka, Cassandra, PostgreSQL, Redis and the agentic workflow. No live
broker or database is required, so the suite runs in CI before the polyglot
stack boots.

Covered guarantees:

* topic/event envelope serialization + header round-trips;
* poison-pill DLQ routing (three attempts, envelope fields, committed offset);
* manual offset semantics (no commit when the DLQ itself fails; seek back);
* retry-then-success behaviour with exponential backoff;
* correlation id propagation from headers into produced events;
* idempotent duplicate telemetry replay (single prediction row per
  customer/week/model version);
* agentic hard-stop bypass (no LangGraph call) and PENDING_APPROVAL emission;
* dispatch state machine transitions (APPROVED -> IN_PROGRESS -> EXECUTED /
  FAILED) with duplicate-event idempotency and voice-channel skip.
"""

from __future__ import annotations

import asyncio
import json
from dataclasses import dataclass, field
from datetime import date, datetime, timezone
from typing import Any, Mapping
from uuid import uuid4

import pytest

from src.core.logging import get_correlation_id
from src.core.utils import utcnow
from src.domain import events
from src.domain.events import (
    TOPIC_INTERVENTIONS,
    TOPIC_RISK_SCORED,
    TOPIC_TELEMETRY_RAW,
)
from src.streaming import kafka_base
from src.streaming.agent_worker import AgentWorker
from src.streaming.dispatch_worker import DispatchWorker
from src.streaming.kafka_base import (
    KafkaWorker,
    MessageContext,
    NonRetryableError,
    RetryPolicy,
    build_headers,
    decode_headers,
    serialize_value,
    topic_partition,
)
from src.streaming.ports import (
    normalize_case,
    normalize_claim,
    normalize_execution,
    normalize_policy,
    normalize_score,
)
from src.streaming.scoring_worker import ScoringWorker
from tests.support import make_worker_settings

pytestmark = pytest.mark.asyncio

SETTINGS = make_worker_settings()

# Correlation tokens are opaque end-to-end; workers also accept canonical UUIDs.
CORR = "11111111-1111-4111-8111-111111111111"
CORR_POISON = "22222222-2222-4222-8222-222222222222"
CORR_SCORE = "33333333-3333-4333-8333-333333333333"
CORR_AGENT = "44444444-4444-4444-8444-444444444444"
CORR_DISPATCH = "55555555-5555-4555-8555-555555555555"
ACTOR = "aaaaaaaa-aaaa-4aaa-8aaa-aaaaaaaaaaaa"
CORR_OPAQUE = "opaque/trace:42"


class NullLogger:
    """Silent structured logger with the structlog surface used by workers."""

    def bind(self, **_: Any) -> "NullLogger":
        return self

    def debug(self, *_: Any, **__: Any) -> None:
        return None

    def info(self, *_: Any, **__: Any) -> None:
        return None

    def warning(self, *_: Any, **__: Any) -> None:
        return None

    def error(self, *_: Any, **__: Any) -> None:
        return None

    def exception(self, *_: Any, **__: Any) -> None:
        return None


class FakeProducer:
    def __init__(self) -> None:
        self.sent: list[dict[str, Any]] = []
        self.started = False
        self.flushed = False
        self.stopped = False
        self.fail_send = False

    async def start(self) -> "FakeProducer":
        self.started = True
        return self

    async def send(
        self,
        topic: str,
        value: Any,
        key: Any = None,
        headers: Any = None,
    ) -> int:
        if self.fail_send:
            raise RuntimeError("producer unavailable")
        decoded_key = key.decode() if isinstance(key, bytes) else key
        self.sent.append(
            {
                "topic": topic,
                "value": value,
                "key": decoded_key,
                "headers": decode_headers(headers),
            }
        )
        return len(self.sent)

    async def flush(self) -> None:
        self.flushed = True

    async def stop(self) -> None:
        self.stopped = True

    def messages(self, topic: str) -> list[dict[str, Any]]:
        result = []
        for message in self.sent:
            if message["topic"] != topic:
                continue
            raw = message["value"]
            if isinstance(raw, bytes):
                raw = raw.decode()
            result.append(raw if isinstance(raw, dict) else json.loads(raw))
        return result

    def headers(self, topic: str) -> list[dict[str, str]]:
        return [m["headers"] for m in self.sent if m["topic"] == topic]


class FakeConsumer:
    def __init__(self, batches: list[dict[Any, list[Any]]] | None = None) -> None:
        self.batches = list(batches or [])
        self.commits: list[dict[Any, Any]] = []
        self.seeks: list[tuple[Any, int]] = []
        self.started = False
        self.stopped = False
        self.fail_commit = False

    async def start(self) -> None:
        self.started = True

    async def stop(self) -> None:
        self.stopped = True

    async def getmany(self, timeout_ms: int = 0, max_records: int = 1) -> dict[Any, list[Any]]:
        if self.batches:
            return self.batches.pop(0)
        await asyncio.sleep(0)
        return {}

    async def commit(self, offsets: Mapping[Any, Any]) -> None:
        if self.fail_commit:
            raise RuntimeError("commit failed")
        self.commits.append(dict(offsets))

    async def seek(self, tp: Any, offset: int) -> None:
        self.seeks.append((tp, offset))

    def committed_offsets(self) -> list[int]:
        return [entry.offset for commit in self.commits for entry in commit.values()]


class FakeMessage:
    def __init__(
        self,
        value: Any,
        *,
        topic: str = TOPIC_TELEMETRY_RAW,
        partition: int = 0,
        offset: int = 0,
        key: str | bytes | None = b"C00001",
        headers: Any = None,
        timestamp: int = 0,
    ) -> None:
        self.topic = topic
        self.partition = partition
        self.offset = offset
        self.key = key
        self.value = value if isinstance(value, bytes) else serialize_value(value)
        self.headers = headers or []
        self.timestamp = timestamp


def batch(*messages: FakeMessage) -> dict[Any, list[FakeMessage]]:
    grouped: dict[Any, list[FakeMessage]] = {}
    for message in messages:
        grouped.setdefault(
            topic_partition(message.topic, message.partition), []
        ).append(message)
    return grouped


def make_worker(cls: type[KafkaWorker], *, consumer=None, producer=None, **kwargs):
    return cls(
        consumer=consumer or FakeConsumer(),
        producer=producer or FakeProducer(),
        settings=SETTINGS,
        retry_policy=RetryPolicy(attempts=3, base_delay=0.0, max_delay=0.0),
        logger=NullLogger(),
        install_signal_handlers=False,
        **kwargs,
    )


class FailingWorker(KafkaWorker):
    name = "test-failing-worker"

    def __init__(self, error: Exception | None = None, **kwargs: Any) -> None:
        super().__init__(**kwargs)
        self.topics = (TOPIC_TELEMETRY_RAW,)
        self.group_id = "test-failing-group"
        self.calls = 0
        self.error = error or RuntimeError("poison pill")

    async def handle(self, ctx: MessageContext, value: Any) -> None:
        self.calls += 1
        raise self.error


class FlakyWorker(KafkaWorker):
    name = "test-flaky-worker"

    def __init__(self, failures: int = 2, **kwargs: Any) -> None:
        super().__init__(**kwargs)
        self.topics = (TOPIC_TELEMETRY_RAW,)
        self.group_id = "test-flaky-group"
        self.calls = 0
        self.failures = failures

    async def handle(self, ctx: MessageContext, value: Any) -> None:
        self.calls += 1
        if self.calls <= self.failures:
            raise RuntimeError(f"transient failure {self.calls}")


class CorrelationWorker(KafkaWorker):
    name = "test-correlation-worker"

    def __init__(self, **kwargs: Any) -> None:
        super().__init__(**kwargs)
        self.topics = (TOPIC_TELEMETRY_RAW,)
        self.group_id = "test-correlation-group"
        self.observed: list[str | None] = []

    async def handle(self, ctx: MessageContext, value: Any) -> None:
        correlation_id = get_correlation_id()
        self.observed.append(correlation_id)
        await self.send_event(
            "test.output", {"customer_id": ctx.customer_key, "seen": correlation_id}
        )


# ---------------------------------------------------------------------------
# Serialization / retry policy
# ---------------------------------------------------------------------------
async def test_event_envelope_and_header_roundtrip() -> None:
    from src.domain.schemas import TelemetryRecord46

    record = TelemetryRecord46.example_row()
    record.update(
        {
            "observation_week": "2023-05-01",
            "salary_drop_pct": 12.5,
            "external_shock_flag": 1,
            "shock_type": "none",
        }
    )
    event = events.TelemetryEvent(
        event_id=str(uuid4()),
        correlation_id=CORR,
        ingested_at=utcnow(),
        record=record,
    )
    payload = serialize_value(event)
    decoded = kafka_base.decode_value(payload)
    assert decoded["event_id"]
    assert decoded["record"]["customer_id"] == "C00001"
    assert decoded["record"]["observation_week"] == "2023-05-01"
    assert isinstance(decoded["ingested_at"], str)

    headers = build_headers(CORR, "telemetry.weekly", "1.0")
    assert decode_headers(headers) == {
        "correlation_id": CORR,
        "event_type": "telemetry.weekly",
        "schema_version": "1.0",
    }

    dlq = events.DLQEnvelope(
        event_id=str(uuid4()),
        correlation_id=CORR,
        failed_at=utcnow(),
        source_topic=TOPIC_TELEMETRY_RAW,
        partition=2,
        offset=99,
        retry_count=3,
        error_type="ValueError",
        error_message="bad payload",
        raw_payload=payload.decode(),
    )
    dlq_roundtrip = json.loads(serialize_value(dlq))
    assert dlq_roundtrip["partition"] == 2
    assert dlq_roundtrip["retry_count"] == 3
    assert dlq_roundtrip["source_topic"] == TOPIC_TELEMETRY_RAW

    risk = events.RiskScoredEvent(
        event_id=str(uuid4()),
        correlation_id=CORR,
        scored_at=utcnow(),
        prediction_id=42,
        customer_id="C00001",
        observation_week="2023-05-01",
        week_idx=17,
        risk_score=0.81,
        risk_tier="High",
        lgb_prob=0.79,
        gru_prob=0.83,
        model_version="ews-test",
        top_factors=[
            {
                "feature": "salary_drop_pct",
                "log_odds_contribution": 0.31,
                "rank": 1,
            }
        ],
        fired_rules=[
            {
                "rule_id": "RBI_EMI_BOUNCE",
                "rule_name": "EMI bounced this week",
                "severity": "medium",
            }
        ],
    )
    risk_roundtrip = json.loads(serialize_value(risk))
    assert risk_roundtrip["risk_tier"] == "High"
    assert risk_roundtrip["top_factors"][0]["feature"] == "salary_drop_pct"

    intervention = events.InterventionEvent(
        event_id=str(uuid4()),
        correlation_id=CORR,
        occurred_at=utcnow(),
        intervention_id=7,
        customer_id="C00001",
        observation_week="2023-05-01",
        status="APPROVED",
        channel="whatsapp",
        method="payment_holiday",
        actor_id=ACTOR,
        idempotency_key="idem-1",
    )
    intervention_roundtrip = json.loads(serialize_value(intervention))
    assert intervention_roundtrip["status"] == "APPROVED"
    assert intervention_roundtrip["channel"] == "whatsapp"


async def test_retry_policy_backoff_is_exponential() -> None:
    policy = RetryPolicy(attempts=3, base_delay=0.5, max_delay=10, jitter=False)
    assert [policy.delay_for(n) for n in (1, 2, 3)] == [0.5, 1.0, 2.0]
    assert policy.delay_for(50) == 10


# ---------------------------------------------------------------------------
# Manual commit + DLQ semantics
# ---------------------------------------------------------------------------
async def test_poison_pill_routes_to_dlq_and_commits_offset() -> None:
    message = FakeMessage(
        {"event_id": "evt-bad", "record": {"customer_id": "C00001"}},
        offset=4,
        headers=build_headers(CORR_POISON, "telemetry.weekly"),
    )
    consumer = FakeConsumer([batch(message)])
    producer = FakeProducer()
    worker = make_worker(
        FailingWorker,
        consumer=consumer,
        producer=producer,
        error=RuntimeError("handler exploded"),
    )
    await worker.start()
    await worker.poll_once()

    assert worker.calls == 3  # 3-attempt retry policy
    dlq_messages = producer.messages(SETTINGS.kafka_topic_dlq)
    assert len(dlq_messages) == 1
    envelope = dlq_messages[0]
    assert envelope["source_topic"] == TOPIC_TELEMETRY_RAW
    assert envelope["partition"] == 0
    assert envelope["offset"] == 4
    assert envelope["retry_count"] == 3
    assert envelope["error_type"] == "RuntimeError"
    assert envelope["error_message"] == "handler exploded"
    assert envelope["correlation_id"] == CORR_POISON
    assert "C00001" in envelope["raw_payload"]
    assert producer.headers(SETTINGS.kafka_topic_dlq)[0]["correlation_id"] == CORR_POISON

    # Poison pill must not stall the partition: offset+1 committed.
    assert consumer.committed_offsets() == [5]


async def test_no_commit_and_seek_when_dlq_publish_fails() -> None:
    message = FakeMessage({"bad": "payload"}, offset=11)
    consumer = FakeConsumer([batch(message)])
    producer = FakeProducer()
    producer.fail_send = True
    worker = make_worker(
        FailingWorker,
        consumer=consumer,
        producer=producer,
        error=NonRetryableError("deterministic poison"),
    )
    await worker.start()
    await worker.poll_once()

    assert worker.calls == 1  # non-retryable: immediate DLQ attempt
    assert consumer.commits == []  # never commit when DLQ publish failed
    assert len(consumer.seeks) == 1
    tp, offset = consumer.seeks[0]
    assert (tp.topic, tp.partition, offset) == (TOPIC_TELEMETRY_RAW, 0, 11)


async def test_transient_retry_succeeds_and_commits() -> None:
    message = FakeMessage({"event_id": "evt-ok"}, offset=2)
    consumer = FakeConsumer([batch(message)])
    producer = FakeProducer()
    worker = make_worker(FlakyWorker, consumer=consumer, producer=producer, failures=2)
    await worker.start()
    await worker.poll_once()

    assert worker.calls == 3
    assert producer.messages(SETTINGS.kafka_topic_dlq) == []
    assert consumer.committed_offsets() == [3]


async def test_correlation_id_propagates_from_headers_to_produced_events() -> None:
    message = FakeMessage(
        {"event_id": "evt-corr"},
        offset=0,
        headers=build_headers(CORR, "telemetry.weekly"),
    )
    consumer = FakeConsumer([batch(message)])
    producer = FakeProducer()
    worker = make_worker(CorrelationWorker, consumer=consumer, producer=producer)
    await worker.start()
    await worker.poll_once()

    assert worker.observed == [CORR]
    outbound = producer.messages("test.output")
    assert outbound == [{"customer_id": "C00001", "seen": CORR}]
    assert producer.headers("test.output")[0]["correlation_id"] == CORR


async def test_opaque_correlation_token_propagates_through_worker_and_headers() -> None:
    message = FakeMessage(
        {"event_id": "evt-corr-opaque"},
        offset=0,
        headers=build_headers(CORR_OPAQUE, "telemetry.weekly"),
    )
    consumer = FakeConsumer([batch(message)])
    producer = FakeProducer()
    worker = make_worker(CorrelationWorker, consumer=consumer, producer=producer)
    await worker.start()
    await worker.poll_once()

    assert worker.observed == [CORR_OPAQUE]
    outbound = producer.messages("test.output")
    assert outbound == [{"customer_id": "C00001", "seen": CORR_OPAQUE}]
    assert producer.headers("test.output")[0]["correlation_id"] == CORR_OPAQUE

# ---------------------------------------------------------------------------
# Scoring worker fakes
# ---------------------------------------------------------------------------
class FakeFeatureStore:
    def __init__(self) -> None:
        self.snapshots: dict[tuple[str, str], dict[str, Any]] = {}
        self.traces: list[tuple[str, Any, dict[str, Any]]] = []

    async def upsert_weekly_snapshot(
        self, customer_id: str, record: Mapping[str, Any]
    ) -> None:
        self.snapshots[(customer_id, str(record["observation_week"]))] = dict(record)

    async def fetch_latest_window(
        self, customer_id: str, up_to_week: Any | None = None, limit: int = 12
    ) -> list[dict[str, Any]]:
        cutoff = up_to_week.isoformat() if hasattr(up_to_week, "isoformat") else str(up_to_week)
        rows = [
            dict(record)
            for (cid, week), record in self.snapshots.items()
            if cid == customer_id and (up_to_week is None or week <= cutoff)
        ]
        rows.sort(key=lambda row: str(row["observation_week"]))
        return rows[-limit:]

    async def insert_score_trace(
        self, customer_id: str, observation_week: Any, trace: Mapping[str, Any]
    ) -> None:
        self.traces.append((customer_id, observation_week, dict(trace)))


class FakeScorer:
    def __init__(self) -> None:
        self.calls = 0
        self.last_history: Any = None

    def score_from_history(self, history: Any, explain_seq: bool = True) -> dict[str, Any]:
        self.calls += 1
        self.last_history = history
        assert len(history) >= 1
        return {
            "risk_score": 0.812,
            "risk_tier": "High",
            "lgb_prob": 0.79,
            "gru_prob": 0.834,
            "model_version": "ews-test-1",
            "top_factors": [
                {
                    "feature": "salary_drop_pct",
                    "log_odds_contribution": 0.31,
                    "rank": 1,
                },
                {
                    "feature": "auto_debit_failures",
                    "log_odds_contribution": 0.18,
                    "rank": 2,
                },
            ],
            "fired_rules": [
                {
                    "rule_id": "RBI_EMI_BOUNCE",
                    "rule_name": "EMI bounced this week",
                    "severity": "medium",
                }
            ],
            "attention_weights": [0.05, 0.1, 0.2, 0.65],
            "total_ms": 42.0,
            "trace": {
                "total_ms": 42.0,
                "stages": [{"stage": "cassandra_seek", "ms": 3.0}],
            },
        }


class FakePredictions:
    def __init__(self) -> None:
        self.rows: dict[tuple[str, str, str], dict[str, Any]] = {}
        self.calls = 0

    async def persist_score(
        self,
        *,
        customer_id: str,
        observation_week: Any,
        week_idx: int,
        record: Mapping[str, Any],
        score: Any,
        correlation_id: str | None = None,
    ) -> dict[str, Any]:
        self.calls += 1
        week = (
            observation_week.isoformat()
            if hasattr(observation_week, "isoformat")
            else str(observation_week)
        )
        key = (customer_id, week, score.model_version)
        existing = self.rows.get(key)
        if existing is not None:
            existing.update(
                {
                    "risk_score": score.risk_score,
                    "risk_tier": score.risk_tier,
                    "correlation_id": correlation_id,
                }
            )
            return {"prediction_id": existing["prediction_id"]}
        prediction_id = 100 + len(self.rows) + 1
        self.rows[key] = {
            "prediction_id": prediction_id,
            "customer_id": customer_id,
            "observation_week": week,
            "week_idx": week_idx,
            "risk_score": score.risk_score,
            "risk_tier": score.risk_tier,
            "top_factors": list(score.top_factors),
            "fired_rules": list(score.fired_rules),
            "correlation_id": correlation_id,
        }
        return {"prediction_id": prediction_id}


class FakePublisher:
    def __init__(self) -> None:
        self.events: list[tuple[str, dict[str, Any]]] = []

    async def publish(self, channel: str, payload: Mapping[str, Any]) -> None:
        self.events.append((channel, dict(payload)))


def telemetry_payload(
    customer_id: str = "C00001",
    week: str = "2023-05-01",
    **extra: Any,
) -> dict[str, Any]:
    from src.domain.schemas import TelemetryRecord46

    record = TelemetryRecord46.example_row()
    record["customer_id"] = customer_id
    record["observation_week"] = week
    record["salary_drop_pct"] = 22.4
    record["auto_debit_failures"] = 2
    record["external_shock_flag"] = 1
    record["shock_type"] = "job_loss"
    record.update(extra)
    event = events.TelemetryEvent(
        event_id=str(uuid4()),
        correlation_id=CORR_SCORE,
        ingested_at=utcnow(),
        record=record,
    )
    return json.loads(serialize_value(event))


def context(
    topic: str = TOPIC_TELEMETRY_RAW,
    *,
    correlation_id: str = CORR,
    key: str = "C00001",
    offset: int = 0,
) -> MessageContext:
    return MessageContext(
        topic=topic,
        partition=0,
        offset=offset,
        key=key,
        headers={"correlation_id": correlation_id},
        correlation_id=correlation_id,
    )


async def test_scoring_worker_duplicate_replay_is_idempotent() -> None:
    store = FakeFeatureStore()
    scorer = FakeScorer()
    predictions = FakePredictions()
    publisher = FakePublisher()
    producer = FakeProducer()
    worker = make_worker(
        ScoringWorker,
        producer=producer,
        feature_store=store,
        scorer=scorer,
        predictions=predictions,
        publisher=publisher,
    )
    payload = telemetry_payload()
    ctx = context(TOPIC_TELEMETRY_RAW, correlation_id=CORR_SCORE)

    await worker.handle(ctx, payload)
    await worker.handle(ctx, payload)  # at-least-once duplicate delivery

    assert scorer.calls == 2
    assert len(store.snapshots) == 1
    assert len(predictions.rows) == 1  # (customer, week, model_version) upsert
    assert len(store.traces) == 2
    row = next(iter(predictions.rows.values()))
    assert row["risk_score"] == pytest.approx(0.812)
    assert row["risk_tier"] == "High"
    assert row["prediction_id"] == 101

    risk_events = producer.messages(SETTINGS.kafka_topic_risk_scored)
    assert len(risk_events) == 2
    assert risk_events[0]["customer_id"] == "C00001"
    assert risk_events[0]["risk_tier"] == "High"
    assert risk_events[0]["prediction_id"] == 101
    assert risk_events[0]["fired_rules"][0]["rule_id"] == "RBI_EMI_BOUNCE"
    assert risk_events[0]["top_factors"][0]["feature"] == "salary_drop_pct"
    assert producer.headers(SETTINGS.kafka_topic_risk_scored)[0]["correlation_id"] == CORR_SCORE
    assert producer.sent[0]["key"] == "C00001"

    assert publisher.events and publisher.events[0][0] == SETTINGS.redis_sse_channel
    delta = publisher.events[0][1]
    assert delta["type"] == "risk_scored"
    assert delta["customer_id"] == "C00001"
    assert delta["prediction_id"] == 101
    trace = store.traces[0][2]
    assert trace["model_version"] == "ews-test-1"
    assert "cassandra_seek" in json.dumps(trace["stages"])


async def test_scoring_worker_invalid_json_is_dead_lettered() -> None:
    message = FakeMessage(b"{not-json", offset=8)
    consumer = FakeConsumer([batch(message)])
    producer = FakeProducer()
    store, scorer = FakeFeatureStore(), FakeScorer()
    worker = make_worker(
        ScoringWorker,
        consumer=consumer,
        producer=producer,
        feature_store=store,
        scorer=scorer,
        predictions=FakePredictions(),
        publisher=FakePublisher(),
    )
    await worker.start()
    await worker.poll_once()

    assert scorer.calls == 0
    envelopes = producer.messages(SETTINGS.kafka_topic_dlq)
    assert len(envelopes) == 1
    assert envelopes[0]["retry_count"] == 0
    assert envelopes[0]["error_type"] == "JSONDecodeError"
    assert envelopes[0]["offset"] == 8
    assert consumer.committed_offsets() == [9]


# ---------------------------------------------------------------------------
# Agent worker fakes
# ---------------------------------------------------------------------------
@dataclass
class FakeDecision:
    hard_stop: bool = False
    hard_stop_reason: str | None = None
    channel: str = "whatsapp"
    eligible_methods: list[str] = field(default_factory=lambda: ["payment_holiday"])
    recommended_method: str | None = "payment_holiday"
    monitor_only: bool = False


class FakeCompliance:
    def __init__(self, flags: Mapping[str, Any] | None = None) -> None:
        self.flags = dict(flags or {})
        self.calls: list[str] = []

    async def get_customer_context(self, customer_id: str) -> Mapping[str, Any]:
        self.calls.append(customer_id)
        return {
            **dict(self.flags),
            "compliance_flags": dict(self.flags),
            "product_type": "Auto_Loan",
            "account_vintage_months": 66,
            "missed_emi_count_rolling": 0,
            "full_name": "Test Customer",
            "phone_e164": "+919876543210",
            "email": "customer@example.com",
        }

    async def get_compliance_flags(self, customer_id: str) -> Mapping[str, Any]:
        context = await self.get_customer_context(customer_id)
        return dict(context["compliance_flags"])


class FakePolicy:
    def __init__(self, decision: FakeDecision | None = None) -> None:
        self.decision = decision or FakeDecision()
        self.calls: list[dict[str, Any]] = []

    async def evaluate(self, **kwargs: Any) -> FakeDecision:
        self.calls.append(dict(kwargs))
        return self.decision


class FakeWorkflow:
    def __init__(self, result: Mapping[str, Any] | None = None) -> None:
        self.result = dict(
            result
            or {
                "status": "PENDING_APPROVAL",
                "intervention_id": 77,
                "graph_thread_id": "case:C00001:2023-05-01",
                "case_summary": {"stress_type": "income_shock"},
            }
        )
        self.calls: list[dict[str, Any]] = []

    async def run_case(self, **kwargs: Any) -> dict[str, Any]:
        self.calls.append(dict(kwargs))
        return dict(self.result)


class FakeAgentInterventions:
    def __init__(self) -> None:
        self.hard_stops: list[dict[str, Any]] = []
        self.pending: list[dict[str, Any]] = []

    async def record_hard_stop(self, **kwargs: Any) -> dict[str, Any]:
        self.hard_stops.append(dict(kwargs))
        return {"intervention_id": 55}

    async def record_pending(self, **kwargs: Any) -> dict[str, Any]:
        self.pending.append(dict(kwargs))
        return {"intervention_id": 56}


def risk_payload(
    tier: str = "High",
    score: float = 0.82,
    fired_rules: list[str] | None = None,
    customer_id: str = "C00001",
) -> dict[str, Any]:
    rules = [
        {
            "rule_id": rule_id,
            "rule_name": rule_id.replace("_", " ").title(),
            "severity": "medium",
        }
        for rule_id in (["RBI_EMI_BOUNCE"] if fired_rules is None else fired_rules)
    ]
    event = events.RiskScoredEvent(
        event_id=str(uuid4()),
        correlation_id=CORR_AGENT,
        scored_at=utcnow(),
        prediction_id=101,
        customer_id=customer_id,
        observation_week="2023-05-01",
        week_idx=17,
        risk_score=score,
        risk_tier=tier,
        lgb_prob=0.79,
        gru_prob=0.84,
        model_version="ews-test-1",
        top_factors=[],
        fired_rules=rules,
    )
    return json.loads(serialize_value(event))


async def test_agent_worker_emits_pending_approval_and_sse() -> None:
    compliance = FakeCompliance({"fraud_flag": False, "kyc_lapsed": False})
    policy = FakePolicy(FakeDecision())
    workflow = FakeWorkflow()
    interventions = FakeAgentInterventions()
    publisher = FakePublisher()
    producer = FakeProducer()
    worker = make_worker(
        AgentWorker,
        producer=producer,
        compliance=compliance,
        policy=policy,
        workflow=workflow,
        interventions=interventions,
        publisher=publisher,
    )
    await worker.handle(context(TOPIC_RISK_SCORED), risk_payload())

    assert compliance.calls == ["C00001"]
    assert len(workflow.calls) == 1
    assert policy.calls[0]["compliance_flags"]["fraud_flag"] is False
    assert policy.calls[0]["risk_tier"] == "High"

    intervention_events = producer.messages(SETTINGS.kafka_topic_interventions)
    assert len(intervention_events) == 1
    assert intervention_events[0]["status"] == "PENDING_APPROVAL"
    assert intervention_events[0]["intervention_id"] == 77
    assert intervention_events[0]["channel"] == "whatsapp"
    assert intervention_events[0]["method"] == "payment_holiday"
    assert intervention_events[0]["idempotency_key"]
    assert producer.headers(SETTINGS.kafka_topic_interventions)[0]["event_type"] == events.EVENT_TYPE_INTERVENTION

    assert publisher.events[0][1]["type"] == "approval_created"
    assert publisher.events[0][1]["graph_thread_id"] == "case:C00001:2023-05-01"
    assert interventions.hard_stops == []


async def test_agent_worker_hard_stop_bypasses_workflow() -> None:
    compliance = FakeCompliance({"fraud_flag": True})
    policy = FakePolicy(
        FakeDecision(hard_stop=True, hard_stop_reason="Confirmed fraud flag")
    )
    workflow = FakeWorkflow()
    interventions = FakeAgentInterventions()
    publisher = FakePublisher()
    producer = FakeProducer()
    worker = make_worker(
        AgentWorker,
        producer=producer,
        compliance=compliance,
        policy=policy,
        workflow=workflow,
        interventions=interventions,
        publisher=publisher,
    )
    await worker.handle(context(TOPIC_RISK_SCORED), risk_payload(tier="High"))

    assert len(interventions.hard_stops) == 1
    assert interventions.hard_stops[0]["reason"] == "Confirmed fraud flag"
    assert workflow.calls == []  # deterministic gate short-circuits the LLM graph

    events = producer.messages(SETTINGS.kafka_topic_interventions)
    assert len(events) == 1
    assert events[0]["status"] == "HARD_STOPPED"
    assert events[0]["channel"] == "none"
    assert publisher.events[0][1]["type"] == "hard_stopped"


async def test_agent_worker_skips_low_tier_without_rules() -> None:
    workflow = FakeWorkflow()
    producer = FakeProducer()
    worker = make_worker(
        AgentWorker,
        producer=producer,
        compliance=FakeCompliance(),
        policy=FakePolicy(),
        workflow=workflow,
        interventions=FakeAgentInterventions(),
        publisher=FakePublisher(),
    )
    await worker.handle(
        context(TOPIC_RISK_SCORED),
        risk_payload(tier="Low", fired_rules=[]),
    )
    assert workflow.calls == []
    assert producer.messages(SETTINGS.kafka_topic_interventions) == []


# ---------------------------------------------------------------------------
# Dispatch worker fakes
# ---------------------------------------------------------------------------
class FakeDispatchStore:
    def __init__(self, status: str = "APPROVED") -> None:
        self.status: dict[str, str] = {"77": status}
        self.idempotency: set[tuple[str, str]] = set()
        self.errors: list[str] = []
        self.provider_ids: list[str | None] = []
        self.claims = 0

    async def begin_dispatch(
        self, *, intervention_id: Any, idempotency_key: str, channel: str
    ) -> Mapping[str, Any]:
        self.claims += 1
        key = str(intervention_id)
        current = self.status.get(key)
        if current is None:
            return {"status": "missing"}
        if current in {"IN_PROGRESS", "EXECUTED"}:
            if (key, idempotency_key) in self.idempotency:
                return {"status": "duplicate"}
            return {"status": "not_approved"}
        if current != "APPROVED":
            return {"status": "not_approved"}
        self.status[key] = "IN_PROGRESS"
        self.idempotency.add((key, idempotency_key))
        return {
            "status": "claimed",
            "outreach_message": "Hi, we can help.",
            "recipient": "+919876543210",
        }

    async def mark_executed(
        self, *, intervention_id: Any, provider_message_id: str | None
    ) -> None:
        self.status[str(intervention_id)] = "EXECUTED"
        self.provider_ids.append(provider_message_id)

    async def mark_failed(self, *, intervention_id: Any, error: str) -> None:
        self.status[str(intervention_id)] = "FAILED"
        self.errors.append(error)


class FakeExecutor:
    def __init__(
        self,
        executed: bool = True,
        error: str | None = None,
        provider_message_id: str = "SM-provider-1",
    ) -> None:
        self.executed = executed
        self.error = error
        self.provider_message_id = provider_message_id
        self.calls: list[dict[str, Any]] = []

    async def execute(self, **kwargs: Any) -> dict[str, Any]:
        self.calls.append(dict(kwargs))
        return {
            "executed": self.executed,
            "provider_message_id": self.provider_message_id if self.executed else None,
            "error": self.error,
            "status": "executed" if self.executed else "failed",
        }


def intervention_payload(
    status: str = "APPROVED",
    channel: str = "whatsapp",
    intervention_id: int = 77,
    idempotency_key: str = "idem-dispatch-1",
    customer_id: str = "C00001",
) -> dict[str, Any]:
    event = events.InterventionEvent(
        event_id=str(uuid4()),
        correlation_id=CORR_DISPATCH,
        occurred_at=utcnow(),
        intervention_id=intervention_id,
        customer_id=customer_id,
        observation_week="2023-05-01",
        status=status,
        channel=channel,
        method="payment_holiday",
        actor_id=ACTOR,
        idempotency_key=idempotency_key,
    )
    return json.loads(serialize_value(event))


async def test_dispatch_worker_transitions_approved_to_executed_once() -> None:
    store = FakeDispatchStore("APPROVED")
    executor = FakeExecutor(executed=True)
    publisher = FakePublisher()
    producer = FakeProducer()
    worker = make_worker(
        DispatchWorker,
        producer=producer,
        interventions=store,
        executors={"whatsapp": executor},
        publisher=publisher,
    )
    payload = intervention_payload()

    await worker.handle(context(TOPIC_INTERVENTIONS), payload)
    assert store.status["77"] == "EXECUTED"
    assert len(executor.calls) == 1
    assert executor.calls[0]["idempotency_key"] == "idem-dispatch-1"
    assert executor.calls[0]["message"] == "Hi, we can help."
    assert executor.calls[0]["recipient"] == "+919876543210"
    assert store.provider_ids == ["SM-provider-1"]
    assert publisher.events[0][1]["type"] == "intervention_executed"

    # Duplicate delivery of the same approved event must be a no-op.
    await worker.handle(context(TOPIC_INTERVENTIONS), payload)
    assert len(executor.calls) == 1
    assert store.status["77"] == "EXECUTED"
    assert len(publisher.events) == 1


async def test_dispatch_worker_marks_failed_when_executor_declines() -> None:
    store = FakeDispatchStore("APPROVED")
    executor = FakeExecutor(executed=False, error="provider timeout")
    publisher = FakePublisher()
    worker = make_worker(
        DispatchWorker,
        producer=FakeProducer(),
        interventions=store,
        executors={"email": executor},
        publisher=publisher,
    )
    await worker.handle(
        context(TOPIC_INTERVENTIONS),
        intervention_payload(channel="email"),
    )

    assert store.status["77"] == "FAILED"
    assert store.errors == ["provider timeout"]
    assert publisher.events[0][1]["type"] == "intervention_failed"
    assert publisher.events[0][1]["error"] == "provider timeout"


async def test_dispatch_worker_skips_voice_and_non_approved_events() -> None:
    store = FakeDispatchStore("APPROVED")
    executor = FakeExecutor()
    worker = make_worker(
        DispatchWorker,
        producer=FakeProducer(),
        interventions=store,
        executors={"whatsapp": executor},
        publisher=FakePublisher(),
    )
    await worker.handle(
        context(TOPIC_INTERVENTIONS),
        intervention_payload(channel="voice"),
    )
    await worker.handle(
        context(TOPIC_INTERVENTIONS),
        intervention_payload(status="PENDING_APPROVAL"),
    )
    assert store.claims == 0
    assert executor.calls == []
    assert store.status["77"] == "APPROVED"


async def test_contract_normalisers_accept_domain_objects() -> None:
    score = normalize_score(
        {
            "calibrated_probability": 0.73,
            "tier": "MEDIUM",
            "model_ver": "m1",
            "drivers": [{"feature": "x", "contribution": 0.2}],
            "rules_fired": ["R1"],
        }
    )
    assert score.risk_score == pytest.approx(0.73)
    assert score.risk_tier == "Medium"
    assert score.model_version == "m1"
    assert score.fired_rules == ["R1"]

    policy = normalize_policy(
        {
            "hard_stopped": True,
            "reason": "Account under legal/NPA proceedings",
            "channel": "NONE",
        }
    )
    assert policy.hard_stop is True
    assert policy.monitor_only is True

    case = normalize_case(
        {"status": "PENDING_APPROVAL", "id": 9, "thread_id": "t-1"}
    )
    assert case.intervention_id == 9
    assert case.graph_thread_id == "t-1"

    execution = normalize_execution({"success": True, "sid": "SID-9"})
    assert execution.executed is True
    assert execution.provider_message_id == "SID-9"

    assert normalize_claim({"status": "in_progress"}) == "claimed"
    assert normalize_claim({"status": "duplicate"}) == "duplicate"
    assert normalize_claim({"status": "not_approved"}) == "not_approved"
    assert normalize_claim(True) == "claimed"
    assert normalize_claim(False) == "duplicate"



# ---------------------------------------------------------------------------
# Production wiring adapters against the real domain contracts
# ---------------------------------------------------------------------------
async def test_policy_adapter_uses_real_policy_engine_hard_stop() -> None:
    from src.domain.policy import policy_engine
    from src.streaming.wiring import PolicyEngineAdapter

    adapter = PolicyEngineAdapter(policy_engine)
    decision = normalize_policy(
        await adapter.evaluate(
            customer_id="C00001",
            risk_tier="High",
            risk_score=0.87,
            fired_rules=[],
            compliance_flags={"fraud_flag": True},
            observation_week=date(2023, 5, 1),
            product_type="Auto_Loan",
            account_vintage_months=66,
            missed_emi_count_rolling=0,
        )
    )
    assert decision.hard_stop is True
    assert decision.hard_stop_reason == "Confirmed fraud flag"
    assert decision.channel == "none"
    assert decision.eligible_methods == []


async def test_agent_worker_end_to_end_with_real_policy_engine() -> None:
    from src.domain.policy import policy_engine
    from src.streaming.wiring import AgenticCaseWorkflowAdapter, PolicyEngineAdapter

    class RecordingWorkflow:
        def __init__(self) -> None:
            self.payload: dict[str, Any] | None = None

        async def run_case(self, payload: dict[str, Any]) -> dict[str, Any]:
            self.payload = dict(payload)
            return {
                "status": "PENDING_APPROVAL",
                "intervention_id": 91,
                "graph_thread_id": payload["graph_thread_id"],
            }

    workflow = RecordingWorkflow()
    producer = FakeProducer()
    publisher = FakePublisher()
    worker = make_worker(
        AgentWorker,
        producer=producer,
        compliance=FakeCompliance({"fraud_flag": True}),
        policy=PolicyEngineAdapter(policy_engine),
        workflow=AgenticCaseWorkflowAdapter(workflow),
        interventions=FakeAgentInterventions(),
        publisher=publisher,
    )
    await worker.handle(context(TOPIC_RISK_SCORED), risk_payload(tier="High"))

    # Real PolicyEngine hard-stop: the workflow must never be invoked.
    assert workflow.payload is None
    events = producer.messages(SETTINGS.kafka_topic_interventions)
    assert events and events[0]["status"] == "HARD_STOPPED"


async def test_agent_worker_real_policy_flows_into_workflow_payload() -> None:
    from src.domain.policy import policy_engine
    from src.streaming.wiring import AgenticCaseWorkflowAdapter, PolicyEngineAdapter

    class RecordingWorkflow:
        def __init__(self) -> None:
            self.payload: dict[str, Any] | None = None

        async def run_case(self, payload: dict[str, Any]) -> dict[str, Any]:
            self.payload = dict(payload)
            return {
                "status": "PENDING_APPROVAL",
                "intervention_id": 91,
                "graph_thread_id": payload["graph_thread_id"],
            }

    workflow = RecordingWorkflow()
    producer = FakeProducer()
    worker = make_worker(
        AgentWorker,
        producer=producer,
        compliance=FakeCompliance({}),
        policy=PolicyEngineAdapter(policy_engine),
        workflow=AgenticCaseWorkflowAdapter(workflow),
        interventions=FakeAgentInterventions(),
        publisher=FakePublisher(),
    )
    await worker.handle(context(TOPIC_RISK_SCORED), risk_payload(tier="High"))

    assert workflow.payload is not None
    payload = workflow.payload
    assert payload["customer_id"] == "C00001"
    assert payload["product_type"] == "Auto_Loan"
    assert payload["account_vintage_months"] == 66
    assert payload["graph_thread_id"].startswith("case:C00001:")
    assert payload["compliance_flags"] == {
        "fraud_flag": False,
        "legal_npa_flag": False,
        "existing_restructuring": False,
        "kyc_lapsed": False,
    }
    assert payload["fired_rules"][0]["rule_id"] == "RBI_EMI_BOUNCE"
    events = producer.messages(SETTINGS.kafka_topic_interventions)
    assert events[0]["status"] == "PENDING_APPROVAL"
    assert events[0]["intervention_id"] == 91


async def test_cassandra_adapter_maps_real_store_signatures() -> None:
    from src.streaming.wiring import CassandraFeatureStoreAdapter

    class ExactCassandraStore:
        def __init__(self) -> None:
            self.snapshots: list[dict[str, Any]] = []
            self.traces: list[dict[str, Any]] = []

        def upsert_weekly_snapshot(self, record: dict) -> None:
            self.snapshots.append(dict(record))

        def fetch_latest_window(self, customer_id: str, up_to_week=None, limit: int = 12):
            return []

        def insert_score_trace(
            self,
            customer_id: str,
            observation_week,
            scored_at,
            model_version: str,
            total_ms: float,
            stages,
            attention_weights,
        ) -> None:
            self.traces.append(
                {
                    "customer_id": customer_id,
                    "observation_week": observation_week,
                    "model_version": model_version,
                    "stages": stages,
                    "attention_weights": attention_weights,
                }
            )

    store = ExactCassandraStore()
    adapter = CassandraFeatureStoreAdapter(store)
    await adapter.upsert_weekly_snapshot("C00001", {"customer_id": "C00001", "week_idx": 0})
    await adapter.insert_score_trace(
        "C00001",
        date(2023, 5, 1),
        {
            "scored_at": utcnow(),
            "model_version": "m1",
            "total_ms": 12.5,
            "stages": [{"stage": "cassandra_seek"}],
            "attention_weights": [0.2, 0.8],
        },
    )
    assert store.snapshots == [{"customer_id": "C00001", "week_idx": 0}]
    assert store.traces[0]["model_version"] == "m1"
    assert store.traces[0]["stages"] == [{"stage": "cassandra_seek"}]


# ---------------------------------------------------------------------------
# Poll-loop fault tolerance: backoff, degraded health, consumer reconnect
# ---------------------------------------------------------------------------
class ScriptedPollConsumer(FakeConsumer):
    def __init__(
        self,
        batches: list[dict[Any, list[Any]]] | None = None,
        *,
        failures_before_success: int = 0,
        always_fail: bool = False,
    ) -> None:
        super().__init__(batches)
        self.failures_before_success = failures_before_success
        self.always_fail = always_fail
        self.poll_attempts = 0

    async def getmany(
        self, timeout_ms: int = 0, max_records: int = 1
    ) -> dict[Any, list[Any]]:
        self.poll_attempts += 1
        if self.always_fail:
            raise ConnectionError("broker unavailable")
        if self.failures_before_success > 0:
            self.failures_before_success -= 1
            raise ConnectionError("transient poll failure")
        return await super().getmany(timeout_ms=timeout_ms, max_records=max_records)


class PollLoopWorker(KafkaWorker):
    name = "test-poll-loop-worker"

    def __init__(self, **kwargs: Any) -> None:
        super().__init__(**kwargs)
        self.topics = (TOPIC_TELEMETRY_RAW,)
        self.group_id = "test-poll-loop-group"
        self.handled_offsets: list[int] = []
        self.scripted: list[Any] = list(kwargs.pop("scripted_consumers", []))

    async def handle(self, ctx: MessageContext, value: Any) -> None:
        self.handled_offsets.append(ctx.offset)


class OwnedConsumerWorker(PollLoopWorker):
    def __init__(self, consumers: list[Any], **kwargs: Any) -> None:
        super().__init__(**kwargs)
        self._consumers = list(consumers)
        self.builds = 0

    def _build_consumer(self) -> Any:
        self.builds += 1
        return self._consumers.pop(0)


async def _wait_until(predicate, timeout: float = 2.0) -> None:
    deadline = asyncio.get_running_loop().time() + timeout
    while asyncio.get_running_loop().time() < deadline:
        if predicate():
            return
        await asyncio.sleep(0.01)
    raise AssertionError("condition not met before timeout")


async def test_worker_poll_failures_back_off_then_recover_and_consume() -> None:
    message = FakeMessage({"event_id": "evt-recovered"}, offset=6)
    consumer = ScriptedPollConsumer([batch(message)], failures_before_success=2)
    producer = FakeProducer()
    settings = make_worker_settings(
        kafka_poll_error_backoff_ms=10,
        kafka_poll_error_max_backoff_ms=10,
        kafka_consumer_reconnect_failures=10,
    )
    worker = PollLoopWorker(
        consumer=consumer,
        producer=producer,
        settings=settings,
        retry_policy=RetryPolicy(attempts=3, base_delay=0.0, max_delay=0.0),
        logger=NullLogger(),
        install_signal_handlers=False,
    )
    task = asyncio.create_task(worker.run())
    try:
        await _wait_until(
            lambda: worker.handled_offsets == [6]
            and worker.health_snapshot()["consecutive_poll_failures"] == 0
        )
        snapshot = worker.health_snapshot()
        assert snapshot["status"] == "ok"
        assert snapshot["ready"] is True
        assert snapshot["poll_failures"] == 2
        assert snapshot["consecutive_poll_failures"] == 0
        assert snapshot["last_poll_error_type"] == "ConnectionError"
        assert snapshot["consumer_reconnects"] == 0
        assert consumer.committed_offsets() == [7]
    finally:
        worker.request_stop()
        await asyncio.wait_for(task, timeout=2)
    assert consumer.stopped is True


async def test_worker_recreates_owned_consumer_after_threshold_failures() -> None:
    message = FakeMessage({"event_id": "evt-after-reconnect"}, offset=9)
    first = ScriptedPollConsumer(always_fail=True)
    second = ScriptedPollConsumer([batch(message)])
    producer = FakeProducer()
    settings = make_worker_settings(
        kafka_poll_error_backoff_ms=10,
        kafka_poll_error_max_backoff_ms=10,
        kafka_consumer_reconnect_failures=2,
    )
    worker = OwnedConsumerWorker(
        [first, second],
        producer=producer,
        settings=settings,
        retry_policy=RetryPolicy(attempts=3, base_delay=0.0, max_delay=0.0),
        logger=NullLogger(),
        install_signal_handlers=False,
    )
    task = asyncio.create_task(worker.run())
    try:
        await _wait_until(
            lambda: worker.handled_offsets == [9]
            and worker.health_snapshot()["consumer_reconnects"] == 1
        )
        snapshot = worker.health_snapshot()
        assert snapshot["status"] == "ok"
        assert snapshot["poll_failures"] == 2
        assert snapshot["consumer_reconnects"] == 1
        assert worker.builds == 2
        assert first.stopped is True
        assert second.started is True
        assert second.committed_offsets() == [10]
    finally:
        worker.request_stop()
        await asyncio.wait_for(task, timeout=2)


async def test_worker_health_server_separates_liveness_from_readiness() -> None:
    class StubWorker:
        def __init__(self) -> None:
            self.log = NullLogger()
            self.status = "degraded"

        def health_snapshot(self) -> dict[str, Any]:
            return {"status": self.status, "ready": self.status == "ok"}

    stub = StubWorker()
    server = kafka_base.HealthServer(stub, 0, host="127.0.0.1")  # type: ignore[arg-type]
    await server.start()

    async def request(path: str) -> str:
        reader, writer = await asyncio.open_connection("127.0.0.1", server.port)
        writer.write(
            f"GET {path} HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n".encode()
        )
        await writer.drain()
        raw = await asyncio.wait_for(reader.read(), timeout=2)
        writer.close()
        await writer.wait_closed()
        return raw.decode("utf-8").splitlines()[0]

    try:
        assert "200" in await request("/health")
        assert "503" in await request("/ready")
        assert "503" in await request("/readyz")
        stub.status = "ok"
        assert "200" in await request("/ready")
        assert "200" in await request("/healthz")
    finally:
        await server.stop()
