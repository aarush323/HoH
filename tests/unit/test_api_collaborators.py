"""Focused contracts for canonical API collaborators (Batch 007 / API-003)."""

from __future__ import annotations

import asyncio
import importlib.util
import json
import threading

import pytest

from src.api.adapters import DashboardAdapter, GraphAdapter
from src.api.events import publish_json
from src.api.scoring import fetch_history, normalise_score, score_with_overrides
from src.api.sse import SSEHub

_HAS_PANDAS = importlib.util.find_spec("pandas") is not None


def test_sync_scorer_and_cassandra_offload_off_the_event_loop() -> None:
    loop_thread = threading.get_ident()
    seen: dict[str, object] = {}

    class SyncScorer:
        def score_from_history(
            self,
            hist_df=None,
            *,
            overrides=None,
            explain_seq=False,
            customer_id=None,
            observation_week=None,
        ):
            seen["scorer_thread"] = threading.get_ident()
            seen["overrides"] = overrides
            seen["customer_id"] = customer_id
            seen["observation_week"] = observation_week
            return {
                "risk_score": 0.42,
                "risk_tier": "HIGH",
                "lgb_prob": 0.40,
                "gru_prob": 0.44,
                "model_version": "ews-v2",
                "top_factors": [
                    {"feature": "emi_to_income_ratio", "log_odds_contribution": 0.9}
                ],
                "total_ms": 12.5,
                "observation_week": observation_week,
                "customer_id": customer_id,
            }

    class SyncCassandra:
        def fetch_latest_window(self, customer_id, *, up_to_week=None, limit=12):
            seen["cassandra_thread"] = threading.get_ident()
            return [{"customer_id": customer_id, "observation_week": up_to_week}]

    async def scenario():
        history = await fetch_history(
            SyncCassandra(), "C-1", up_to_week="2026-01-05", limit=4
        )
        score = await score_with_overrides(
            SyncScorer(),
            customer_id="C-1",
            observation_week="2026-01-05",
            history=history,
            overrides={"emi_to_income_ratio": 0.3},
            explain_seq=True,
        )
        return history, score

    history, score = asyncio.run(scenario())

    assert seen["cassandra_thread"] != loop_thread
    assert seen["scorer_thread"] != loop_thread
    assert seen["overrides"] == {"emi_to_income_ratio": 0.3}
    assert seen["customer_id"] == "C-1"
    assert seen["observation_week"] == __import__("datetime").date(2026, 1, 5)
    assert history == [{"customer_id": "C-1", "observation_week": "2026-01-05"}]
    assert score["risk_score"] == 0.42
    assert score["risk_tier"] == "HIGH"
    assert score["latency_ms"] == 12.5
    assert score["top_factors"] == [
        {"feature": "emi_to_income_ratio", "log_odds_contribution": 0.9}
    ]


@pytest.mark.skipif(not _HAS_PANDAS, reason="pandas is required for DataFrame scoring")
def test_score_with_overrides_keeps_pandas_dataframe_input() -> None:
    import pandas as pd

    captured: dict[str, object] = {}

    class AsyncScorer:
        async def score_from_history(self, hist_df=None, **kwargs):
            captured["is_frame"] = isinstance(hist_df, pd.DataFrame)
            captured["rows"] = len(hist_df)
            return {"risk_score": 0.2, "risk_tier": "LOW", "total_ms": 1.0}

    result = asyncio.run(
        score_with_overrides(
            AsyncScorer(),
            customer_id="C-2",
            observation_week="2026-01-05",
            history=[{"observation_week": "2026-01-05", "x": 1}],
        )
    )
    assert captured == {"is_frame": True, "rows": 1}
    assert result["risk_score"] == 0.2
    assert result["risk_tier"] == "LOW"


def test_normalise_score_copies_extra_keys_without_mutating_shape() -> None:
    result = normalise_score(
        {
            "risk_score": "0.7",
            "risk_tier": "MEDIUM",
            "total_ms": "3.5",
            "custom_metric": 9,
        }
    )
    assert result["risk_score"] == 0.7
    assert result["latency_ms"] == 3.5
    assert result["custom_metric"] == 9
    assert result["fired_rules"] == []


def test_graph_adapter_uses_canonical_workflow_contract() -> None:
    calls: list[object] = []

    class Workflow:
        async def ensure_graph(self) -> None:
            calls.append("ensure")

        async def resume_case(self, thread_id: str, decision):
            calls.append(("resume", thread_id, decision))
            return {"status": "resumed", "thread_id": thread_id}

        async def aclose(self) -> None:
            calls.append("close")

    async def scenario():
        adapter = GraphAdapter(workflow=Workflow())
        ready = await adapter.ready()
        resumed = await adapter.resume_case(123, {"decision": "APPROVED"})
        await adapter.aclose()
        await adapter.aclose()
        return ready, resumed, adapter._obj

    ready, resumed, remaining = asyncio.run(scenario())
    assert ready == {"ok": True, "detail": "workflow compiled"}
    assert resumed == {"status": "resumed", "thread_id": "123"}
    assert remaining is None
    assert calls == ["ensure", ("resume", "123", {"decision": "APPROVED"}), "close"]


def test_graph_adapter_readiness_reports_compile_failure() -> None:
    class BrokenWorkflow:
        async def ensure_graph(self) -> None:
            raise RuntimeError("bad checkpointer")

    async def scenario():
        adapter = GraphAdapter(workflow=BrokenWorkflow())
        return await adapter.ready()

    ready = asyncio.run(scenario())
    assert ready == {"ok": False, "detail": "RuntimeError: bad checkpointer"}


def test_dashboard_adapter_normalises_shock_counts() -> None:
    class Repo:
        async def shock_breakdown(self, _session):
            return [
                {"geography_zone": "NORTH", "count": 6},
                {"geography_zone": "SOUTH", "count": 4},
            ]

    class Adapter(DashboardAdapter):
        def _repo(self):
            return Repo()

        async def _run(self, operation, *, write=False):
            return await operation(None)

    result = asyncio.run(Adapter().shocks())
    assert result["by_geography"] == [
        {"geography_zone": "NORTH", "customers": 6},
        {"geography_zone": "SOUTH", "customers": 4},
    ]
    assert result["total_shocked_customers"] == 10


def test_publish_json_sends_canonical_kafka_envelope() -> None:
    captures: list[dict[str, object]] = []

    class Producer:
        async def send(self, topic, *, value=None, key=None, headers=None):
            captures.append(
                {"topic": topic, "value": value, "key": key, "headers": headers}
            )

    published = asyncio.run(
        publish_json(
            Producer(),
            "interventions.events",
            {"event": "approved"},
            key="thread-1",
            headers=[("x-correlation-id", b"abc")],
        )
    )
    assert published is True
    assert captures == [
        {
            "topic": "interventions.events",
            "value": b'{"event":"approved"}',
            "key": b"thread-1",
            "headers": [("x-correlation-id", b"abc")],
        }
    ]


def _sse_frame_payload(frame: str) -> dict:
    data_lines = [
        line[len("data:"):].strip()
        for line in frame.splitlines()
        if line.startswith("data:")
    ]
    return json.loads("\n".join(data_lines))


def test_sse_hub_uses_canonical_redis_subscribe_listen_publish() -> None:
    async def scenario():
        started = asyncio.Event()
        messages: asyncio.Queue = asyncio.Queue()

        class PubSub:
            async def listen(self):
                while True:
                    message = await messages.get()
                    yield message

        class Subscription:
            def __init__(self, pubsub):
                self._pubsub = pubsub

            async def __aenter__(self):
                started.set()
                return self._pubsub

            async def __aexit__(self, *_exc):
                return False

        class Redis:
            def __init__(self):
                self.pubsub = PubSub()
                self.subscribed: list[str] = []
                self.published: list[tuple[str, str]] = []

            def subscribe(self, channel):
                self.subscribed.append(channel)
                return Subscription(self.pubsub)

            async def publish(self, channel, payload):
                self.published.append((channel, payload))
                return 1

        redis = Redis()
        hub = SSEHub(redis_client=redis, heartbeat_seconds=0.5)
        client = hub.register()
        assert await hub.start() is True
        await asyncio.wait_for(started.wait(), timeout=1)
        await messages.put(
            {
                "type": "message",
                "data": json.dumps({"type": "risk_scored", "customer_id": "C-1"}),
            }
        )
        received = await asyncio.wait_for(client.queue.get(), timeout=1)
        assert _sse_frame_payload(received) == {
            "type": "risk_scored",
            "customer_id": "C-1",
        }
        assert await hub.publish({"type": "local"}) is True
        local = await asyncio.wait_for(client.queue.get(), timeout=1)
        assert _sse_frame_payload(local) == {"type": "local"}
        await hub.stop()
        return redis, hub.channel

    redis, channel = asyncio.run(scenario())
    assert redis.subscribed == [channel]
    assert redis.published and redis.published[0][0] == channel
    assert json.loads(redis.published[0][1]) == {"type": "local"}
