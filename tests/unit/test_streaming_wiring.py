from __future__ import annotations

import pytest

from src.agentic.executors.base import ExecutionResult
from src.streaming.ports import ExecutionAdapter, normalize_execution
from src.streaming.wiring import (
    _demo_contact_profile,
    _instantiate_executor,
    resolve_executors,
)


def test_resolve_executors_returns_instances_implementing_protocol() -> None:
    executors = resolve_executors()
    assert set(executors) == {"whatsapp", "email"}
    for executor in executors.values():
        assert not isinstance(executor, type)
        assert isinstance(executor, ExecutionAdapter)


@pytest.mark.asyncio
async def test_real_executor_accepts_protocol_kwargs_without_channel() -> None:
    executors = resolve_executors()
    result = await executors["email"].execute(
        intervention_id=1,
        customer_id="C00001",
        recipient="c00001@demo.earlysignal.local",
        message="hello",
        idempotency_key="idem-1",
    )
    assert isinstance(result, ExecutionResult)
    assert result.executed is False


def test_instantiate_executor_builds_zero_arg_class() -> None:
    class Fake:
        async def execute(self, **kwargs):  # pragma: no cover - contract only
            return kwargs

    instance = _instantiate_executor(Fake, "email")
    assert isinstance(instance, Fake)


def test_normalize_execution_surfaces_simulated_reason() -> None:
    view = normalize_execution(
        ExecutionResult(
            executed=False,
            status="SIMULATED",
            detail={"reason": "credentials missing"},
        )
    )
    assert view.status == "simulated"
    assert view.error == "credentials missing"
    assert view.executed is False


def test_demo_contact_profile_is_valid_and_deterministic() -> None:
    first = _demo_contact_profile("C00008")
    assert first == _demo_contact_profile("C00008")
    assert first["full_name"] == "Demo Customer C00008"
    assert first["phone_e164"].startswith("+9198")
    assert len(first["phone_e164"]) == 13
    assert first["email"].startswith("c00008@")


# ---------------------------------------------------------------------------
# Canonical adapter contracts and transaction ownership
# ---------------------------------------------------------------------------
class _FakeSession:
    def __init__(self) -> None:
        self.events: list[str] = []

    async def commit(self) -> None:
        self.events.append("commit")

    async def rollback(self) -> None:
        self.events.append("rollback")

    async def close(self) -> None:
        self.events.append("close")


def _patch_scope(monkeypatch, session: _FakeSession) -> None:
    from contextlib import asynccontextmanager

    from src.streaming import wiring

    @asynccontextmanager
    async def scope():
        yield session

    monkeypatch.setattr(wiring, "_session_scope", scope)


@pytest.mark.asyncio
async def test_score_persistence_commits_once_after_both_writes(monkeypatch) -> None:
    from types import SimpleNamespace

    from src.storage.postgres.repos import customers, predictions
    from src.streaming import wiring

    session = _FakeSession()
    _patch_scope(monkeypatch, session)
    calls: list[tuple[str, bool]] = []

    async def fake_customer_upsert(session, customer_id, profile=None, risk=None, commit=True):
        calls.append(("customer", commit))
        return {"customer_id": customer_id}

    async def fake_prediction_upsert(
        session,
        customer_id,
        observation_week,
        model_version,
        risk_score,
        risk_tier,
        *,
        commit=True,
        **kwargs,
    ):
        calls.append(("prediction", commit))
        return {"customer_id": customer_id, "model_version": model_version, **kwargs}

    monkeypatch.setattr(customers, "upsert_from_telemetry", fake_customer_upsert)
    monkeypatch.setattr(predictions, "upsert_prediction", fake_prediction_upsert)
    score = SimpleNamespace(
        risk_score=0.8,
        risk_tier="High",
        lgb_prob=0.7,
        gru_prob=0.9,
        model_version="m1",
        fired_rules=[],
        top_factors=[],
        attention_weights=[],
    )
    from datetime import date

    persisted = await wiring.PostgresScorePersistence().persist_score(
        customer_id="C00001",
        observation_week=date(2023, 5, 1),
        week_idx=0,
        record={"full_name": "Test", "shock_type": "income"},
        score=score,
    )
    assert calls == [("customer", False), ("prediction", False)]
    assert session.events == ["commit"]
    assert persisted["model_version"] == "m1"


@pytest.mark.asyncio
async def test_compliance_reader_uses_canonical_customer_accessors(monkeypatch) -> None:
    from src.storage.postgres.repos import customers
    from src.streaming import wiring

    session = _FakeSession()
    _patch_scope(monkeypatch, session)

    async def fake_get(session, customer_id):
        return {"customer_id": customer_id, "fraud_flag": True, "kyc_lapsed": 1}

    async def fake_flags(session, customer_id):
        return {"fraud_flag": True, "legal_npa_flag": False}

    async def forbidden_get(session, customer_id):  # pragma: no cover - must not run
        raise AssertionError("get_compliance_flags must not load the full customer row")

    monkeypatch.setattr(customers, "get", fake_get)
    monkeypatch.setattr(customers, "get_compliance_flags", fake_flags)

    reader = wiring.PostgresComplianceReader()
    context = await reader.get_customer_context("C00001")
    assert context["compliance_flags"] == {
        "fraud_flag": True,
        "legal_npa_flag": False,
        "existing_restructuring": False,
        "kyc_lapsed": True,
    }
    assert context["fraud_flag"] is True

    monkeypatch.setattr(customers, "get", forbidden_get)
    flags = await reader.get_compliance_flags("C00001")
    assert flags == {"fraud_flag": True, "legal_npa_flag": False}


@pytest.mark.asyncio
async def test_intervention_writer_transaction_boundaries_and_ordering(monkeypatch) -> None:
    from datetime import date

    from src.storage.postgres.repos import customers, interventions
    from src.streaming import wiring

    session = _FakeSession()
    _patch_scope(monkeypatch, session)
    calls: list[tuple[str, dict]] = []

    async def fake_hard_stop(
        session, customer_id, observation_week, reason, *, prediction_id=None, correlation_id=None, commit=True
    ):
        calls.append(("hard_stop", {"commit": commit, "reason": reason, "week": observation_week}))
        return {"id": 5, "status": "HARD_STOPPED"}

    async def fake_pending(session, customer_id, observation_week, *, commit=True, **kwargs):
        calls.append(("pending", {"commit": commit, **kwargs}))
        return {"id": 7, "status": "PENDING_APPROVAL"}, True

    async def fake_claim(session, intervention_id, *, commit=True):
        calls.append(("claim", {"commit": commit, "id": intervention_id}))
        return {
            "id": intervention_id,
            "customer_id": "C00002",
            "status": "IN_PROGRESS",
            "outreach_message": "We can help",
        }

    async def fake_get_customer(session, customer_id):
        session.events.append("customer_lookup")
        return {"customer_id": customer_id, "email": "c2@example.com", "phone_e164": "+91"}

    async def fake_mark_executed(session, intervention_id, *, provider_message_id=None, commit=True):
        calls.append(("executed", {"commit": commit, "provider": provider_message_id}))
        return {"id": intervention_id, "status": "EXECUTED"}

    async def fake_mark_failed(session, intervention_id, *, last_error, commit=True):
        calls.append(("failed", {"commit": commit, "error": last_error}))
        return {"id": intervention_id, "status": "FAILED"}

    monkeypatch.setattr(interventions, "create_hard_stop", fake_hard_stop)
    monkeypatch.setattr(interventions, "upsert_pending", fake_pending)
    monkeypatch.setattr(interventions, "claim_in_progress", fake_claim)
    monkeypatch.setattr(interventions, "mark_executed", fake_mark_executed)
    monkeypatch.setattr(interventions, "mark_failed", fake_mark_failed)
    monkeypatch.setattr(customers, "get", fake_get_customer)

    writer = wiring.PostgresInterventionWriter()
    await writer.record_hard_stop(
        customer_id="C00001",
        observation_week=date(2023, 5, 1),
        prediction_id=3,
        reason="Confirmed fraud flag",
        risk_score=0.9,
        risk_tier="High",
    )
    from src.streaming.ports import CaseView, PolicyView

    await writer.record_pending(
        customer_id="C00001",
        observation_week=date(2023, 5, 1),
        prediction_id=3,
        case=CaseView(graph_thread_id="t-1"),
        policy=PolicyView(
            channel="email",
            eligible_methods=["payment_holiday"],
            recommended_method="payment_holiday",
        ),
    )
    session.events.clear()
    outcome = await writer.begin_dispatch(
        intervention_id=7, idempotency_key="idem-1", channel="email"
    )
    # Recipient lookup must happen inside the claimed transaction before commit.
    assert session.events == ["customer_lookup", "commit"]
    await writer.mark_executed(intervention_id=7, provider_message_id="msg-1")
    await writer.mark_failed(intervention_id=7, error="provider down")

    assert outcome["status"] == "claimed"
    assert outcome["recipient"] == "c2@example.com"
    assert outcome["outreach_message"] == "We can help"
    # Every write passes commit=False; the adapter commits exactly once per call.
    assert [name for name, payload in calls if payload.get("commit") is False] == [
        "hard_stop",
        "pending",
        "claim",
        "executed",
        "failed",
    ]
    assert session.events == ["customer_lookup", "commit", "commit", "commit"]
    assert calls[1][1]["graph_thread_id"] == "t-1"
    assert calls[1][1]["recommended_method"] == "payment_holiday"


@pytest.mark.asyncio
async def test_begin_dispatch_duplicate_and_not_approved_paths(monkeypatch) -> None:
    from src.storage.postgres.repos import interventions
    from src.streaming import wiring

    session = _FakeSession()
    _patch_scope(monkeypatch, session)

    async def no_claim(session, intervention_id, *, commit=True):
        return None

    monkeypatch.setattr(interventions, "claim_in_progress", no_claim)
    writer = wiring.PostgresInterventionWriter()

    async def in_progress(session, intervention_id, commit=True):
        return {"id": intervention_id, "status": "IN_PROGRESS"}

    monkeypatch.setattr(interventions, "get_by_id", in_progress)
    assert await writer.begin_dispatch(
        intervention_id=1, idempotency_key="k", channel="email"
    ) == {"status": "duplicate"}
    assert session.events == []

    async def pending(session, intervention_id, commit=True):
        return {"id": intervention_id, "status": "PENDING_APPROVAL"}

    monkeypatch.setattr(interventions, "get_by_id", pending)
    assert await writer.begin_dispatch(
        intervention_id=1, idempotency_key="k", channel="email"
    ) == {"status": "not_approved"}
    assert session.events == []


@pytest.mark.asyncio
async def test_agentic_interventions_repo_commits_unwraps_and_returns_id(monkeypatch) -> None:
    from src.storage.postgres.repos import interventions
    from src.streaming import wiring

    session = _FakeSession()
    _patch_scope(monkeypatch, session)
    calls: list[tuple[str, bool]] = []

    async def fake_hard_stop(
        session, customer_id, observation_week, reason, *,
        prediction_id=None, correlation_id=None, commit=True,
    ):
        calls.append(("hard_stop", commit))
        return {"id": 11}

    async def fake_pending(session, customer_id, observation_week, *, commit=True, **kwargs):
        calls.append(("pending", commit))
        return {"id": 12}, True

    async def fake_approve(
        session, intervention_id, *, actor_id, actor_role, edited_message=None,
        correlation_id=None, commit=True,
    ):
        calls.append(("approve", commit))
        return {"id": intervention_id}

    async def fake_reject(
        session, intervention_id, *, actor_id, actor_role, rejection_reason,
        correlation_id=None, commit=True,
    ):
        calls.append(("reject", commit))
        return None

    monkeypatch.setattr(interventions, "create_hard_stop", fake_hard_stop)
    monkeypatch.setattr(interventions, "upsert_pending", fake_pending)
    monkeypatch.setattr(interventions, "approve", fake_approve)
    monkeypatch.setattr(interventions, "reject", fake_reject)

    repo = wiring.PostgresInterventionWriter()
    assert await repo.upsert_hard_stop(
        customer_id="C1", observation_week=None, prediction_id=1, hard_stop_reason="KYC"
    ) == 11
    assert await repo.upsert_pending_approval(
        customer_id="C1",
        observation_week=None,
        prediction_id=1,
        graph_thread_id="t",
        chosen_method="payment_holiday",
        eligible_methods=["payment_holiday"],
        channel="email",
    ) == 12
    assert await repo.mark_approved(1, approved_by=None, edited_message=None) is True
    assert await repo.mark_rejected(1, rejected_by=None, rejection_reason=None) is False
    assert calls == [
        ("hard_stop", False),
        ("pending", False),
        ("approve", False),
        ("reject", False),
    ]
    # No commit when a guarded transition returns None (nothing was written).
    assert session.events.count("commit") == 3


async def test_intervention_writer_rejects_missing_id_instead_of_fabricating(monkeypatch) -> None:
    from src.storage.postgres.repos import interventions
    from src.streaming import wiring

    session = _FakeSession()
    _patch_scope(monkeypatch, session)

    async def no_row(session, customer_id, observation_week, reason, **kwargs):
        return None

    monkeypatch.setattr(interventions, "create_hard_stop", no_row)
    writer = wiring.PostgresInterventionWriter()
    with pytest.raises(RuntimeError, match="returned no row id"):
        await writer.upsert_hard_stop(
            customer_id="C1", observation_week=None, prediction_id=1, hard_stop_reason="KYC"
        )
    assert session.events == []


def test_cassandra_adapter_adds_customer_id_without_mutating_record() -> None:
    import asyncio

    from src.streaming.wiring import CassandraFeatureStoreAdapter

    captured: list[dict] = []

    class Store:
        def upsert_weekly_snapshot(self, record):
            captured.append(dict(record))

    adapter = CassandraFeatureStoreAdapter(Store())
    original = {"week_idx": 3}
    asyncio.run(adapter.upsert_weekly_snapshot("C00009", original))
    assert captured == [{"week_idx": 3, "customer_id": "C00009"}]
    assert original == {"week_idx": 3}


def test_resolve_publisher_returns_canonical_redis_singleton() -> None:
    from src.storage.redis.client import RedisClient, get_redis
    from src.streaming.wiring import resolve_publisher

    publisher = resolve_publisher()
    assert isinstance(publisher, RedisClient)
    assert publisher is get_redis()
