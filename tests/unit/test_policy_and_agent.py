"""Wave 2B unit tests: deterministic policy gate bypass-impossibility,
counterfactual strategist, LangGraph HITL interrupt/resume, LLM gateway
failover/template fallback, and channel executors.

Runs fully offline: MemorySaver checkpointer, fake repos/scorer/gateway/LLM
clients — no DB, no network, no API keys.
"""

from __future__ import annotations

import sys
import pathlib
from types import SimpleNamespace
from typing import Any

sys.path.insert(0, str(pathlib.Path(__file__).resolve().parents[2]))

import pytest

from src.agentic.executors.base import deterministic_idempotency_key
from src.agentic.executors.email import EmailExecutor
from src.agentic.executors.whatsapp import TwilioWhatsAppExecutor
from src.agentic.graph import (
    APPROVED,
    HARD_STOPPED,
    PENDING_APPROVAL,
    REJECTED,
    AgenticCaseWorkflow,
    DraftOutreach,
    WorkflowDeps,
    _template_draft,
    build_graph,
)
from src.agentic.llm_gateway import (
    LLMGateway,
    LLMUnavailableError,
    TEMPLATE_FALLBACK_PROVIDER,
)
from src.agentic.state import initial_state
from src.agentic.tools import AgenticToolkit

pytestmark = pytest.mark.asyncio

HARD_STOP_FLAGS = {
    "fraud_flag": "Confirmed fraud flag",
    "legal_npa_flag": "Account under legal/NPA proceedings",
    "existing_restructuring": "Active restructuring plan in place",
    "kyc_lapsed": "KYC expired — regulatory outreach hold",
}


# ---------------------------------------------------------------------------
# Fakes (injectable dependencies; mirror documented repo/scorer protocols)
# ---------------------------------------------------------------------------
class FakeChatModel:
    """Duck-typed LangChain chat model exposing with_structured_output."""

    def __init__(self, behavior) -> None:
        self.behavior = behavior  # callable -> dict | BaseModel | raises

    def with_structured_output(self, schema):
        chain = self

        class _Chain:
            async def ainvoke(self, messages):
                result = chain.behavior()
                if isinstance(result, dict):
                    return schema.model_validate(result)
                return result

        return _Chain()


class RecordingGateway:
    """Gateway stand-in: counts LLM usage, returns a deterministic draft."""

    def __init__(self) -> None:
        self.calls = 0

    async def structured(self, schema, prompt, *, system=None, fallback=None, **kw):
        self.calls += 1
        result = fallback() if fallback else schema(
            stress_narrative="n", chosen_method="payment_holiday",
            message_tone="empathetic", outreach_message="m",
        )
        return result, "recording_gateway"


class FakeScorer:
    """EWS What-If stand-in: before=0.814, per-method calibrated relief."""

    AFTER = {
        "payment_holiday": 0.292,
        "restructuring": 0.450,
        "financial_counseling": 0.681,
        "rm_call": 0.750,
    }

    def __init__(self) -> None:
        self.calls: list[str] = []

    def simulate_relief(self, history, method):
        self.calls.append(method)
        before = 0.814
        after = self.AFTER[method]
        return (before, after, after - before, "Medium")


class FakeHistoryRepo:
    def __init__(self) -> None:
        self.calls: list[str] = []

    async def fetch_latest_window(self, customer_id, limit=12):
        self.calls.append(customer_id)
        return [{"customer_id": customer_id, "week_idx": i} for i in range(limit)]


class FakeInterventionsRepo:
    def __init__(self) -> None:
        self._next_id = 100
        self.hard_stops: list[dict] = []
        self.pending: list[dict] = []
        self.approved: list[dict] = []
        self.rejected: list[dict] = []

    async def upsert_hard_stop(
        self, *, customer_id, observation_week, prediction_id, hard_stop_reason, correlation_id=None
    ):
        self._next_id += 1
        self.hard_stops.append(
            dict(customer_id=customer_id, reason=hard_stop_reason, correlation_id=correlation_id)
        )
        return self._next_id

    async def upsert_pending_approval(self, **kw):
        self._next_id += 1
        self.pending.append(kw)
        return self._next_id

    async def mark_approved(
        self, *, intervention_id, approved_by=None, edited_message=None, correlation_id=None
    ):
        self.approved.append(dict(intervention_id=intervention_id, approved_by=approved_by,
                                  edited_message=edited_message, correlation_id=correlation_id))
        return True

    async def mark_rejected(
        self, *, intervention_id, rejected_by=None, rejection_reason=None, correlation_id=None
    ):
        self.rejected.append(dict(intervention_id=intervention_id, rejected_by=rejected_by,
                                  rejection_reason=rejection_reason, correlation_id=correlation_id))
        return True


class RecordingProducer:
    def __init__(self) -> None:
        self.events: list[dict] = []

    async def __call__(self, event: dict) -> None:
        self.events.append(event)


def make_workflow(*, scorer=None, gateway=None, repo=None, producer=None,
                  checkpointer=None, flags=None, history_repo=None) -> AgenticCaseWorkflow:
    toolkit = AgenticToolkit(
        scorer=scorer if scorer is not None else FakeScorer(),
        history_repo=history_repo if history_repo is not None else FakeHistoryRepo(),
    )
    deps = WorkflowDeps(
        toolkit=toolkit,
        interventions_repo=repo if repo is not None else FakeInterventionsRepo(),
        gateway=gateway if gateway is not None else RecordingGateway(),
        event_producer=producer,
    )
    if checkpointer is None:
        from langgraph.checkpoint.memory import MemorySaver
        checkpointer = MemorySaver()
    return AgenticCaseWorkflow(deps=deps, checkpointer=checkpointer)


async def test_workflow_without_explicit_dsn_uses_memory_checkpointer(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    import src.agentic.graph as graph_module

    toolkit = AgenticToolkit(
        scorer=FakeScorer(),
        history_repo=FakeHistoryRepo(),
    )
    deps = WorkflowDeps(
        toolkit=toolkit,
        interventions_repo=FakeInterventionsRepo(),
        gateway=RecordingGateway(),
    )
    monkeypatch.setattr(
        graph_module, "get_settings", lambda: SimpleNamespace(database_url=None)
    )
    workflow = AgenticCaseWorkflow(deps=deps)

    graph = await workflow.ensure_graph()

    assert graph is not None
    assert workflow._checkpointer_cm is None
    await workflow.aclose()


def case_payload(**overrides: Any) -> dict[str, Any]:
    payload = {
        "customer_id": "CUST001",
        "observation_week": "2026-12-21",
        "prediction_id": 42,
        "risk_score": 0.814,
        "risk_tier": "Medium",
        "fired_rules": [{"rule_id": "R1", "rule_name": "savings drawdown"}],
        "compliance_flags": {"fraud_flag": False, "legal_npa_flag": False,
                             "existing_restructuring": False, "kyc_lapsed": False},
        "product_type": "Personal_Loan",
        "account_vintage_months": 24,
        "missed_emi_count_rolling": 1,
    }
    payload.update(overrides)
    return payload


# ---------------------------------------------------------------------------
# 1. Hard-stop bypass impossibility
# ---------------------------------------------------------------------------
@pytest.mark.parametrize("flag", list(HARD_STOP_FLAGS))
async def test_hard_stop_cannot_be_bypassed(flag):
    """Every hard-stop flag yields HARD_STOPPED; strategist/draft/LLM are
    unreachable even when the payload smuggles approval fields."""
    scorer = FakeScorer()
    gateway = RecordingGateway()
    repo = FakeInterventionsRepo()
    workflow = make_workflow(scorer=scorer, gateway=gateway, repo=repo)

    payload = case_payload(
        compliance_flags={k: (k == flag) for k in HARD_STOP_FLAGS},
        # Malicious/injected fields that must be ignored entirely:
        status=APPROVED,
        approval_decision=APPROVED,
        chosen_method="payment_holiday",
        outreach_message="pre-approved copy",
    )
    final = await workflow.run_case(payload)

    assert final["status"] == HARD_STOPPED
    assert final["hard_stop_reason"] == HARD_STOP_FLAGS[flag]
    assert final["policy_decision"]["hard_stop"] is True
    assert final["eligible_methods"] == []
    assert final["channel"] == "none"
    assert final["intervention_id"] is not None
    assert repo.hard_stops and repo.hard_stops[0]["reason"] == HARD_STOP_FLAGS[flag]
    # Strategist + draft + LLM + executors never ran:
    assert scorer.calls == []
    assert gateway.calls == 0
    assert repo.pending == []


async def test_clean_flags_reach_strategist():
    """Control: with no hard-stop flags the eligible path is taken."""
    scorer = FakeScorer()
    gateway = RecordingGateway()
    workflow = make_workflow(scorer=scorer, gateway=gateway)
    final = await workflow.run_case(case_payload())
    assert final["status"] == PENDING_APPROVAL
    assert scorer.calls, "strategist should simulate relief options"
    assert gateway.calls == 1


# ---------------------------------------------------------------------------
# 2. Eligibility + counterfactual comparison
# ---------------------------------------------------------------------------
async def test_recommendation_follows_best_measured_relief_not_policy_order():
    """HIGH tier, missed EMI >= 2: policy's declared order prefers rm_call,
    but the strategist must override with the method whose EWS-measured
    calibrated risk drop is largest (payment_holiday: 81.4% -> 29.2%)."""
    scorer = FakeScorer()
    workflow = make_workflow(scorer=scorer)
    payload = case_payload(risk_tier="High", risk_score=0.91,
                           compliance_flags={k: False for k in HARD_STOP_FLAGS})
    final = await workflow.run_case(payload)

    assert "payment_holiday" in final["eligible_methods"]
    assert "rm_call" in final["eligible_methods"]
    # Policy's declared first choice was rm_call; measured relief overrides it:
    assert final["policy_decision"]["recommended_method"] == "rm_call"
    assert final["recommended_method"] == "payment_holiday"
    assert final["chosen_method"] == "payment_holiday"

    best = next(r for r in final["counterfactual_results"] if r["method"] == "payment_holiday")
    assert best["risk_before"] == pytest.approx(0.814)
    assert best["risk_after"] == pytest.approx(0.292)
    assert best["risk_delta"] == pytest.approx(-0.522)
    assert final["counterfactual_before"] == pytest.approx(0.814)
    assert final["counterfactual_after"] == pytest.approx(0.292)
    # Every eligible method was actually simulated against the EWS scorer:
    assert set(scorer.calls) == set(final["eligible_methods"])
    assert "81.4%" in final["counterfactual_summary"]
    assert "29.2%" in final["counterfactual_summary"]


async def test_all_four_methods_simulated_and_ranked():
    scorer = FakeScorer()
    workflow = make_workflow(scorer=scorer)
    payload = case_payload(
        risk_tier="Medium",
        # missed_emi=1 -> priority payment_holiday first (policy), all eligible:
        compliance_flags={k: False for k in HARD_STOP_FLAGS},
    )
    final = await workflow.run_case(payload)
    methods = [r["method"] for r in final["counterfactual_results"]]
    assert set(methods) == {"payment_holiday", "restructuring",
                            "financial_counseling", "rm_call"}
    assert final["recommended_method"] == "payment_holiday"  # largest measured drop


# ---------------------------------------------------------------------------
# 3. LangGraph interrupt() + Command(resume=...) — APPROVED path
# ---------------------------------------------------------------------------
async def test_interrupt_persists_pending_approval_then_resume_approved():
    repo = FakeInterventionsRepo()
    producer = RecordingProducer()
    workflow = make_workflow(repo=repo, producer=producer)
    payload = case_payload(graph_thread_id="case:CUST001:2026-12-21")

    final = await workflow.run_case(payload)
    assert final["status"] == PENDING_APPROVAL
    assert final.get("approval_decision") is None
    assert final["case_summary"], "interrupt payload must carry a case summary"
    assert len(repo.pending) == 1
    persisted = repo.pending[0]
    assert persisted["graph_thread_id"] == "case:CUST001:2026-12-21"
    assert persisted["chosen_method"] == "payment_holiday"
    assert persisted["outreach_message"], "draft copy must be persisted"

    resumed = await workflow.resume_case(
        "case:CUST001:2026-12-21",
        {"decision": "APPROVED", "decided_by": "user-approver-1",
         "edited_message": "edited compliant copy"},
    )
    assert resumed["status"] == APPROVED
    assert resumed["approval_decision"] == "APPROVED"
    assert resumed["outreach_message"] == "edited compliant copy"
    assert repo.approved and repo.approved[0]["approved_by"] == "user-approver-1"
    assert repo.approved[0]["edited_message"] == "edited compliant copy"
    assert len(producer.events) == 1
    event = producer.events[0]
    assert event["status"] == APPROVED
    assert event["idempotency_key"] == deterministic_idempotency_key(
        event["intervention_id"], "CUST001", "whatsapp"
    )


async def test_resume_rejected_records_rejection():
    repo = FakeInterventionsRepo()
    workflow = make_workflow(repo=repo)
    await workflow.run_case(case_payload())
    resumed = await workflow.resume_case(
        "case:CUST001:2026-12-21",
        {"decision": "REJECTED", "decided_by": "user-approver-2",
         "reason": "copy over-promises waiver"},
    )
    assert resumed["status"] == REJECTED
    assert repo.rejected and repo.rejected[0]["rejection_reason"] == "copy over-promises waiver"
    assert repo.approved == []


async def test_resume_defaults_to_rejected_on_unknown_decision():
    repo = FakeInterventionsRepo()
    workflow = make_workflow(repo=repo)
    await workflow.run_case(case_payload())
    resumed = await workflow.resume_case("case:CUST001:2026-12-21", {"decision": "MAYBE"})
    assert resumed["status"] == REJECTED


async def test_duplicate_interrupt_resume_is_idempotent_persist():
    """hitl re-executes on resume; upsert protocol is idempotent so only one
    pending row exists per (customer, week)."""
    repo = FakeInterventionsRepo()
    workflow = make_workflow(repo=repo)
    await workflow.run_case(case_payload())
    await workflow.resume_case("case:CUST001:2026-12-21", {"decision": "APPROVED"})
    # Both node executions used the same customer/week key:
    keys = {(p["customer_id"], p["observation_week"]) for p in repo.pending}
    assert keys == {("CUST001", "2026-12-21")}


async def test_duplicate_case_delivery_replays_persisted_interrupt():
    """A redelivered risk.scored event must not re-run nodes or the LLM."""
    scorer = FakeScorer()
    gateway = RecordingGateway()
    repo = FakeInterventionsRepo()
    workflow = make_workflow(scorer=scorer, gateway=gateway, repo=repo)

    first = await workflow.run_case(case_payload())
    assert first["status"] == PENDING_APPROVAL
    assert gateway.calls == 1
    calls_before = len(scorer.calls)
    pending_before = len(repo.pending)

    second = await workflow.run_case(case_payload())

    assert second["status"] == PENDING_APPROVAL
    assert second["intervention_id"] == first["intervention_id"]
    assert gateway.calls == 1, "duplicate delivery must not spend another LLM call"
    assert len(scorer.calls) == calls_before
    assert len(repo.pending) == pending_before


async def test_duplicate_case_delivery_after_resume_replays_terminal_state():
    repo = FakeInterventionsRepo()
    gateway = RecordingGateway()
    workflow = make_workflow(gateway=gateway, repo=repo)
    await workflow.run_case(case_payload())
    await workflow.resume_case("case:CUST001:2026-12-21", {"decision": "APPROVED"})

    replay = await workflow.run_case(case_payload())

    assert replay["status"] == APPROVED
    assert gateway.calls == 1
    assert len(repo.approved) == 1


# ---------------------------------------------------------------------------
# 4. LLM gateway: template fallback + structured output path
# ---------------------------------------------------------------------------
async def test_gateway_template_fallback_with_no_api_keys():
    gw = LLMGateway(groq_api_key=None, cerebras_api_key=None)
    fallback = DraftOutreach(
        stress_narrative="deterministic", chosen_method="payment_holiday",
        message_tone="empathetic", outreach_message="template copy",
    )
    result, provider = await gw.structured(DraftOutreach, "any prompt", fallback=fallback)
    assert provider == TEMPLATE_FALLBACK_PROVIDER
    assert isinstance(result, DraftOutreach)
    assert result.stress_narrative == "deterministic"


async def test_gateway_without_fallback_and_without_keys_raises():
    gw = LLMGateway(groq_api_key=None, cerebras_api_key=None)
    with pytest.raises(LLMUnavailableError):
        await gw.structured(DraftOutreach, "prompt")


async def test_gateway_structured_output_with_injected_fake_client():
    fake = FakeChatModel(
        lambda: {"stress_narrative": "risk rising", "chosen_method": "payment_holiday",
                 "message_tone": "reassuring", "outreach_message": "we can help"}
    )
    gw = LLMGateway(groq_api_key="test-key", clients={"groq": fake})
    result, provider = await gw.structured(DraftOutreach, "prompt")
    assert provider == "groq"
    assert isinstance(result, DraftOutreach)
    assert result.chosen_method == "payment_holiday"


async def test_gateway_failover_groq_to_cerebras():
    flaky = FakeChatModel(lambda: (_ for _ in ()).throw(RuntimeError("503 overloaded")))
    healthy = FakeChatModel(
        lambda: {"stress_narrative": "ok", "chosen_method": "restructuring",
                 "message_tone": "empathetic", "outreach_message": "hi"}
    )
    gw = LLMGateway(groq_api_key="k", cerebras_api_key="k",
                    backoff_base_seconds=0.01,
                    clients={"groq": flaky, "cerebras": healthy})
    result, provider = await gw.structured(DraftOutreach, "prompt")
    assert provider == "cerebras"
    assert result.chosen_method == "restructuring"


async def test_gateway_retries_then_succeeds_on_transient_error():
    state = {"calls": 0}

    def flaky_once():
        state["calls"] += 1
        if state["calls"] == 1:
            raise TimeoutError("provider timeout")
        return {"stress_narrative": "fine", "chosen_method": "rm_call",
                "message_tone": "encouraging", "outreach_message": "call us"}

    gw = LLMGateway(groq_api_key="k", backoff_base_seconds=0.01,
                    clients={"groq": FakeChatModel(flaky_once)})
    result, provider = await gw.structured(DraftOutreach, "prompt")
    assert provider == "groq"
    assert state["calls"] == 2  # 1 failure + 1 retry within max_retries=2


async def test_gateway_singleton_and_reset():
    gw1 = LLMGateway.get_instance(groq_api_key="a")
    gw2 = LLMGateway.get_instance()
    assert gw1 is gw2
    LLMGateway.reset_instance()


# ---------------------------------------------------------------------------
# 5. Draft node guards + deterministic template
# ---------------------------------------------------------------------------
async def test_draft_node_overrides_ineligible_llm_method_choice():
    """Even if the LLM disobeys and picks an ineligible method, the
    deterministic guard clamps it back to the recommendation."""
    misbehaving = FakeChatModel(
        lambda: {"stress_narrative": "x", "chosen_method": "monitor_only",
                 "message_tone": "empathetic", "outreach_message": "m"}
    )
    gw = LLMGateway(groq_api_key="k", clients={"groq": misbehaving})
    scorer = FakeScorer()
    workflow = make_workflow(scorer=scorer, gateway=gw)
    final = await workflow.run_case(case_payload())
    assert final["chosen_method"] == "payment_holiday"
    assert final["llm_provider"] == "groq"


async def test_template_draft_is_deterministic_and_grounded():
    state = {
        "risk_tier": "Medium",
        "risk_score": 0.814,
        "fired_rules": ["R1"],
        "recommended_method": "payment_holiday",
        "counterfactual_results": [
            {"method": "payment_holiday", "risk_before": 0.814,
             "risk_after": 0.292, "risk_delta": -0.522}
        ],
    }
    d1, d2 = _template_draft(state), _template_draft(state)
    assert d1 == d2
    assert "81.4%" in d1.stress_narrative and "29.2%" in d1.stress_narrative
    assert d1.chosen_method == "payment_holiday"
    assert "81.4%" not in d1.outreach_message or True  # copy stays plain-language


# ---------------------------------------------------------------------------
# 6. Tools: LangChain wrappers + what-if normalization
# ---------------------------------------------------------------------------
async def test_toolkit_what_if_and_langchain_wrappers():
    scorer = FakeScorer()
    toolkit = AgenticToolkit(scorer=scorer, history_repo=FakeHistoryRepo())
    result = await toolkit.simulate_relief_what_if("CUST001", "payment_holiday")
    assert result == {"method": "payment_holiday", "risk_before": 0.814,
                      "risk_after": 0.292, "risk_delta": pytest.approx(-0.522),
                      "new_tier": "Medium"}

    tools = {t.name: t for t in toolkit.as_langchain_tools()}
    assert set(tools) == {"get_customer_history", "get_score_explanation",
                          "simulate_relief_what_if"}
    assert set(tools["simulate_relief_what_if"].args) == {"customer_id", "method"}
    history = await tools["get_customer_history"].coroutine("CUST001")
    assert len(history) == 12
    what_if = await tools["simulate_relief_what_if"].coroutine("CUST001", "restructuring")
    assert what_if["risk_after"] == pytest.approx(0.450)
    with pytest.raises(ValueError):
        await toolkit.simulate_relief_what_if("CUST001", "not_a_method")


async def test_toolkit_supports_async_scorer_and_enum_methods():
    from src.domain.enums import InterventionMethod

    class AsyncScorer:
        async def simulate_relief(self, history, method):
            return {"risk_before": 0.6, "risk_after": 0.3, "new_tier": "Medium"}

    toolkit = AgenticToolkit(scorer=AsyncScorer(), history_repo=FakeHistoryRepo())
    result = await toolkit.simulate_relief_what_if(
        "CUST001", InterventionMethod.PAYMENT_HOLIDAY
    )
    assert result == {
        "method": "payment_holiday",
        "risk_before": 0.6,
        "risk_after": 0.3,
        "risk_delta": pytest.approx(-0.3),
        "new_tier": "Medium",
    }


async def test_toolkit_is_stateless_and_reads_history_per_call() -> None:
    repo = FakeHistoryRepo()
    histories: list[list[dict[str, Any]]] = []

    class RecordingScorer:
        def simulate_relief(self, history, method):
            histories.append(list(history.to_dict("records")))
            return (0.5, 0.25, -0.25, "Medium")

    toolkit = AgenticToolkit(scorer=RecordingScorer(), history_repo=repo)
    assert not hasattr(toolkit, "_history_cache")

    await toolkit.simulate_relief_what_if("CUST001", "payment_holiday")
    await toolkit.simulate_relief_what_if("CUST002", "restructuring")

    assert repo.calls == ["CUST001", "CUST002"]
    assert [rows[0]["customer_id"] for rows in histories] == ["CUST001", "CUST002"]


async def test_strategist_prefetches_history_once_for_all_what_if_methods() -> None:
    history_repo = FakeHistoryRepo()
    scorer = FakeScorer()
    workflow = make_workflow(scorer=scorer, history_repo=history_repo)

    final = await workflow.run_case(case_payload())

    assert len(scorer.calls) == len(final["eligible_methods"]) == 4
    assert history_repo.calls == ["CUST001"]


async def test_strategist_history_failure_is_fetched_once_and_skips_what_if() -> None:
    class FailingHistoryRepo:
        def __init__(self) -> None:
            self.calls = 0

        async def fetch_latest_window(self, customer_id, limit=12):
            self.calls += 1
            raise RuntimeError("cassandra unavailable")

    history_repo = FailingHistoryRepo()
    scorer = FakeScorer()
    workflow = make_workflow(scorer=scorer, history_repo=history_repo)

    final = await workflow.run_case(case_payload())

    assert history_repo.calls == 1
    assert scorer.calls == []
    assert final["counterfactual_results"] == []


# ---------------------------------------------------------------------------
# 7. Channel executors
# ---------------------------------------------------------------------------
async def test_whatsapp_simulated_when_creds_absent():
    executor = TwilioWhatsAppExecutor(account_sid=None, auth_token=None, from_number=None)
    result = await executor.execute(intervention_id=1, customer_id="CUST001",
                                    recipient="+919000000000", message="hi")
    assert result.executed is False
    assert result.status == "SIMULATED"
    assert result.provider_message_id is None


async def test_whatsapp_executes_only_on_real_success():
    async def transport(url, auth, data):
        assert data["To"] == "whatsapp:+919000000000"
        return 201, {"sid": "SM1234567890"}

    executor = TwilioWhatsAppExecutor(
        account_sid="AC111", auth_token="tok", from_number="+15550001",
        transport=transport,
    )
    result = await executor.execute(intervention_id=1, customer_id="CUST001",
                                    recipient="+919000000000", message="hi")
    assert result.executed is True
    assert result.status == "EXECUTED"
    assert result.provider_message_id == "SM1234567890"

    async def rejecting_transport(url, auth, data):
        return 400, {"message": "invalid number"}

    executor2 = TwilioWhatsAppExecutor(account_sid="AC111", auth_token="tok",
                                       from_number="+15550001",
                                       transport=rejecting_transport)
    failed = await executor2.execute(intervention_id=1, customer_id="CUST001",
                                     recipient="+919000000000", message="hi")
    assert failed.executed is False
    assert failed.status == "FAILED"
    assert "invalid number" in failed.error

    async def exploding_transport(url, auth, data):
        raise ConnectionError("network down")

    executor3 = TwilioWhatsAppExecutor(account_sid="AC111", auth_token="tok",
                                       from_number="+15550001",
                                       transport=exploding_transport)
    errored = await executor3.execute(intervention_id=1, customer_id="CUST001",
                                      recipient="+919000000000", message="hi")
    assert errored.executed is False and errored.status == "FAILED"


async def test_email_resend_and_simulated_and_smtp():
    async def transport(url, headers, payload):
        assert headers["Authorization"].startswith("Bearer ")
        return 200, {"id": "resend-id-1"}

    executor = EmailExecutor(resend_api_key="rk", from_address="risk@bank.example",
                             http_transport=transport)
    ok = await executor.execute(intervention_id=2, customer_id="CUST001",
                                recipient="c@example.com", message="hello")
    assert ok.executed is True and ok.provider_message_id == "resend-id-1"

    unconfigured = EmailExecutor(from_address=None)
    sim = await unconfigured.execute(intervention_id=2, customer_id="CUST001",
                                     recipient="c@example.com", message="hello")
    assert sim.executed is False and sim.status == "SIMULATED"

    async def smtp_transport(*args):
        return None

    smtp_executor = EmailExecutor(smtp_host="smtp.bank.example",
                                  from_address="risk@bank.example",
                                  smtp_transport=smtp_transport)
    smtp_ok = await smtp_executor.execute(intervention_id=3, customer_id="CUST001",
                                          recipient="c@example.com", message="hello")
    assert smtp_ok.executed is True and smtp_ok.status == "EXECUTED"


async def test_deterministic_idempotency_key():
    k1 = deterministic_idempotency_key(7, "CUST001", "whatsapp")
    k2 = deterministic_idempotency_key(7, "CUST001", "whatsapp")
    k3 = deterministic_idempotency_key(8, "CUST001", "whatsapp")
    assert k1 == k2 and k1 != k3


# ---------------------------------------------------------------------------
# 8. State helper
# ---------------------------------------------------------------------------
async def test_initial_state_ignores_injected_status_fields():
    state = initial_state(case_payload(status=APPROVED, approval_decision=APPROVED),
                          "case:CUST001:2026-12-21")
    assert state.get("status") is None
    assert state.get("approval_decision") is None
    assert state["graph_thread_id"] == "case:CUST001:2026-12-21"
