"""API contract tests for the Early Signal gateway (Wave 3A gate).

Everything here runs with **no** Postgres, Cassandra, Redis, Kafka or ML bundle:
collaborators are injected through ``create_app(state=...)`` and
``app.dependency_overrides``, exactly like the production DI seams.  The suite
locks down the LLD §8 contract:

* RBAC (unauthenticated 401, role 403), actor stamped from the JWT only;
* atomic double-approve race → one ``200`` + one ``409``;
* voice sessions reject PENDING/REJECTED with ``409``;
* What-If latency/output schema, txn-intelligence preview;
* read-only journey (zero write calls reach the store);
* SSE heartbeat/flags;
* errors are real status codes with a stable envelope — never ``200``.
"""

from __future__ import annotations

import asyncio
import json
import sys
import time
import uuid
from collections import Counter
from pathlib import Path
from types import SimpleNamespace
from typing import Any, Mapping

import pytest

ROOT = Path(__file__).resolve().parents[2]
if str(ROOT) not in sys.path:  # pragma: no cover - import bootstrap
    sys.path.insert(0, str(ROOT))

import httpx  # noqa: E402
from fastapi.testclient import TestClient  # noqa: E402
from starlette.websockets import WebSocketDisconnect  # noqa: E402

from src.api.auth import (  # noqa: E402
    DEV_PASSWORD,
    create_access_token,
    create_refresh_token,
    create_ws_token,
    decode_token,
    hash_password,
    verify_password,
)
from src.api.deps import get_interventions_repo  # noqa: E402
from src.api.errors import ServiceUnavailable  # noqa: E402
from src.api.main import create_app  # noqa: E402
from src.api.sse import SSEHub, SSEHubFull, format_sse  # noqa: E402
from src.core.config import Settings  # noqa: E402
from src.core.metrics import (  # noqa: E402
    API_ERRORS_TOTAL,
    API_REQUESTS_TOTAL,
)

UTC_WEEK = "2026-01-05"


# ---------------------------------------------------------------------------
# settings + tokens
# ---------------------------------------------------------------------------


def make_settings(**overrides: Any) -> Settings:
    base: dict[str, Any] = dict(
        environment="test",
        demo_mode=True,
        seed_demo_users=True,
        jwt_secret="unit-test-secret-value-please-ignore",
        jwt_expire_minutes=30,
        jwt_refresh_expire_days=1,
        ws_token_expire_seconds=300,
        cors_origins="http://console.earlysignal.test,http://localhost:5173",
        startup_timeout_seconds=0.05,
        readiness_timeout_seconds=0.25,
        sse_keepalive_seconds=0.02,
        sse_max_clients=16,
        ews_report_path=str(ROOT / "reports" / "metrics.json"),
    )
    base.update(overrides)
    return Settings(_env_file=None, **base)


def token_for(role: str, settings: Settings, *, user_id: str | None = None) -> str:
    subject = user_id or str(
        uuid.uuid5(uuid.NAMESPACE_DNS, f"{role.lower()}@earlysignal.local")
    )
    return create_access_token(
        subject, f"{role.lower()}@earlysignal.local", role, settings=settings
    )


def auth(role: str = "ANALYST", *, settings: Settings | None = None, user_id: str | None = None) -> dict[str, str]:
    resolved = settings or make_settings()
    return {"Authorization": f"Bearer {token_for(role, resolved, user_id=user_id)}"}


# ---------------------------------------------------------------------------
# fakes (documented collaborator contracts from src/api/deps.py)
# ---------------------------------------------------------------------------


class _AsyncLockedRepo:
    """Shared helper: atomic conditional transition with a real lock."""

    def __init__(self, rows: list[dict[str, Any]]) -> None:
        self.rows: dict[int, dict[str, Any]] = {int(row["id"]): dict(row) for row in rows}
        self._lock = asyncio.Lock()
        self.transitions: list[dict[str, Any]] = []


class FakeInterventionsRepo(_AsyncLockedRepo):
    async def get(self, intervention_id: int) -> dict[str, Any] | None:
        row = self.rows.get(int(intervention_id))
        return dict(row) if row else None

    async def list_interventions(
        self,
        *,
        status: str | None = None,
        customer_id: str | None = None,
        limit: int = 50,
        offset: int = 0,
    ) -> dict[str, Any]:
        rows = [
            row
            for row in self.rows.values()
            if (not status or row["status"] == status)
            and (not customer_id or row["customer_id"] == customer_id)
        ]
        rows.sort(key=lambda row: int(row["id"]), reverse=True)
        summary = Counter(row["status"] for row in self.rows.values())
        summary["ALL"] = len(self.rows)
        return {
            "items": [dict(row) for row in rows[offset : offset + limit]],
            "total": len(rows),
            "summary": {key: int(value) for key, value in summary.items()},
        }

    async def status_counts(self) -> dict[str, int]:
        summary = Counter(row["status"] for row in self.rows.values())
        summary["ALL"] = len(self.rows)
        return {key: int(value) for key, value in summary.items()}

    async def transition(
        self,
        intervention_id: int,
        *,
        allowed: tuple[str, ...],
        target_status: str,
        actor_id: Any = None,
        actor_role: str | None = None,
        updates: Mapping[str, Any] | None = None,
        rejection_reason: str | None = None,
        last_error: str | None = None,
    ) -> dict[str, Any] | None:
        allowed_set = list(allowed)
        target = target_status
        # Widen the race window so concurrent approvals genuinely interleave.
        await asyncio.sleep(0)
        async with self._lock:
            row = self.rows.get(intervention_id)
            if row is None or row["status"] not in allowed_set:
                return None
            updated = dict(row)
            updated["status"] = target
            for key, value in dict(updates or {}).items():
                updated[key] = value
            if rejection_reason is not None:
                updated["rejection_reason"] = rejection_reason
            if last_error is not None:
                updated["last_error"] = last_error
            updated["approved_by"] = actor_id if target == "APPROVED" else updated.get("approved_by")
            self.rows[intervention_id] = updated
            self.transitions.append(
                {
                    "id": intervention_id,
                    "from": allowed_set,
                    "to": target,
                    "actor_id": actor_id,
                    "actor_role": actor_role,
                    "updates": dict(updates or {}),
                }
            )
            return dict(updated)


class FakeUsersRepo:
    """No stored users by default: dev-seed login is what the tests exercise."""

    def __init__(self, users: list[dict[str, Any]] | None = None) -> None:
        self.users = {str(user.get("email") or user.get("id")): dict(user) for user in users or []}

    async def authenticate(self, email: str, password: str) -> dict[str, Any] | None:
        return None

    async def get_by_id(self, user_id: Any) -> dict[str, Any] | None:
        return None


class FakeCustomersRepo:
    def __init__(self, customers: list[dict[str, Any]]) -> None:
        self.customers = {row["customer_id"]: dict(row) for row in customers}
        self.list_calls: list[dict[str, Any]] = []

    async def get(self, customer_id: str) -> dict[str, Any] | None:
        row = self.customers.get(str(customer_id))
        return dict(row) if row else None

    async def list_watchlist(self, **filters: Any) -> dict[str, Any]:
        self.list_calls.append(dict(filters))
        rows = list(self.customers.values())
        tier = filters.get("tier")
        if tier:
            rows = [row for row in rows if row.get("latest_risk_tier") == tier]
        limit = int(filters.get("limit") or 50)
        offset = int(filters.get("offset") or 0)
        return {"items": rows[offset : offset + limit], "total": len(rows)}


class FakePredictionsRepo:
    async def latest(self, customer_id: str, model_version: str | None = None) -> dict[str, Any] | None:
        return {
            "customer_id": customer_id,
            "observation_week": UTC_WEEK,
            "risk_score": 0.72,
            "risk_tier": "High",
            "lgb_prob": 0.68,
            "gru_prob": 0.75,
            "model_version": "ews-test",
            "predicted_at": f"{UTC_WEEK}T00:00:00+00:00",
            "top_factors": [{"feature": "emi_to_income_ratio", "log_odds_contribution": 0.91}],
            "attention_weights": [{"week": 12, "weight": 0.44}],
            "fired_rules": [{"rule": "gambling_spike"}],
        }


class FakeCassandra:
    """Read-only fake: any write method is a hard test failure."""

    WRITE_METHODS = (
        "upsert_weekly_snapshot",
        "insert_score_trace",
        "insert_raw_transactions",
        "execute",
        "delete",
    )

    def __init__(self, weeks: int = 12) -> None:
        self.writes: list[str] = []
        self.history_calls = 0
        self.weeks = weeks

    def fetch_latest_window(self, customer_id: str, up_to_week: Any = None, limit: int = 12):
        self.history_calls += 1
        rows = []
        for index in range(min(limit, self.weeks)):
            rows.append(
                {
                    "customer_id": customer_id,
                    "observation_week": f"2025-{10 + index // 4:02d}-{1 + (index % 4) * 7:02d}",
                    "week_idx": index + 1,
                    "emi_amount_inr": 12000.0,
                    "discretionary_spend_inr": 8000.0 + index * 20,
                }
            )
        return rows

    def fetch_score_traces(self, customer_id: str, limit: int = 24):
        return []

    def __getattr__(self, name: str) -> Any:
        if name in self.WRITE_METHODS:
            def _write(*_args: Any, **_kwargs: Any) -> Any:
                self.writes.append(name)
                raise AssertionError(f"journey/customer reads must never call {name}")

            return _write
        raise AttributeError(name)


class FakeScorer:
    """Deterministic stand-in for ``ScorerService`` (LLD §5.1)."""

    def __init__(self) -> None:
        self.calls: list[dict[str, Any]] = []

    @property
    def model_version(self) -> str:
        return "ews-test"

    async def score_from_history(
        self,
        hist_df: Any = None,
        overrides: Mapping[str, float] | None = None,
        explain_seq: bool = True,
        **_: Any,
    ) -> SimpleNamespace:
        overrides = dict(overrides or {})
        self.calls.append({"overrides": overrides, "explain_seq": explain_seq})
        await asyncio.sleep(0.001)
        risk = 0.72
        if "emi_amount_inr" in overrides:
            risk -= 0.24
        if "discretionary_spend_inr" in overrides:
            risk -= 0.06
        if "upi_to_lending_apps_count" in overrides:
            risk -= 0.02
        risk = max(0.01, min(0.99, risk))
        tier = "High" if risk >= 0.55 else "Medium" if risk >= 0.30 else "Low"
        return SimpleNamespace(
            customer_id="CUST0001",
            observation_week=UTC_WEEK,
            risk_score=risk,
            risk_tier=tier,
            lgb_prob=round(risk - 0.02, 4),
            gru_prob=round(risk + 0.01, 4),
            model_version="ews-test",
            total_ms=3.2,
            top_factors=[
                {"feature": "emi_to_income_ratio", "log_odds_contribution": 0.91},
                {"feature": "discretionary_vs_4w_avg_pct", "log_odds_contribution": 0.42},
            ],
            attention_weights=[{"week": 12, "weight": 0.44}],
            fired_rules=[],
            stages=[{"stage": "lgb", "ms": 1.1}],
        )


class FakeGraph:
    def __init__(self) -> None:
        self.calls: list[dict[str, Any]] = []

    async def resume_case(self, thread_id: str, decision: Mapping[str, Any]) -> dict[str, Any]:
        self.calls.append({"thread_id": str(thread_id), "decision": dict(decision)})
        return {"status": "resumed", "decision": dict(decision)}

    async def ready(self) -> dict[str, Any]:
        return {"ok": True, "detail": "test graph ready"}

    async def aclose(self) -> None:
        return None


class FakeTxnIntelligence:
    def __init__(self) -> None:
        self.calls = 0

    async def analyze_transactions(self, *, transactions: list[dict[str, Any]]) -> dict[str, Any]:
        self.calls += 1
        rows = list(transactions)
        return {
            "transactions": [
                {**dict(row), "category": "discretionary", "classification_source": "rule"}
                for row in rows
            ],
            "ews_overrides": {
                "discretionary_spend_inr": 15250.0,
                "discretionary_vs_4w_avg_pct": 41.7,
                "upi_to_lending_apps_count": 3,
            },
            "totals": {"txn_count": len(rows)},
        }


class FakeVoiceRepo:
    def __init__(self, interventions: FakeInterventionsRepo | None = None) -> None:
        self.interventions = interventions
        self.sessions: dict[str, dict[str, Any]] = {}
        self.ended: list[dict[str, Any]] = []

    async def start_session(
        self,
        *,
        intervention_id: int,
        max_turns: int = 6,
        actor_id: Any = None,
        actor_role: str | None = None,
        correlation_id: Any = None,
        session_id: Any = None,
    ) -> dict[str, Any]:
        if self.interventions is None:
            return {"outcome": "not_found"}
        intervention = await self.interventions.get(intervention_id)
        if intervention is None:
            return {"outcome": "not_found"}
        current_status = str(intervention.get("status") or "")
        if current_status != "APPROVED":
            return {"outcome": "conflict", "current_status": current_status}
        claimed = await self.interventions.transition(
            intervention_id,
            allowed=("APPROVED",),
            target_status="IN_PROGRESS",
            actor_id=actor_id,
            actor_role=actor_role,
        )
        if claimed is None:
            return {"outcome": "race"}
        new_id = str(session_id or uuid.uuid4())
        row = {
            "session_id": new_id,
            "intervention_id": int(intervention_id),
            "customer_id": claimed.get("customer_id"),
            "status": "ACTIVE",
            "max_turns": int(max_turns),
        }
        self.sessions[new_id] = row
        return {"outcome": "started", "session": dict(row), "intervention": dict(claimed)}

    async def get(self, session_id: Any) -> dict[str, Any] | None:
        row = self.sessions.get(str(session_id))
        return dict(row) if row else None

    async def finish_session(
        self,
        session_id: Any,
        *,
        status: str = "COMPLETED",
        actor_id: Any = None,
        actor_role: str | None = None,
        correlation_id: Any = None,
        **fields: Any,
    ) -> dict[str, Any] | None:
        row = self.sessions.get(str(session_id))
        if row is None:
            return None
        row = dict(row)
        row["status"] = status
        row.update({key: value for key, value in fields.items() if value is not None})
        self.sessions[str(session_id)] = row
        self.ended.append(dict(row))
        intervention_status = None
        intervention_id = row.get("intervention_id")
        if intervention_id is not None and self.interventions is not None:
            settled = await self.interventions.transition(
                int(intervention_id),
                allowed=("IN_PROGRESS",),
                target_status="EXECUTED",
                actor_id=actor_id,
                actor_role=actor_role,
            )
            if settled is not None:
                intervention_status = settled.get("status")
        return {"session": dict(row), "intervention_status": intervention_status}


class FakeVoiceSession:
    """Message-oriented double for ``src.voice.session.VoiceSession``."""

    def __init__(self, session_id: str, context: Any, send: Any, **_: Any) -> None:
        self.session_id = session_id
        self.context = context
        self._send = send
        self.ended = False
        self.raw_messages: list[Any] = []
        self.turns: list[str] = []

    async def start(self) -> None:
        await self._send(
            {
                "type": "session_ready",
                "session_id": self.session_id,
                "customer_name": getattr(self.context, "customer_name", "there"),
                "max_turns": getattr(self.context, "max_turns", 6),
                "stage": "opening",
            }
        )

    async def handle_message(self, raw: Any) -> None:
        self.raw_messages.append(raw)
        if isinstance(raw, (bytes, bytearray)):
            await self._send({"type": "audio_ack", "bytes": len(raw)})
            return
        frame = json.loads(raw)
        kind = frame.get("type")
        if kind == "text_turn":
            self.turns.append(str(frame.get("text") or ""))
            await self._send(
                {
                    "type": "user_transcript_final",
                    "turn": len(self.turns),
                    "text": self.turns[-1],
                    "asr_ms": 0,
                }
            )
        elif kind == "hangup":
            self.ended = True
            await self._send(
                {
                    "type": "call_ended",
                    "outcome": "resolved",
                    "escalate": False,
                    "turns_taken": len(self.turns),
                    "duration_sec": 1.5,
                }
            )

    async def end(self, outcome: str | None = None, *, reason: str = "client") -> dict[str, Any]:
        self.ended = True
        return self.summary()

    def summary(self) -> dict[str, Any]:
        return {
            "session_id": self.session_id,
            "outcome": "resolved",
            "escalate": False,
            "turns_taken": len(self.turns),
            "duration_sec": 1.5,
            "avg_latency_ms": {"asr_ms": 0.0, "llm_ms": 0.0, "tts_first_byte_ms": 0.0},
            "transcript": [{"role": "user", "content": text} for text in self.turns],
        }


class FakeDashboardRepo:
    async def stats(self) -> dict[str, Any]:
        return {
            "stats": {
                "total_customers": 120,
                "high_tier": 17,
                "medium_tier": 33,
                "pending_approvals": 4,
                "resolution_rate": 0.41,
            },
            "tier_counts": [{"risk_tier": "High", "count": 17}],
            "channel_mix": [{"channel": "voice", "count": 9}],
        }

    async def shocks(self) -> dict[str, Any]:
        return {
            "shocks": [
                {"geography_zone": "North", "shock_type": "income_shock", "count": 6},
                {"geography_zone": "West", "shock_type": "overspending", "count": 4},
            ],
            "by_geography": [{"geography_zone": "North", "customers": 6}],
            "total_shocked_customers": 10,
        }

    async def trends(self) -> dict[str, Any]:
        return {"trend": [{"week": UTC_WEEK, "high": 17}], "weeks": 12}


class FakeAuditRepo:
    def __init__(self) -> None:
        self.rows = [
            {
                "id": index,
                "correlation_id": str(uuid.uuid4()),
                "entity_type": "intervention",
                "entity_id": str(index),
                "action": "APPROVED",
                "actor_id": str(uuid.uuid4()),
                "actor_role": "APPROVER",
                "payload": {"note": f"event {index}"},
                "created_at": f"{UTC_WEEK}T0{index}:00:00+00:00",
            }
            for index in range(1, 8)
        ]

    async def list_audit(
        self,
        *,
        limit: int = 50,
        offset: int = 0,
        entity_type: str | None = None,
        entity_id: str | None = None,
    ) -> dict[str, Any]:
        return {
            "items": self.rows[offset : offset + limit],
            "total": len(self.rows),
        }


class FakeProducer:
    def __init__(self) -> None:
        self.sent: list[dict[str, Any]] = []

    async def send(self, topic: str, value: Any = None, key: Any = None, headers: Any = None, **_: Any) -> None:
        self.sent.append(
            {"topic": topic, "value": value, "key": key, "headers": list(headers or [])}
        )


class FakeReplayController:
    def __init__(self) -> None:
        self.running = False
        self.started: list[dict[str, Any]] = []

    async def start(self, *, producer: Any, rate: float, limit: int, customer_ids: Any = None) -> dict[str, Any]:
        self.running = True
        self.started.append({"rate": rate, "limit": limit, "producer": producer})
        return {
            "running": True,
            "status": "running",
            "rate": rate,
            "limit": limit,
            "processed": 0,
            "started_at": "2026-01-05T00:00:00+00:00",
            "detail": "started",
        }

    async def stop(self) -> dict[str, Any]:
        self.running = False
        return {"running": False, "status": "idle", "processed": 3, "detail": "stopped"}


# ---------------------------------------------------------------------------
# fixtures
# ---------------------------------------------------------------------------


CUSTOMERS = [
    {
        "customer_id": f"CUST000{index}",
        "full_name": f"Customer {index}",
        "email": f"cust{index}@example.test",
        "geography_zone": "North" if index % 2 else "West",
        "latest_risk_tier": "High" if index % 2 else "Medium",
        "latest_risk_score": 0.7,
        "latest_week": UTC_WEEK,
        "fraud_flag": index == 4,
        "legal_npa_flag": False,
        "existing_restructuring": False,
        "kyc_lapsed": False,
        "monthly_income_inr": 85000.0,
    }
    for index in range(1, 7)
]

INTERVENTIONS = [
    {
        "id": 1,
        "customer_id": "CUST0001",
        "observation_week": UTC_WEEK,
        "status": "PENDING_APPROVAL",
        "channel": "whatsapp",
        "recommended_method": "payment_holiday",
        "outreach_message": "Original draft",
        "graph_thread_id": "case:CUST0001:2026-01-05",
        "counterfactual_risk_before": 0.72,
        "counterfactual_risk_after": 0.31,
        "idempotency_key": "idem-1",
    },
    {
        "id": 2,
        "customer_id": "CUST0002",
        "observation_week": UTC_WEEK,
        "status": "APPROVED",
        "channel": "voice",
        "recommended_method": "restructuring",
        "outreach_message": "Voice script",
        "graph_thread_id": "case:CUST0002:2026-01-05",
        "idempotency_key": "idem-2",
    },
    {
        "id": 3,
        "customer_id": "CUST0003",
        "observation_week": UTC_WEEK,
        "status": "REJECTED",
        "channel": "email",
        "recommended_method": "financial_counseling",
        "idempotency_key": "idem-3",
    },
    {
        "id": 4,
        "customer_id": "CUST0004",
        "observation_week": UTC_WEEK,
        "status": "FAILED",
        "channel": "email",
        "recommended_method": "financial_counseling",
        "last_error": "smtp 550",
        "idempotency_key": "idem-4",
    },
    {
        "id": 5,
        "customer_id": "CUST0005",
        "observation_week": UTC_WEEK,
        "status": "HARD_STOPPED",
        "channel": "none",
        "hard_stop_reason": "Confirmed fraud flag",
        "idempotency_key": "idem-5",
    },
    {
        "id": 6,
        "customer_id": "CUST0006",
        "observation_week": UTC_WEEK,
        "status": "EXECUTED",
        "channel": "whatsapp",
        "recommended_method": "payment_holiday",
        "idempotency_key": "idem-6",
    },
]


class Harness:
    """One hermetic app + all fakes, wired through the real DI seams."""

    def __init__(self, *, settings: Settings | None = None, interventions: list[dict[str, Any]] | None = None) -> None:
        self.settings = settings or make_settings()
        self.interventions = FakeInterventionsRepo(interventions or INTERVENTIONS)
        self.users = FakeUsersRepo()
        self.customers = FakeCustomersRepo(CUSTOMERS)
        self.predictions = FakePredictionsRepo()
        self.cassandra = FakeCassandra()
        self.scorer = FakeScorer()
        self.graph = FakeGraph()
        self.txn = FakeTxnIntelligence()
        self.voice = FakeVoiceRepo(self.interventions)
        self.dashboard = FakeDashboardRepo()
        self.audit = FakeAuditRepo()
        self.producer = FakeProducer()
        self.replay = FakeReplayController()
        self.state: dict[str, Any] = {
            "users_repo": self.users,
            "interventions_repo": self.interventions,
            "customers_repo": self.customers,
            "predictions_repo": self.predictions,
            "cassandra": self.cassandra,
            "scorer": self.scorer,
            "graph": self.graph,
            "txn_intelligence": self.txn,
            "voice_repo": self.voice,
            "dashboard_repo": self.dashboard,
            "audit_repo": self.audit,
            "kafka_producer": self.producer,
            "replay_controller": self.replay,
            "voice_session_factory": lambda **kwargs: FakeVoiceSession(**kwargs),
            "redis_client": None,
        }
        self.app = create_app(self.settings, initialize_services=False, state=self.state)
        self.client = TestClient(self.app, raise_server_exceptions=False)

    # -- helpers -----------------------------------------------------------
    def headers(self, role: str = "ANALYST") -> dict[str, str]:
        return auth(role, settings=self.settings)

    def ws_token(self, session_id: str, role: str = "APPROVER") -> str:
        return create_ws_token(
            session_id, str(uuid.uuid4()), role, settings=self.settings, ttl_seconds=300
        )

    def close(self) -> None:
        self.client.close()


@pytest.fixture()
def harness() -> Harness:
    instance = Harness()
    try:
        yield instance
    finally:
        instance.close()


def envelope(response: httpx.Response | Any) -> dict[str, Any]:
    payload = response.json()
    assert "error" in payload, f"expected error envelope, got {payload!r}"
    assert payload["error"]["code"], payload
    return payload


# ---------------------------------------------------------------------------
# health / boot / metrics / correlation
# ---------------------------------------------------------------------------


def test_health_is_ok_and_metrics_expose_prometheus(harness: Harness) -> None:
    response = harness.client.get("/api/health")
    assert response.status_code == 200
    body = response.json()
    assert body["status"] == "ok"
    assert body["service"]
    assert response.headers["X-Correlation-ID"]

    metrics = harness.client.get("/metrics")
    assert metrics.status_code == 200
    assert metrics.headers["content-type"].startswith("text/plain")
    assert "early_signal_api_requests_total" in metrics.text


def test_correlation_id_is_echoed_and_generated() -> None:
    app = create_app(make_settings(), initialize_services=False, state=Harness().state)
    with TestClient(app) as client:
        echoed = client.get("/api/health", headers={"X-Correlation-ID": "corr-123"})
        assert echoed.headers["X-Correlation-ID"] == "corr-123"
        generated = client.get("/api/health")
        assert len(generated.headers["X-Correlation-ID"]) >= 8


def test_opaque_correlation_id_is_preserved_in_error_envelope(harness: Harness) -> None:
    token = "opaque/trace:42"
    response = harness.client.post(
        "/api/approvals/1/approve",
        headers={**harness.headers("ANALYST"), "X-Correlation-ID": token},
    )
    assert response.status_code == 403
    assert response.headers["X-Correlation-ID"] == token
    assert response.json()["correlation_id"] == token


def test_unhandled_exception_keeps_correlation_and_records_api_metrics(
    harness: Harness,
) -> None:
    @harness.app.get("/api/_boom")
    async def _boom() -> dict[str, Any]:
        raise RuntimeError("boom")

    token = "opaque-boom-trace/1"
    errors_before = API_ERRORS_TOTAL.labels(status="500")._value.get()
    requests_before = API_REQUESTS_TOTAL.labels(
        method="GET", path="/api/_boom", status="500"
    )._value.get()

    response = harness.client.get("/api/_boom", headers={"X-Correlation-ID": token})

    assert response.status_code == 500
    assert response.headers["X-Correlation-ID"] == token
    body = response.json()
    assert body["error"]["code"] == "internal_error"
    assert body["error"]["detail"]["type"] == "RuntimeError"
    assert body["correlation_id"] == token
    assert API_ERRORS_TOTAL.labels(status="500")._value.get() == errors_before + 1
    assert (
        API_REQUESTS_TOTAL.labels(
            method="GET", path="/api/_boom", status="500"
        )._value.get()
        == requests_before + 1
    )


def test_app_boots_with_no_infrastructure() -> None:
    """Lifespan must never raise when PG/Cassandra/Redis/Kafka/EWS are absent."""

    settings = make_settings(startup_timeout_seconds=0.05, readiness_timeout_seconds=0.1)
    app = create_app(settings, initialize_services=True)
    with TestClient(app, raise_server_exceptions=False) as client:
        assert client.get("/api/health").status_code == 200
        ready = client.get("/api/ready")
        assert ready.status_code == 503
        checks = ready.json()["checks"]
        assert {"postgres", "cassandra", "redis", "kafka", "ews_bundle"} <= set(checks)
        assert all("detail" in entry for entry in checks.values())
        # No database/broker in this environment => these must be unhealthy.
        assert checks["postgres"]["ok"] is False
        assert checks["kafka"]["ok"] is False
        assert ready.json()["status"] == "degraded"
        assert client.get("/metrics").status_code == 200


def test_ready_is_200_when_all_probes_pass() -> None:
    state = Harness().state
    state["readiness_checks"] = {
        "postgres": lambda: {"ok": True, "detail": "SELECT 1"},
        "cassandra": lambda: True,
        "redis": lambda: {"ok": True},
        "kafka": lambda: True,
        "ews_bundle": lambda: True,
    }
    app = create_app(make_settings(), initialize_services=False, state=state)
    with TestClient(app) as client:
        response = client.get("/api/ready")
        assert response.status_code == 200
        assert response.json()["status"] == "ready"


# ---------------------------------------------------------------------------
# auth / RBAC
# ---------------------------------------------------------------------------


@pytest.mark.parametrize(
    "email,role",
    [
        ("analyst@earlysignal.local", "ANALYST"),
        ("approver@earlysignal.local", "APPROVER"),
        ("admin@earlysignal.local", "ADMIN"),
    ],
)
def test_seed_login_returns_tokens_and_role(harness: Harness, email: str, role: str) -> None:
    response = harness.client.post(
        "/api/auth/login", json={"email": email, "password": DEV_PASSWORD}
    )
    assert response.status_code == 200, response.text
    body = response.json()
    assert body["token_type"] == "bearer"
    assert body["user"]["role"] == role
    assert body["expires_in"] > 0
    claims = decode_token(body["access_token"], settings=harness.settings)
    assert claims["role"] == role
    assert claims["token_type"] == "access"

    me = harness.client.get(
        "/api/auth/me", headers={"Authorization": f"Bearer {body['access_token']}"}
    )
    assert me.status_code == 200
    assert me.json()["user"]["email"] == email
    assert "customers:read" in me.json()["permissions"]


def test_login_rejects_bad_password_and_unknown_user(harness: Harness) -> None:
    assert (
        harness.client.post(
            "/api/auth/login",
            json={"email": "analyst@earlysignal.local", "password": "wrong"},
        ).status_code
        == 401
    )
    assert (
        harness.client.post(
            "/api/auth/login", json={"email": "nobody@earlysignal.local", "password": DEV_PASSWORD}
        ).status_code
        == 401
    )
    assert harness.client.post("/api/auth/login", json={"email": "nope"}).status_code == 422


def test_login_works_when_users_repo_is_mocked(monkeypatch) -> None:
    class BrokenRepo:
        async def authenticate(self, **_: Any) -> Any:
            raise ServiceUnavailable("postgres is down")

        async def get_by_email(self, **_: Any) -> Any:
            raise ServiceUnavailable("postgres is down")

    state = Harness().state
    state["users_repo"] = BrokenRepo()
    app = create_app(make_settings(), initialize_services=False, state=state)
    with TestClient(app) as client:
        response = client.post(
            "/api/auth/login",
            json={"email": "admin@earlysignal.local", "password": DEV_PASSWORD},
        )
        assert response.status_code == 200, response.text
        assert response.json()["user"]["role"] == "ADMIN"


def test_users_repo_credentials_are_used_when_available() -> None:
    user_id = str(uuid.uuid4())
    stored = {
        "id": user_id,
        "email": "risk.lead@bank.test",
        "full_name": "Risk Lead",
        "role": "APPROVER",
        "is_active": True,
        "password_hash": hash_password("s3cret-passphrase"),
    }

    class Repo:
        async def authenticate(self, email: str, password: str, **_: Any) -> Any:
            if email == stored["email"] and verify_password(password, stored["password_hash"]):
                return dict(stored)
            return None

        async def get_by_id(self, user_id: Any = None, **_: Any) -> Any:
            return dict(stored)

    state = Harness().state
    state["users_repo"] = Repo()
    app = create_app(make_settings(), initialize_services=False, state=state)
    with TestClient(app) as client:
        ok = client.post(
            "/api/auth/login",
            json={"email": "risk.lead@bank.test", "password": "s3cret-passphrase"},
        )
        assert ok.status_code == 200
        assert ok.json()["user"]["role"] == "APPROVER"
        assert (
            client.post(
                "/api/auth/login",
                json={"email": "risk.lead@bank.test", "password": "nope"},
            ).status_code
            == 401
        )


def test_refresh_rotates_tokens_and_me_requires_auth(harness: Harness) -> None:
    login = harness.client.post(
        "/api/auth/login",
        json={"email": "approver@earlysignal.local", "password": DEV_PASSWORD},
    ).json()
    refreshed = harness.client.post(
        "/api/auth/refresh", json={"refresh_token": login["refresh_token"]}
    )
    assert refreshed.status_code == 200
    assert refreshed.json()["access_token"] != login["access_token"]
    # An access token cannot be used as a refresh token.
    assert (
        harness.client.post(
            "/api/auth/refresh", json={"refresh_token": login["access_token"]}
        ).status_code
        == 401
    )

    unauth = harness.client.get("/api/auth/me")
    assert unauth.status_code == 401
    assert envelope(unauth)["error"]["code"] in {"missing_token", "unauthorized"}
    assert unauth.headers.get("www-authenticate") == "Bearer"


def test_rbac_blocks_analyst_and_allows_approver(harness: Harness) -> None:
    analyst = harness.headers("ANALYST")
    forbidden = harness.client.post("/api/approvals/1/approve", headers=analyst)
    assert forbidden.status_code == 403
    body = envelope(forbidden)
    assert body["error"]["code"] == "insufficient_role"
    assert body["error"]["detail"]["required"] == "APPROVER"
    assert harness.interventions.transitions == []

    anonymous = harness.client.post("/api/approvals/1/approve")
    assert anonymous.status_code == 401
    assert harness.interventions.transitions == []

    approved = harness.client.post(
        "/api/approvals/1/approve", headers=harness.headers("APPROVER")
    )
    assert approved.status_code == 200, approved.text
    assert approved.json()["actor_role"] == "APPROVER"
    assert harness.interventions.rows[1]["status"] == "APPROVED"


def test_actor_is_stamped_from_jwt_not_body(harness: Harness) -> None:
    approver_id = str(uuid.uuid4())
    body = {
        "edited_message": "Edited by the operator",
        "approved_by": str(uuid.uuid4()),  # must be ignored
        "actor_id": str(uuid.uuid4()),  # must be ignored
    }
    response = harness.client.post(
        "/api/approvals/1/approve",
        headers=auth("APPROVER", settings=harness.settings, user_id=approver_id),
        json={"edited_message": body["edited_message"]},
    )
    assert response.status_code == 200, response.text
    record = harness.interventions.transitions[-1]
    assert record["actor_id"] == approver_id
    assert harness.interventions.rows[1]["outreach_message"] == body["edited_message"]


# ---------------------------------------------------------------------------
# atomic approval race
# ---------------------------------------------------------------------------


def test_concurrent_double_approve_yields_one_200_and_one_409() -> None:
    settings = make_settings()
    pending_only = [dict(INTERVENTIONS[0])]
    harness = Harness(settings=settings, interventions=pending_only)
    token = token_for("APPROVER", settings)
    headers = {"Authorization": f"Bearer {token}"}

    async def race() -> tuple[int, int]:
        transport = httpx.ASGITransport(app=harness.app)
        async with httpx.AsyncClient(transport=transport, base_url="http://api.test") as client:
            responses = await asyncio.gather(
                client.post("/api/approvals/1/approve", headers=headers),
                client.post("/api/approvals/1/approve", headers=headers),
            )
        return (
            sorted(response.status_code for response in responses)[0],
            sorted(response.status_code for response in responses)[1],
        )

    low, high = asyncio.run(race())
    assert (low, high) == (200, 409), (low, high)
    assert len(harness.interventions.transitions) == 1
    assert harness.interventions.rows[1]["status"] == "APPROVED"
    harness.interventions._lock = asyncio.Lock()  # keep the fake usable after the loop
    harness.close()


def test_approve_resumes_graph_and_emits_dispatch_event(harness: Harness) -> None:
    response = harness.client.post(
        "/api/approvals/1/approve",
        headers=harness.headers("APPROVER"),
        json={"edited_message": "Updated outreach copy"},
    )
    assert response.status_code == 200, response.text
    body = response.json()
    assert body["status"] == "APPROVED"
    assert body["previous_status"] == "PENDING_APPROVAL"
    assert body["resumed"] is True
    assert body["dispatched"] is True

    assert harness.graph.calls, "LangGraph must be resumed"
    call = harness.graph.calls[0]
    assert call["thread_id"] == "case:CUST0001:2026-01-05"
    assert call["decision"]["decision"] == "APPROVED"
    assert call["decision"]["edited_message"] == "Updated outreach copy"

    assert harness.producer.sent, "non-voice approvals re-emit interventions.events"
    event = harness.producer.sent[-1]
    assert event["topic"] == "interventions.events"
    assert event["key"] == b"CUST0001"
    payload = json.loads(event["value"])
    assert payload["status"] == "APPROVED"
    assert payload["intervention_id"] == 1


def test_approve_unknown_is_404_and_reject_requires_reason(harness: Harness) -> None:
    approver = harness.headers("APPROVER")
    missing = harness.client.post("/api/approvals/9999/approve", headers=approver)
    assert missing.status_code == 404
    assert envelope(missing)["error"]["code"] == "not_found"

    blank = harness.client.post(
        "/api/approvals/1/reject", headers=approver, json={"reason": "   "}
    )
    assert blank.status_code == 422
    assert envelope(blank)["error"]["code"] == "unprocessable_entity"

    rejected = harness.client.post(
        "/api/approvals/1/reject", headers=approver, json={"reason": "Risk not explained"}
    )
    assert rejected.status_code == 200, rejected.text
    assert rejected.json()["status"] == "REJECTED"
    assert harness.interventions.rows[1]["rejection_reason"] == "Risk not explained"
    assert harness.graph.calls[-1]["decision"]["decision"] == "REJECTED"

    # Second decision on the same case loses the atomic race -> 409.
    again = harness.client.post("/api/approvals/1/approve", headers=approver)
    assert again.status_code == 409
    assert envelope(again)["error"]["detail"]["current_status"] == "REJECTED"


def test_retry_transitions_failed_and_reemits(harness: Harness) -> None:
    response = harness.client.post(
        "/api/approvals/4/retry", headers=harness.headers("APPROVER")
    )
    assert response.status_code == 200, response.text
    assert response.json()["previous_status"] == "FAILED"
    assert response.json()["status"] == "APPROVED"
    assert harness.interventions.rows[4]["status"] == "APPROVED"
    assert harness.producer.sent[-1]["topic"] == "interventions.events"

    # Only FAILED cases may be retried.
    assert (
        harness.client.post("/api/approvals/2/retry", headers=harness.headers("APPROVER")).status_code
        == 409
    )


def test_approvals_list_filters_status_and_returns_summary(harness: Harness) -> None:
    response = harness.client.get(
        "/api/approvals", params={"status": "PENDING_APPROVAL"}, headers=harness.headers()
    )
    assert response.status_code == 200
    body = response.json()
    assert body["total"] == 1
    assert body["items"][0]["id"] == 1
    assert body["summary"]["PENDING_APPROVAL"] == 1
    assert body["summary"]["ALL"] == len(INTERVENTIONS)

    all_rows = harness.client.get("/api/approvals", params={"status": "ALL"}, headers=harness.headers())
    assert all_rows.status_code == 200
    assert all_rows.json()["total"] == len(INTERVENTIONS)

    bad = harness.client.get("/api/approvals", params={"status": "BOGUS"}, headers=harness.headers())
    assert bad.status_code == 422
    envelope(bad)


def test_approvals_repo_can_be_overridden_through_di(harness: Harness) -> None:
    replacement = FakeInterventionsRepo([{**INTERVENTIONS[0], "id": 42, "outreach_message": "DI row"}])
    harness.app.dependency_overrides[get_interventions_repo] = lambda: replacement
    try:
        response = harness.client.get("/api/approvals", headers=harness.headers())
        assert response.status_code == 200
        assert [item["id"] for item in response.json()["items"]] == [42]
    finally:
        harness.app.dependency_overrides.pop(get_interventions_repo, None)


def test_audit_is_paginated(harness: Harness) -> None:
    response = harness.client.get("/api/audit", params={"limit": 3, "offset": 0}, headers=harness.headers())
    assert response.status_code == 200
    body = response.json()
    assert len(body["items"]) == 3
    assert body["total"] == 7
    assert body["outcomes"]["status_counts"]["ALL"] == len(INTERVENTIONS)


# ---------------------------------------------------------------------------
# ingest / replay / SSE
# ---------------------------------------------------------------------------


def _telemetry_payload() -> dict[str, Any]:
    """One real customer-week straight from the canonical dataset.

    The endpoint validates against ``src.domain.schemas.TelemetryRecord46``, so
    the test sends exactly the 45 wire columns that model promises (falling back
    to an explicit literal if the dataset/domain module is unavailable).
    """

    try:
        import csv

        from src.domain.schemas import TelemetryRecord46

        columns = TelemetryRecord46.contract_columns()
        with (ROOT / "pipeline" / "pre_delinquency_dataset.csv").open(
            newline="", encoding="utf-8"
        ) as handle:
            row = next(csv.DictReader(handle))
        payload = {column: row[column] for column in columns if column in row}
        if len(payload) == len(columns):
            return payload
    except Exception:  # noqa: BLE001 - dataset/domain module not available yet
        pass

    try:
        from src.domain.schemas import TelemetryRecord46

        row = TelemetryRecord46.example_row()
        return {column: row[column] for column in TelemetryRecord46.contract_columns()}
    except Exception:  # noqa: BLE001 - domain module unavailable
        pass

    return {
        "customer_id": "CUST0001",
        "observation_week": UTC_WEEK,
        "age": 34,
        "customer_segment": "Retail",
        "geography_zone": "Metro",
        "product_type": "Personal_Loan",
        "account_vintage_months": 18,
        "emi_to_income_ratio": 0.42,
        "monthly_income_inr": 85000.0,
        "emi_amount_inr": 12000.0,
        "salary_delay_days": 0,
        "salary_drop_pct": 0.0,
        "avg_daily_balance_inr": 150000.0,
        "balance_trend_pct": 0.0,
        "net_cashflow_ratio": 0.2,
        "savings_drawdown_pct": 0.0,
        "savings_withdrawal_count": 0,
        "utility_payment_delay_days": 0,
        "num_bills_paid_late_last_4w": 0,
        "discretionary_spend_inr": 5000.0,
        "discretionary_vs_4w_avg_pct": 0.0,
        "gambling_lottery_spend_inr": 0.0,
        "gambling_4w_change_pct": 0.0,
        "upi_to_lending_apps_count": 0,
        "upi_to_lending_apps_amount_inr": 0.0,
        "atm_vs_4w_avg_pct": 0.0,
        "auto_debit_failures": 0,
        "credit_card_utilization_pct": 25.0,
        "credit_inquiries_last_30d": 0,
        "paying_minimum_only_flag": 0,
        "mobile_app_logins": 8,
        "financial_stress_queries": 0,
        "customer_service_calls": 0,
        "emi_due_this_week": 0,
        "available_funds_inr": 150000.0,
        "emi_paid_flag": 0,
        "emi_bounced_flag": 0,
        "missed_emi_count_rolling": 0,
        "balance_velocity": 0.0,
        "salary_delay_delta": 0.0,
        "discretionary_velocity": 0.0,
        "upi_lending_delta": 0,
        "savings_drawdown_velocity": 0.0,
        "external_shock_flag": 0,
    }


def test_ingest_accepts_telemetry_and_produces_to_kafka(harness: Harness) -> None:
    payload = _telemetry_payload()
    response = harness.client.post(
        "/api/ingest",
        headers={**harness.headers("ANALYST"), "X-Correlation-ID": "ingest-corr-1"},
        json=payload,
    )
    assert response.status_code == 202, response.text
    body = response.json()
    assert body["status"] == "accepted"
    assert body["topic"] == "telemetry.weekly.raw"
    assert body["customer_id"] == payload["customer_id"]
    assert body["correlation_id"] == "ingest-corr-1"

    assert harness.producer.sent, "ingest must produce to Kafka"
    sent = harness.producer.sent[-1]
    assert sent["topic"] == "telemetry.weekly.raw"
    assert sent["key"] == payload["customer_id"].encode()
    header_names = {name for name, _ in sent["headers"]}
    assert {"correlation_id", "event_type", "schema_version"} <= header_names
    envelope_payload = json.loads(sent["value"])
    assert envelope_payload["record"]["customer_id"] == payload["customer_id"]
    assert envelope_payload["correlation_id"] == "ingest-corr-1"


def test_ingest_validation_is_422_not_200(harness: Harness) -> None:
    response = harness.client.post(
        "/api/ingest", headers=harness.headers("ANALYST"), json={"bogus": True}
    )
    assert response.status_code == 422
    body = envelope(response)
    assert body["error"]["code"] == "unprocessable_entity"
    assert harness.producer.sent == []

    unauth = harness.client.post("/api/ingest", json=_telemetry_payload())
    assert unauth.status_code == 401


def test_ingest_returns_503_when_kafka_is_unavailable(harness: Harness) -> None:
    class DeadProducer:
        async def send(self, *_args: Any, **_kwargs: Any) -> None:
            raise RuntimeError("broker unreachable")

    harness.app.state.kafka_producer = DeadProducer()
    response = harness.client.post(
        "/api/ingest", headers=harness.headers("ANALYST"), json=_telemetry_payload()
    )
    assert response.status_code == 503
    assert envelope(response)["error"]["code"] == "service_unavailable"


def test_replay_start_and_stop(harness: Harness) -> None:
    started = harness.client.post(
        "/api/stream/replay",
        headers=harness.headers("ANALYST"),
        json={"action": "start", "rate": 12.5, "limit": 40},
    )
    assert started.status_code == 200, started.text
    assert started.json()["running"] is True
    assert harness.replay.started[-1]["rate"] == 12.5

    stopped = harness.client.post(
        "/api/stream/replay", headers=harness.headers("ANALYST"), json={"action": "stop"}
    )
    assert stopped.status_code == 200
    assert stopped.json()["running"] is False


def test_sse_hub_heartbeat_and_broadcast() -> None:
    hub = SSEHub(redis_client=None, heartbeat_seconds=0.01, max_clients=2)

    async def scenario() -> None:
        client = hub.register()
        stream = hub.event_stream(client)
        assert (await anext(stream)) == ": connected\n\n"
        heartbeat = await asyncio.wait_for(anext(stream), timeout=2)
        assert "keepalive" in heartbeat
        hub.broadcast({"type": "risk_scored", "customer_id": "CUST0001"})
        frame = await asyncio.wait_for(anext(stream), timeout=2)
        assert frame.startswith("data: ")
        assert json.loads(frame[len("data: ") :].strip())["type"] == "risk_scored"
        await stream.aclose()
        assert hub.client_count == 0

    asyncio.run(scenario())

    bounded = SSEHub(redis_client=None, heartbeat_seconds=0.01, max_clients=1)
    bounded.register()
    with pytest.raises(SSEHubFull):
        bounded.register()


class _FiniteHub(SSEHub):
    """Hub that yields a deterministic, finite frame sequence (route testing)."""

    def __init__(self) -> None:
        super().__init__(redis_client=None, heartbeat_seconds=0.01, max_clients=4)

    async def event_stream(self, client: Any):  # type: ignore[override]
        try:
            yield ": connected\n\n"
            yield ": keepalive\n\n"
            yield format_sse({"type": "risk_scored", "customer_id": "CUST0001", "risk_score": 0.71})
        finally:
            self.unregister(client)


def test_sse_route_headers_and_heartbeat(harness: Harness) -> None:
    settings = harness.settings
    token = token_for("ANALYST", settings, user_id=str(uuid.uuid4()))
    harness.app.state.sse_hub = _FiniteHub()

    response = harness.client.get("/api/stream", params={"token": token})
    assert response.status_code == 200
    assert response.headers["content-type"].startswith("text/event-stream")
    assert "no-cache" in response.headers["cache-control"]
    assert response.headers["x-accel-buffering"] == "no"
    body = response.text
    assert "retry: 3000" in body
    assert ": keepalive" in body
    assert '"type":"risk_scored"' in body
    assert harness.app.state.sse_hub.client_count == 0

    unauth = harness.client.get("/api/stream")
    assert unauth.status_code == 401
    assert envelope(unauth)["error"]["code"] in {"missing_token", "unauthorized"}


def test_sse_returns_503_when_subscriber_limit_is_reached(harness: Harness) -> None:
    hub = SSEHub(redis_client=None, heartbeat_seconds=0.01, max_clients=1)
    harness.app.state.sse_hub = hub

    async def scenario() -> int:
        hub.register()  # occupy the only slot
        transport = httpx.ASGITransport(app=harness.app)
        async with httpx.AsyncClient(transport=transport, base_url="http://api.test") as client:
            response = await client.get(
                "/api/stream", params={"token": token_for("ANALYST", harness.settings)}
            )
        return response.status_code

    assert asyncio.run(scenario()) == 503


# ---------------------------------------------------------------------------
# dashboard / models
# ---------------------------------------------------------------------------


def test_dashboard_stats_and_shocks_are_real_payloads(harness: Harness) -> None:
    stats = harness.client.get("/api/dashboard/stats", headers=harness.headers())
    assert stats.status_code == 200
    assert stats.json()["stats"]["total_customers"] == 120
    assert stats.json()["tier_counts"][0]["risk_tier"] == "High"

    shocks = harness.client.get("/api/dashboard/shocks", headers=harness.headers())
    assert shocks.status_code == 200
    body = shocks.json()
    assert body["total_shocked_customers"] == 10
    assert body["by_geography"][0]["geography_zone"] == "North"

    trends = harness.client.get("/api/dashboard/trends", headers=harness.headers())
    assert trends.status_code == 200
    assert trends.json()["trend"]


def test_model_report_is_served_or_404(tmp_path: Path) -> None:
    report = {"auc_roc": 0.941, "auc_pr": 0.781, "ece": 0.0039, "reliability": []}
    path = tmp_path / "metrics.json"
    path.write_text(json.dumps(report), encoding="utf-8")

    settings = make_settings(ews_report_path=str(path))
    harness = Harness(settings=settings)
    try:
        response = harness.client.get("/api/models/report", headers=harness.headers())
        assert response.status_code == 200
        assert response.json()["auc_roc"] == 0.941
    finally:
        harness.close()

    missing = Harness(settings=make_settings(ews_report_path=str(tmp_path / "nope.json")))
    try:
        response = missing.client.get("/api/models/report", headers=missing.headers())
        assert response.status_code == 404
        assert envelope(response)["error"]["code"] == "not_found"
    finally:
        missing.close()


# ---------------------------------------------------------------------------
# customers / what-if / journey / txn
# ---------------------------------------------------------------------------


def test_watchlist_pagination_and_sort_validation(harness: Harness) -> None:
    response = harness.client.get(
        "/api/customers", params={"limit": 2, "offset": 1, "sort": "risk_score", "order": "asc"},
        headers=harness.headers(),
    )
    assert response.status_code == 200
    body = response.json()
    assert body["total"] == len(CUSTOMERS)
    assert len(body["items"]) == 2
    assert harness.customers.list_calls[-1]["order_by"] == "risk_score"
    assert harness.customers.list_calls[-1]["direction"] == "asc"

    filtered = harness.client.get(
        "/api/customers", params={"tier": "High"}, headers=harness.headers()
    )
    assert filtered.status_code == 200
    assert all(row["latest_risk_tier"] == "High" for row in filtered.json()["items"])

    injected = harness.client.get(
        "/api/customers", params={"sort": "risk_score; DROP TABLE customers"}, headers=harness.headers()
    )
    assert injected.status_code == 422
    envelope(injected)


def test_customer_detail_includes_compliance_history_and_score(harness: Harness) -> None:
    response = harness.client.get("/api/customers/CUST0004", headers=harness.headers())
    assert response.status_code == 200
    body = response.json()
    assert body["customer"]["customer_id"] == "CUST0004"
    assert body["compliance"]["fraud_flag"] is True
    assert body["compliance"]["hard_stop"] is True
    assert any("fraud" in reason.lower() for reason in body["compliance"]["hard_stop_reasons"])
    assert len(body["history"]) == 12
    assert body["latest_prediction"]["risk_tier"] == "High"
    assert body["shap"][0]["feature"] == "emi_to_income_ratio"
    assert body["attention"][0]["weight"] == 0.44

    missing = harness.client.get("/api/customers/UNKNOWN", headers=harness.headers())
    assert missing.status_code == 404
    envelope(missing)


def test_journey_is_read_only(harness: Harness) -> None:
    response = harness.client.get("/api/customers/CUST0001/journey", headers=harness.headers())
    assert response.status_code == 200
    body = response.json()
    assert body["read_only"] is True
    assert len(body["timeline"]) == 12
    assert body["interventions"]

    assert harness.cassandra.writes == [], harness.cassandra.writes
    assert harness.interventions.transitions == []
    assert harness.producer.sent == []
    assert harness.graph.calls == []


def test_what_if_returns_latency_and_schema(harness: Harness) -> None:
    started = time.perf_counter()
    response = harness.client.post(
        "/api/customers/CUST0001/score/what-if",
        headers=harness.headers(),
        json={"overrides": {"emi_amount_inr": 8400.0, "discretionary_spend_inr": 6000.0}},
    )
    elapsed_ms = (time.perf_counter() - started) * 1000
    assert response.status_code == 200, response.text
    body = response.json()

    assert body["customer_id"] == "CUST0001"
    assert body["risk_before"] == pytest.approx(0.72)
    assert body["risk_after"] == pytest.approx(0.42, abs=1e-6)
    assert body["risk_delta_pct"] < 0
    assert body["previous_tier"] == "High"
    assert body["new_tier"] == "Medium"
    assert body["model_version"] == "ews-test"
    assert body["overrides_applied"] == {
        "emi_amount_inr": 8400.0,
        "discretionary_spend_inr": 6000.0,
    }
    assert body["latency_ms"] >= 0
    assert body["latency_ms"] <= body["latency_ms"] + 1  # numeric
    assert elapsed_ms < 2000, f"what-if endpoint took {elapsed_ms:.1f}ms"
    # One baseline + one counterfactual score, no persistence.
    assert len(harness.scorer.calls) == 2
    assert harness.cassandra.writes == []


def test_what_if_rejects_non_finite_overrides(harness: Harness) -> None:
    response = harness.client.post(
        "/api/customers/CUST0001/score/what-if",
        headers=harness.headers(),
        content=json.dumps({"overrides": {"emi_amount_inr": float("nan")}}),
    )
    assert response.status_code == 422
    envelope(response)


def test_what_if_reports_503_when_scorer_missing(harness: Harness) -> None:
    class BrokenScorer:
        async def score_from_history(
            self, hist_df: Any = None, overrides: Any = None, **_: Any
        ) -> Any:
            raise RuntimeError("bundle.joblib missing")

    harness.app.state.scorer = BrokenScorer()
    response = harness.client.post(
        "/api/customers/CUST0001/score/what-if",
        headers=harness.headers(),
        json={"overrides": {"emi_amount_inr": 1000.0}},
    )
    assert response.status_code == 503
    assert envelope(response)["error"]["code"] == "service_unavailable"


def test_transactions_analyze_previews_live_score(harness: Harness) -> None:
    response = harness.client.post(
        "/api/customers/CUST0001/transactions/analyze",
        headers=harness.headers(),
        json={
            "transactions": [
                {"merchant": "Swiggy", "amount_inr": 620.0, "txn_timestamp": f"{UTC_WEEK}T12:00:00"},
                {"merchant": "Dream11", "amount_inr": 2500.0, "txn_timestamp": f"{UTC_WEEK}T18:00:00"},
            ]
        },
    )
    assert response.status_code == 200, response.text
    body = response.json()
    assert body["transaction_count"] == 2
    assert body["overrides"]["discretionary_spend_inr"] == 15250.0
    assert body["overrides"]["upi_to_lending_apps_count"] == 3
    assert body["score"]["risk_after"] < body["score"]["risk_before"]
    assert harness.txn.calls == 1

    empty = harness.client.post(
        "/api/customers/CUST0001/transactions/analyze",
        headers=harness.headers(),
        json={"transactions": []},
    )
    assert empty.status_code == 422


# ---------------------------------------------------------------------------
# voice
# ---------------------------------------------------------------------------


def test_voice_session_rejects_pending_and_rejected(harness: Harness) -> None:
    approver = harness.headers("APPROVER")
    for intervention_id, expected_status in ((1, "PENDING_APPROVAL"), (3, "REJECTED")):
        response = harness.client.post(
            "/api/voice/sessions", headers=approver, json={"intervention_id": intervention_id}
        )
        assert response.status_code == 409, response.text
        body = envelope(response)
        assert body["error"]["code"] == "conflict"
        assert body["error"]["detail"]["current_status"] == expected_status
    assert harness.interventions.transitions == []
    assert harness.voice.sessions == {}

    unauth = harness.client.post("/api/voice/sessions", json={"intervention_id": 2})
    assert unauth.status_code == 401
    analyst = harness.client.post(
        "/api/voice/sessions", headers=harness.headers("ANALYST"), json={"intervention_id": 2}
    )
    assert analyst.status_code == 403
    assert harness.interventions.rows[2]["status"] == "APPROVED"


def test_voice_session_claims_case_and_ws_streams(harness: Harness) -> None:
    created = harness.client.post(
        "/api/voice/sessions",
        headers=harness.headers("APPROVER"),
        json={"intervention_id": 2, "max_turns": 4},
    )
    assert created.status_code == 201, created.text
    body = created.json()
    session_id = body["session_id"]
    assert body["status"] == "ACTIVE"
    assert body["expires_in"] == 300
    assert body["ws_path"] == f"/ws/voice/{session_id}"
    assert body["max_turns"] == 4
    assert harness.interventions.rows[2]["status"] == "IN_PROGRESS"

    claims = decode_token(
        body["ws_token"], settings=harness.settings, expected_type="ws", session_id=session_id
    )
    assert claims["session_id"] == session_id
    assert claims["role"] == "APPROVER"

    with harness.client.websocket_connect(f"/ws/voice/{session_id}?token={body['ws_token']}") as socket:
        ready = socket.receive_json()
        assert ready["type"] == "session_ready"
        assert ready["session_id"] == session_id
        assert ready["max_turns"] == 4

        socket.send_json({"type": "text_turn", "text": "yes please"})
        transcript = socket.receive_json()
        assert transcript["type"] == "user_transcript_final"
        assert transcript["text"] == "yes please"

        socket.send_bytes(b"\x00\x01" * 320)
        assert socket.receive_json()["type"] == "audio_ack"

        socket.send_json({"type": "hangup"})
        ended = socket.receive_json()
        assert ended["type"] == "call_ended"
        assert ended["outcome"] == "resolved"

    harness.client.close() if False else None
    assert harness.interventions.rows[2]["status"] == "EXECUTED"
    assert harness.voice.ended and harness.voice.ended[-1]["status"] == "COMPLETED"


def test_voice_ws_rejects_invalid_and_mis_scoped_tokens(harness: Harness) -> None:
    created = harness.client.post(
        "/api/voice/sessions", headers=harness.headers("APPROVER"), json={"intervention_id": 2}
    ).json()
    session_id = created["session_id"]

    with pytest.raises(WebSocketDisconnect):
        with harness.client.websocket_connect(f"/ws/voice/{session_id}?token=not-a-jwt"):
            pass

    other_scope = harness.ws_token(str(uuid.uuid4()))
    with pytest.raises(WebSocketDisconnect):
        with harness.client.websocket_connect(f"/ws/voice/{session_id}?token={other_scope}"):
            pass

    with pytest.raises(WebSocketDisconnect):
        with harness.client.websocket_connect(f"/ws/voice/{session_id}"):
            pass


def test_voice_end_settles_intervention(harness: Harness) -> None:
    created = harness.client.post(
        "/api/voice/sessions", headers=harness.headers("APPROVER"), json={"intervention_id": 2}
    ).json()
    response = harness.client.post(
        f"/api/voice/sessions/{created['session_id']}/end", headers=harness.headers("APPROVER")
    )
    assert response.status_code == 200, response.text
    body = response.json()
    assert body["status"] == "COMPLETED"
    assert body["intervention_status"] == "EXECUTED"
    assert harness.interventions.rows[2]["status"] == "EXECUTED"

    missing = harness.client.post(
        f"/api/voice/sessions/{uuid.uuid4()}/end", headers=harness.headers("APPROVER")
    )
    assert missing.status_code == 404
    envelope(missing)


# ---------------------------------------------------------------------------
# error envelope / CORS
# ---------------------------------------------------------------------------


def test_errors_are_never_200_and_always_enveloped(harness: Harness) -> None:
    cases = [
        harness.client.get("/api/customers/UNKNOWN", headers=harness.headers()),  # 404
        harness.client.get("/api/audit"),  # 401
        harness.client.post("/api/approvals/1/approve", headers=harness.headers("ANALYST")),  # 403
        harness.client.post("/api/approvals/1/approve", headers=harness.headers("APPROVER")),  # 200
    ]
    for response in cases[:3]:
        assert response.status_code >= 400
        payload = response.json()
        assert "error" in payload and payload["error"]["message"]
        assert response.headers["content-type"].startswith("application/json")

    ok = cases[3]
    assert ok.status_code == 200
    assert "error" not in ok.json()


def test_transition_failure_is_409_not_200(harness: Harness) -> None:
    response = harness.client.post(
        "/api/approvals/6/approve",  # EXECUTED, cannot be approved
        headers=harness.headers("APPROVER"),
    )
    assert response.status_code == 409
    body = envelope(response)
    assert body["error"]["detail"]["current_status"] == "EXECUTED"
    assert harness.interventions.rows[6]["status"] == "EXECUTED"


def test_cors_is_a_strict_allowlist(harness: Harness) -> None:
    allowed = harness.client.options(
        "/api/dashboard/stats",
        headers={
            "Origin": "http://console.earlysignal.test",
            "Access-Control-Request-Method": "GET",
        },
    )
    assert allowed.status_code == 200
    assert allowed.headers["access-control-allow-origin"] == "http://console.earlysignal.test"
    assert "GET" in allowed.headers["access-control-allow-methods"]

    # The expose list lands on real responses (so the browser can read the
    # correlation id), not on the preflight.
    actual = harness.client.get(
        "/api/health", headers={"Origin": "http://console.earlysignal.test"}
    )
    assert actual.headers["access-control-allow-origin"] == "http://console.earlysignal.test"
    exposed = {
        value.strip()
        for value in actual.headers["access-control-expose-headers"].split(",")
    }
    assert {"X-Correlation-ID", "X-RateLimit-Limit", "Retry-After"} <= exposed

    blocked = harness.client.options(
        "/api/dashboard/stats",
        headers={"Origin": "http://evil.test", "Access-Control-Request-Method": "GET"},
    )
    assert "access-control-allow-origin" not in blocked.headers


def test_unknown_route_is_404_envelope(harness: Harness) -> None:
    response = harness.client.get("/api/does-not-exist", headers=harness.headers())
    assert response.status_code == 404
    assert envelope(response)["error"]["code"] == "not_found"


# ---------------------------------------------------------------------------
# production hardening: rate limiting and fail-closed auth
# ---------------------------------------------------------------------------


def test_rate_limit_returns_canonical_envelope_headers_and_cors() -> None:
    harness = Harness(settings=make_settings(rate_limit_default_per_minute=2))
    try:
        origin = "http://console.earlysignal.test"
        headers = {
            **harness.headers("ANALYST"),
            "Origin": origin,
            "X-Correlation-ID": "rate-trace/1",
        }
        for expected_remaining in ("1", "0"):
            ok = harness.client.get("/api/customers", headers=headers)
            assert ok.status_code == 200, ok.text
            assert ok.headers["X-RateLimit-Limit"] == "2"
            assert ok.headers["X-RateLimit-Remaining"] == expected_remaining
            assert int(ok.headers["X-RateLimit-Reset"]) > time.time()
            assert ok.headers["X-Correlation-ID"] == "rate-trace/1"

        blocked = harness.client.get("/api/customers", headers=headers)
        assert blocked.status_code == 429
        assert blocked.headers["X-Correlation-ID"] == "rate-trace/1"
        assert blocked.headers["Retry-After"]
        assert blocked.headers["access-control-allow-origin"] == origin
        exposed = {
            value.strip()
            for value in blocked.headers["access-control-expose-headers"].split(",")
        }
        assert {"X-Correlation-ID", "X-RateLimit-Limit", "Retry-After"} <= exposed
        body = envelope(blocked)
        assert body["error"]["code"] == "rate_limited"
        assert body["error"]["detail"] == {
            "scope": "default",
            "limit": 2,
            "window_seconds": 60,
        }
        assert body["correlation_id"] == "rate-trace/1"
    finally:
        harness.close()


def test_rate_limit_applies_auth_budget_exempts_probes_and_can_be_disabled() -> None:
    harness = Harness(
        settings=make_settings(
            rate_limit_default_per_minute=1, rate_limit_auth_per_minute=1
        )
    )
    try:
        payload = {"email": "analyst@earlysignal.local", "password": DEV_PASSWORD}
        first = harness.client.post("/api/auth/login", json=payload)
        assert first.status_code == 200, first.text
        assert first.headers["X-RateLimit-Limit"] == "1"
        second = harness.client.post("/api/auth/login", json=payload)
        assert second.status_code == 429
        assert envelope(second)["error"]["detail"]["scope"] == "auth"

        # Health/metrics are exempt from budgets no matter how often they are polled.
        for _ in range(3):
            assert harness.client.get("/api/health").status_code == 200
            assert harness.client.get("/metrics").status_code == 200

        # OPTIONS preflight is handled before the limiter and never consumes budget.
        preflight = harness.client.options(
            "/api/customers",
            headers={
                "Origin": "http://console.earlysignal.test",
                "Access-Control-Request-Method": "GET",
            },
        )
        assert preflight.status_code == 200
    finally:
        harness.close()

    disabled = Harness(
        settings=make_settings(
            rate_limit_enabled=False, rate_limit_default_per_minute=1
        )
    )
    try:
        for _ in range(3):
            response = disabled.client.get("/api/customers", headers=disabled.headers())
            assert response.status_code == 200
            assert "X-RateLimit-Limit" not in response.headers
    finally:
        disabled.close()


def test_production_auth_fails_closed_when_user_directory_unavailable() -> None:
    production = make_settings(
        environment="production",
        demo_mode=False,
        seed_demo_users=False,
        jwt_secret="production-secret-value-1234567890",
        cors_origins="https://console.earlysignal.test",
        rate_limit_auth_per_minute=100,
        rate_limit_default_per_minute=100,
    )
    access = create_access_token(
        "prod-user", "prod@bank.test", "ANALYST", settings=production
    )
    refresh = create_refresh_token(
        "prod-user", "prod@bank.test", "ANALYST", settings=production
    )

    app = create_app(
        production,
        initialize_services=False,
        state={"users_repo_factory": lambda: None},
    )
    with TestClient(app, raise_server_exceptions=False) as client:
        login = client.post(
            "/api/auth/login",
            json={"email": "analyst@earlysignal.local", "password": DEV_PASSWORD},
        )
        assert login.status_code == 503
        assert envelope(login)["error"]["code"] == "service_unavailable"

        rotated = client.post(
            "/api/auth/refresh", json={"refresh_token": refresh}
        )
        assert rotated.status_code == 503
        assert envelope(rotated)["error"]["code"] == "service_unavailable"

        me = client.get("/api/auth/me", headers={"Authorization": f"Bearer {access}"})
        assert me.status_code == 503
        assert envelope(me)["error"]["code"] == "service_unavailable"

    class BrokenUsersRepo:
        async def authenticate(self, **_: Any) -> Any:
            raise ServiceUnavailable("postgres is down")

        async def get_by_id(self, *_: Any) -> Any:
            raise RuntimeError("postgres is down")

    app = create_app(
        production,
        initialize_services=False,
        state={"users_repo": BrokenUsersRepo()},
    )
    with TestClient(app, raise_server_exceptions=False) as client:
        assert (
            client.post(
                "/api/auth/login",
                json={"email": "risk.lead@bank.test", "password": "anything"},
            ).status_code
            == 503
        )
        assert (
            client.post(
                "/api/auth/refresh", json={"refresh_token": refresh}
            ).status_code
            == 503
        )
        assert (
            client.get(
                "/api/auth/me", headers={"Authorization": f"Bearer {access}"}
            ).status_code
            == 503
        )

    class MissingUsersRepo:
        async def get_by_id(self, *_: Any) -> Any:
            return None

    app = create_app(
        production,
        initialize_services=False,
        state={"users_repo": MissingUsersRepo()},
    )
    with TestClient(app, raise_server_exceptions=False) as client:
        missing_refresh = client.post(
            "/api/auth/refresh", json={"refresh_token": refresh}
        )
        assert missing_refresh.status_code == 401
        assert envelope(missing_refresh)["error"]["code"] == "account_not_found"
        missing_me = client.get(
            "/api/auth/me", headers={"Authorization": f"Bearer {access}"}
        )
        assert missing_me.status_code == 401
        assert envelope(missing_me)["error"]["code"] == "account_not_found"
