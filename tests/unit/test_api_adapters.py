"""Unit contracts for the async-only API data-access adapters."""

from __future__ import annotations

import uuid
from typing import Any

import pytest

from src.api.adapters import (
    AuditAdapter,
    CustomersAdapter,
    InterventionsAdapter,
    UsersAdapter,
    VoiceAdapter,
    build_default,
)
from src.api.errors import ServiceUnavailable


class _Result:
    def __init__(self, value: int) -> None:
        self._value = value

    def scalar_one(self) -> int:
        return self._value


class _Session:
    def __init__(self) -> None:
        self.commits = 0
        self.rollbacks = 0
        self.closes = 0
        self.executes = 0

    async def commit(self) -> None:
        self.commits += 1

    async def rollback(self) -> None:
        self.rollbacks += 1

    async def close(self) -> None:
        self.closes += 1

    async def execute(self, _statement: Any) -> _Result:
        self.executes += 1
        return _Result(7)


class _Factory:
    def __init__(self) -> None:
        self.sessions: list[_Session] = []

    def __call__(self) -> _Session:
        session = _Session()
        self.sessions.append(session)
        return session


async def test_postgres_adapters_use_one_async_transaction_scope() -> None:
    factory = _Factory()
    calls: list[dict[str, Any]] = []

    async def get_by_id(session: Any, intervention_id: int) -> dict[str, Any]:
        calls.append({"op": "get", "session": session, "id": intervention_id})
        return {"id": intervention_id, "status": "PENDING_APPROVAL"}

    async def transition(session: Any, intervention_id: int, **kwargs: Any) -> dict[str, Any]:
        calls.append({"op": "transition", "session": session, "id": intervention_id, **kwargs})
        return {"id": intervention_id, "status": kwargs["target_status"]}

    repo = type("Repo", (), {"get_by_id": staticmethod(get_by_id), "transition": staticmethod(transition)})
    adapter = InterventionsAdapter(factory)
    adapter._repo = lambda: repo  # type: ignore[method-assign]

    actor_id = uuid.uuid4()
    fetched = await adapter.get(5)
    assert fetched == {"id": 5, "status": "PENDING_APPROVAL"}

    updated = await adapter.transition(
        5,
        allowed=("PENDING_APPROVAL",),
        target_status="APPROVED",
        actor_id=str(actor_id),
        actor_role="APPROVER",
        updates={"outreach_message": "edited", "status": "IGNORED", "unknown": "dropped"},
    )
    assert updated == {"id": 5, "status": "APPROVED"}
    assert [call["op"] for call in calls] == ["get", "transition"]
    assert calls[0]["session"] is factory.sessions[0]
    assert factory.sessions[0].commits == 0
    assert factory.sessions[0].closes == 1
    assert calls[1]["session"] is factory.sessions[1]
    assert factory.sessions[1].commits == 1
    assert factory.sessions[1].closes == 1
    assert calls[1]["allowed"] == ("PENDING_APPROVAL",)
    assert calls[1]["target_status"] == "APPROVED"
    assert calls[1]["actor_id"] == actor_id
    assert calls[1]["actor_role"] == "APPROVER"
    assert calls[1]["extra_updates"] == {"outreach_message": "edited"}
    assert calls[1]["commit"] is False


def test_default_adapters_resolve_canonical_repo_modules() -> None:
    expected = {
        "users_repo": "src.storage.postgres.repos.users",
        "customers_repo": "src.storage.postgres.repos.customers",
        "predictions_repo": "src.storage.postgres.repos.predictions",
        "interventions_repo": "src.storage.postgres.repos.interventions",
        "voice_repo": "src.storage.postgres.repos.voice",
        "dashboard_repo": "src.storage.postgres.repos.dashboard",
        "audit_repo": "src.storage.postgres.repos.interventions",
    }
    for name, module_name in expected.items():
        adapter = build_default(name)
        assert adapter is not None
        assert adapter._repo().__name__ == module_name
    voice = build_default("voice_repo")
    assert voice is not None
    assert voice._interventions_repo().__name__ == "src.storage.postgres.repos.interventions"


async def test_missing_repo_module_maps_import_error_to_service_unavailable() -> None:
    adapter = CustomersAdapter(_Factory())

    def missing():
        raise ImportError("repo dependency missing")

    adapter.repo_loader = missing  # type: ignore[method-assign]
    with pytest.raises(ServiceUnavailable, match="customers repository is not available"):
        await adapter.get("CUST1")


async def test_postgres_adapters_do_not_fall_back_to_sync_callables() -> None:
    factory = _Factory()

    def sync_get(_session: Any, _customer_id: str) -> dict[str, Any]:
        return {"customer_id": "CUST1"}

    repo = type("Repo", (), {"get": staticmethod(sync_get)})
    adapter = CustomersAdapter(factory)
    adapter._repo = lambda: repo  # type: ignore[method-assign]

    with pytest.raises(ServiceUnavailable, match="customers repository operation failed"):
        await adapter.get("CUST1")
    assert factory.sessions[-1].commits == 0
    assert factory.sessions[-1].rollbacks == 1
    assert factory.sessions[-1].closes == 1


async def test_failed_voice_start_rolls_back_and_never_commits() -> None:
    factory = _Factory()
    calls: list[dict[str, Any]] = []

    async def get_by_id(session: Any, intervention_id: int) -> dict[str, Any]:
        return {"id": intervention_id, "status": "APPROVED", "customer_id": "CUST1"}

    async def transition(session: Any, intervention_id: int, **kwargs: Any) -> dict[str, Any]:
        calls.append({"op": "transition", "session": session, **kwargs})
        return {"id": intervention_id, "status": kwargs["target_status"], "customer_id": "CUST1"}

    async def create_session(session: Any, *args: Any, **kwargs: Any) -> dict[str, Any]:
        calls.append({"op": "create_session", "session": session, "args": args, **kwargs})
        raise RuntimeError("insert failed")

    interventions_repo = type(
        "InterventionsRepo",
        (), {"get_by_id": staticmethod(get_by_id), "transition": staticmethod(transition)},
    )
    voice_repo = type("VoiceRepo", (), {"create_session": staticmethod(create_session)})
    adapter = VoiceAdapter(factory)
    adapter._repo = lambda: voice_repo  # type: ignore[method-assign]
    adapter.interventions_loader = lambda: interventions_repo  # type: ignore[method-assign]

    with pytest.raises(ServiceUnavailable):
        await adapter.start_session(intervention_id=2, max_turns=4)
    assert [call["op"] for call in calls] == ["transition", "create_session"]
    assert calls[0]["session"] is calls[1]["session"] is factory.sessions[-1]
    assert factory.sessions[-1].commits == 0
    assert factory.sessions[-1].rollbacks == 1
    assert factory.sessions[-1].closes == 1


async def test_voice_start_rejection_paths_do_not_write_or_commit() -> None:
    factory = _Factory()
    writes: list[str] = []
    state = {"status": "PENDING_APPROVAL", "transition": None}

    async def get_by_id(session: Any, intervention_id: int) -> dict[str, Any]:
        return {"id": intervention_id, "status": state["status"], "customer_id": "CUST1"}

    async def transition(session: Any, intervention_id: int, **kwargs: Any) -> dict[str, Any] | None:
        writes.append("transition")
        return state["transition"]

    async def create_session(session: Any, *args: Any, **kwargs: Any) -> dict[str, Any]:
        writes.append("create_session")
        return {"session_id": "s-1"}

    interventions_repo = type(
        "InterventionsRepo",
        (), {"get_by_id": staticmethod(get_by_id), "transition": staticmethod(transition)},
    )
    voice_repo = type("VoiceRepo", (), {"create_session": staticmethod(create_session)})
    adapter = VoiceAdapter(factory)
    adapter._repo = lambda: voice_repo  # type: ignore[method-assign]
    adapter.interventions_loader = lambda: interventions_repo  # type: ignore[method-assign]

    conflict = await adapter.start_session(intervention_id=2)
    assert conflict == {"outcome": "conflict", "current_status": "PENDING_APPROVAL"}
    assert writes == []
    assert factory.sessions[-1].commits == 0

    state["status"] = "APPROVED"
    race = await adapter.start_session(intervention_id=2)
    assert race == {"outcome": "race"}
    assert writes == ["transition"]
    assert factory.sessions[-1].commits == 0

    async def missing_get(session: Any, intervention_id: int) -> None:
        return None

    interventions_repo = type("InterventionsRepo", (), {"get_by_id": staticmethod(missing_get)})
    adapter.interventions_loader = lambda: interventions_repo  # type: ignore[method-assign]
    missing = await adapter.start_session(intervention_id=99)
    assert missing == {"outcome": "not_found"}
    assert factory.sessions[-1].commits == 0


async def test_canonical_adapters_commit_writes_and_count_audit_in_one_session() -> None:
    factory = _Factory()
    started_calls: list[dict[str, Any]] = []

    async def get_by_id(session: Any, intervention_id: int) -> dict[str, Any]:
        started_calls.append({"op": "get", "session": session, "id": intervention_id})
        return {"id": intervention_id, "status": "APPROVED", "customer_id": "CUST1"}

    async def transition(session: Any, intervention_id: int, **kwargs: Any) -> dict[str, Any]:
        started_calls.append({"op": "transition", "session": session, **kwargs})
        return {"id": intervention_id, "status": kwargs["target_status"], "customer_id": "CUST1"}

    async def create_session(
        session: Any, customer_id: str, intervention_id: int, **kwargs: Any
    ) -> dict[str, Any]:
        started_calls.append(
            {
                "op": "create_session",
                "session": session,
                "customer_id": customer_id,
                "intervention_id": intervention_id,
                **kwargs,
            }
        )
        return {
            "session_id": "s-1",
            "customer_id": customer_id,
            "intervention_id": intervention_id,
            "status": "ACTIVE",
            "max_turns": kwargs["max_turns"],
        }

    interventions_repo = type(
        "InterventionsRepo",
        (), {"get_by_id": staticmethod(get_by_id), "transition": staticmethod(transition)},
    )
    voice_repo = type("VoiceRepo", (), {"create_session": staticmethod(create_session)})
    voice = VoiceAdapter(factory)
    voice._repo = lambda: voice_repo  # type: ignore[method-assign]
    voice.interventions_loader = lambda: interventions_repo  # type: ignore[method-assign]

    actor_id = uuid.uuid4()
    started = await voice.start_session(
        intervention_id=2, max_turns=4, actor_id=str(actor_id), actor_role="APPROVER"
    )
    assert started["outcome"] == "started"
    assert started["session"]["session_id"] == "s-1"
    assert started["intervention"]["status"] == "IN_PROGRESS"
    assert [call["op"] for call in started_calls] == ["get", "transition", "create_session"]
    assert all(call["session"] is factory.sessions[-1] for call in started_calls)
    assert started_calls[1]["allowed"] == ("APPROVED",)
    assert started_calls[1]["target_status"] == "IN_PROGRESS"
    assert started_calls[1]["actor_id"] == actor_id
    assert started_calls[1]["commit"] is False
    assert started_calls[2]["commit"] is False
    assert started_calls[2]["max_turns"] == 4
    assert factory.sessions[-1].commits == 1
    assert factory.sessions[-1].closes == 1

    audit_calls: list[dict[str, Any]] = []

    async def audit_list(session: Any, **kwargs: Any) -> list[dict[str, Any]]:
        audit_calls.append({"op": "list", "session": session, **kwargs})
        return [{"id": 1}, {"id": 2}]

    async def audit_count(session: Any, **kwargs: Any) -> int:
        audit_calls.append({"op": "count", "session": session, **kwargs})
        return 7

    audit_repo = type(
        "AuditRepo",
        (), {"audit_list": staticmethod(audit_list), "audit_count": staticmethod(audit_count)},
    )
    audit = AuditAdapter(factory)
    audit._repo = lambda: audit_repo  # type: ignore[method-assign]

    page = await audit.list_audit(limit=2, offset=1, entity_type="intervention", entity_id="5")
    assert page == {"items": [{"id": 1}, {"id": 2}], "total": 7}
    assert audit_calls[0]["op"] == "list"
    assert audit_calls[1]["op"] == "count"
    assert audit_calls[0]["session"] is audit_calls[1]["session"] is factory.sessions[-1]
    assert audit_calls[0]["limit"] == 2
    assert audit_calls[0]["offset"] == 1
    assert audit_calls[0]["entity_type"] == "intervention"
    assert audit_calls[0]["entity_id"] == "5"
    assert audit_calls[1]["entity_type"] == "intervention"
    assert audit_calls[1]["entity_id"] == "5"
    assert factory.sessions[-1].commits == 0
    assert factory.sessions[-1].closes == 1


async def test_interventions_status_counts_uses_grouped_repo_query() -> None:
    factory = _Factory()
    calls: list[Any] = []

    async def status_counts(session: Any) -> dict[str, int]:
        calls.append(session)
        return {"APPROVED": 2, "ALL": 2}

    async def list_interventions(*args: Any, **kwargs: Any) -> dict[str, Any]:
        raise AssertionError("status_counts must not page through list_interventions")

    repo = type(
        "Repo",
        (),
        {
            "status_counts": staticmethod(status_counts),
            "list_interventions": staticmethod(list_interventions),
        },
    )
    adapter = InterventionsAdapter(factory)
    adapter._repo = lambda: repo  # type: ignore[method-assign]

    assert await adapter.status_counts() == {"APPROVED": 2, "ALL": 2}
    assert calls == [factory.sessions[-1]]
    assert factory.sessions[-1].commits == 0


async def test_voice_finish_settles_intervention_in_same_transaction() -> None:
    factory = _Factory()
    calls: list[dict[str, Any]] = []

    async def end_session(session: Any, session_id: Any, **kwargs: Any) -> dict[str, Any]:
        calls.append({"op": "end", "session": session, "session_id": session_id, **kwargs})
        return {
            "session_id": session_id,
            "intervention_id": 5,
            "status": kwargs["status"],
            "outcome": kwargs["outcome"],
        }

    async def transition(session: Any, intervention_id: int, **kwargs: Any) -> dict[str, Any]:
        calls.append({"op": "transition", "session": session, "id": intervention_id, **kwargs})
        return {"id": intervention_id, "status": kwargs["target_status"]}

    voice_repo = type("VoiceRepo", (), {"end_session": staticmethod(end_session)})
    interventions_repo = type("InterventionsRepo", (), {"transition": staticmethod(transition)})
    adapter = VoiceAdapter(factory)
    adapter._repo = lambda: voice_repo  # type: ignore[method-assign]
    adapter.interventions_loader = lambda: interventions_repo  # type: ignore[method-assign]

    actor_id = uuid.uuid4()
    finished = await adapter.finish_session(
        "s-1",
        status="COMPLETED",
        outcome="resolved",
        actor_id=str(actor_id),
        actor_role="APPROVER",
    )
    assert finished is not None
    assert finished["session"]["status"] == "COMPLETED"
    assert finished["intervention_status"] == "EXECUTED"
    assert [call["op"] for call in calls] == ["end", "transition"]
    assert calls[0]["session"] is calls[1]["session"] is factory.sessions[-1]
    assert calls[0]["commit"] is False
    assert calls[1]["allowed"] == ("IN_PROGRESS",)
    assert calls[1]["target_status"] == "EXECUTED"
    assert calls[1]["actor_id"] == actor_id
    assert calls[1]["commit"] is False
    assert factory.sessions[-1].commits == 1
    assert factory.sessions[-1].closes == 1


async def test_voice_finish_rolls_back_when_settlement_fails() -> None:
    factory = _Factory()

    async def end_session(session: Any, session_id: Any, **kwargs: Any) -> dict[str, Any]:
        return {"session_id": session_id, "intervention_id": 5, "status": "COMPLETED"}

    async def transition(session: Any, intervention_id: int, **kwargs: Any) -> dict[str, Any]:
        raise RuntimeError("transition failed")

    voice_repo = type("VoiceRepo", (), {"end_session": staticmethod(end_session)})
    interventions_repo = type("InterventionsRepo", (), {"transition": staticmethod(transition)})
    adapter = VoiceAdapter(factory)
    adapter._repo = lambda: voice_repo  # type: ignore[method-assign]
    adapter.interventions_loader = lambda: interventions_repo  # type: ignore[method-assign]

    with pytest.raises(ServiceUnavailable):
        await adapter.finish_session("s-1")
    assert factory.sessions[-1].commits == 0
    assert factory.sessions[-1].rollbacks == 1
    assert factory.sessions[-1].closes == 1


async def test_voice_finish_missing_session_is_none_without_commit() -> None:
    factory = _Factory()

    async def end_session(session: Any, session_id: Any, **kwargs: Any) -> None:
        return None

    async def transition(*args: Any, **kwargs: Any) -> None:
        raise AssertionError("missing voice session must not settle an intervention")

    voice_repo = type("VoiceRepo", (), {"end_session": staticmethod(end_session)})
    interventions_repo = type("InterventionsRepo", (), {"transition": staticmethod(transition)})
    adapter = VoiceAdapter(factory)
    adapter._repo = lambda: voice_repo  # type: ignore[method-assign]
    adapter.interventions_loader = lambda: interventions_repo  # type: ignore[method-assign]

    assert await adapter.finish_session("missing") is None
    assert factory.sessions[-1].commits == 0
    assert factory.sessions[-1].closes == 1


async def test_users_adapter_authenticates_through_canonical_repo_function() -> None:
    factory = _Factory()
    calls: list[tuple[Any, str, str]] = []

    async def authenticate(session: Any, email: str, password: str) -> dict[str, Any]:
        calls.append((session, email, password))
        return {"id": str(uuid.uuid4()), "email": email, "role": "ANALYST"}

    repo = type("Repo", (), {"authenticate": staticmethod(authenticate)})
    adapter = UsersAdapter(factory)
    adapter._repo = lambda: repo  # type: ignore[method-assign]

    user = await adapter.authenticate("analyst@earlysignal.local", "secret")
    assert user is not None and user["email"] == "analyst@earlysignal.local"
    assert calls[0][1:] == ("analyst@earlysignal.local", "secret")
    assert factory.sessions[-1].commits == 0
