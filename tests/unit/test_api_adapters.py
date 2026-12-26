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
        self.executes = 0

    async def commit(self) -> None:
        self.commits += 1

    async def execute(self, _statement: Any) -> _Result:
        self.executes += 1
        return _Result(7)


class _Context:
    def __init__(self, session: _Session) -> None:
        self._session = session

    async def __aenter__(self) -> _Session:
        return self._session

    async def __aexit__(self, *_exc: Any) -> bool:
        return False


class _Factory:
    def __init__(self) -> None:
        self.sessions: list[_Session] = []

    def __call__(self) -> _Context:
        session = _Session()
        self.sessions.append(session)
        return _Context(session)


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
    assert calls[1]["session"] is factory.sessions[1]
    assert factory.sessions[1].commits == 1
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


async def test_failed_write_never_commits() -> None:
    factory = _Factory()

    async def create_session(_session: Any, *_args: Any, **_kwargs: Any) -> dict[str, Any]:
        raise RuntimeError("insert failed")

    repo = type("Repo", (), {"create_session": staticmethod(create_session)})
    adapter = VoiceAdapter(factory)
    adapter._repo = lambda: repo  # type: ignore[method-assign]

    with pytest.raises(ServiceUnavailable):
        await adapter.create_session(customer_id="CUST1", intervention_id=2, max_turns=4)
    assert factory.sessions[-1].commits == 0


async def test_canonical_adapters_commit_writes_and_await_audit_count() -> None:
    factory = _Factory()
    voice_calls: list[dict[str, Any]] = []
    audit_calls: list[dict[str, Any]] = []

    async def create_session(
        session: Any, customer_id: str, intervention_id: int, **kwargs: Any
    ) -> dict[str, Any]:
        voice_calls.append(
            {"session": session, "customer_id": customer_id, "intervention_id": intervention_id, **kwargs}
        )
        return {"session_id": "s-1", "customer_id": customer_id, "intervention_id": intervention_id}

    voice_repo = type("VoiceRepo", (), {"create_session": staticmethod(create_session)})
    voice = VoiceAdapter(factory)
    voice._repo = lambda: voice_repo  # type: ignore[method-assign]

    created = await voice.create_session(customer_id="CUST1", intervention_id=2, max_turns=4)
    assert created["session_id"] == "s-1"
    assert voice_calls[0]["commit"] is False
    assert factory.sessions[-1].commits == 1

    async def audit_list(session: Any, **kwargs: Any) -> list[dict[str, Any]]:
        audit_calls.append({"session": session, **kwargs})
        return [{"id": 1}, {"id": 2}]

    audit_repo = type("AuditRepo", (), {"audit_list": staticmethod(audit_list)})
    audit = AuditAdapter(factory)
    audit._repo = lambda: audit_repo  # type: ignore[method-assign]

    page = await audit.list_audit(limit=2, offset=1, entity_type="intervention", entity_id="5")
    assert page == {"items": [{"id": 1}, {"id": 2}], "total": 7}
    assert audit_calls[0]["limit"] == 2
    assert audit_calls[0]["offset"] == 1
    assert audit_calls[0]["entity_type"] == "intervention"
    assert audit_calls[0]["entity_id"] == "5"
    assert [session.executes for session in factory.sessions[-2:]] == [0, 1]
    assert all(session.commits == 0 for session in factory.sessions[-2:])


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
