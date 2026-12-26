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
