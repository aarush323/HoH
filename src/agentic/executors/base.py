"""ChannelExecutor protocol + deterministic idempotency keys (LLD §6 / SWARM 2B.4).

Contract honored by every adapter:
- `executed=True` ONLY on real provider success (2xx / accepted send).
- Missing credentials or optional SDKs are an EXPLICIT `SIMULATED` status with
  `executed=False` — never a silent print-and-`executed=True`.
- Idempotency keys are deterministic from (intervention_id, customer_id,
  channel) so at-least-once Kafka dispatch can never double-send.
"""

from __future__ import annotations

import hashlib
from dataclasses import dataclass, field
from typing import ClassVar, Optional, Protocol, runtime_checkable


@dataclass
class ExecutionResult:
    """Outcome of one channel dispatch attempt."""

    executed: bool
    provider_message_id: Optional[str] = None
    status: str = "SIMULATED"  # EXECUTED | FAILED | SIMULATED
    error: Optional[str] = None
    idempotency_key: Optional[str] = None
    detail: dict = field(default_factory=dict)


@runtime_checkable
class ChannelExecutor(Protocol):
    """Protocol implemented by WhatsApp / Email adapters (and test fakes)."""

    channel: ClassVar[str]

    async def execute(
        self,
        *,
        intervention_id: int,
        customer_id: str,
        recipient: str,
        message: str,
        idempotency_key: Optional[str] = None,
    ) -> ExecutionResult: ...


def deterministic_idempotency_key(
    intervention_id: int, customer_id: str, channel: str
) -> str:
    """Stable, collision-safe key: same inputs always yield the same key."""
    raw = f"{intervention_id}:{customer_id}:{channel}".encode()
    return f"hoh-{hashlib.sha256(raw).hexdigest()[:40]}"


def simulated_result(
    idempotency_key: str, reason: str, detail: dict | None = None
) -> ExecutionResult:
    """Explicit, honest 'not really sent' result (never executed=True)."""
    return ExecutionResult(
        executed=False,
        provider_message_id=None,
        status="SIMULATED",
        error=None,
        idempotency_key=idempotency_key,
        detail={"reason": reason, **(detail or {})},
    )
