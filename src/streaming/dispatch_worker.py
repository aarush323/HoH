"""Dispatch worker: approved interventions -> WhatsApp / Email execution.

Consumes ``interventions.events`` and acts only on ``status == APPROVED`` with a
non-voice channel (voice is executed by the browser/twilio voice engine):

1. atomically claim the case in PostgreSQL (``APPROVED -> IN_PROGRESS``) using a
   deterministic ``idempotency_key``; duplicate events are skipped safely;
2. invoke the channel executor (``src.agentic.executors``; injectable);
3. atomically transition ``IN_PROGRESS -> EXECUTED`` only when the adapter
   reports ``executed=True``, otherwise ``IN_PROGRESS -> FAILED`` with the real
   error stored;
4. publish the outcome to Redis ``sse:live``;
5. return so the base class commits the offset.

Executor/provider errors are recorded as ``FAILED`` and the offset is committed
(an operator can retry from the approvals API); only unparseable/misconfigured
messages are dead-lettered by the base runtime.
"""

from __future__ import annotations

import asyncio
import hashlib
from typing import Any, Mapping

from . import _deps
from ._deps import (
    as_str,
    call_maybe_async,
    ensure_uuid,
    get_logger,
    normalize_token,
    pick,
    to_mapping,
    validate_event,
)
from .kafka_base import KafkaWorker, MessageContext, NonRetryableError
from .ports import (
    EventPublisher,
    ExecutionAdapter,
    ExecutionView,
    InterventionWriter,
    normalize_claim,
    normalize_execution,
)


def _derive_idempotency_key(
    intervention_id: Any, customer_id: str, channel: str, method: str | None
) -> str:
    raw = f"dispatch:{intervention_id}:{customer_id}:{channel}:{method or 'na'}"
    return hashlib.sha256(raw.encode("utf-8")).hexdigest()[:48]


class DispatchWorker(KafkaWorker):
    """Executes approved, non-voice interventions exactly once."""

    name = "dispatch-worker"

    def __init__(
        self,
        *,
        interventions: InterventionWriter,
        executors: Mapping[str, ExecutionAdapter],
        publisher: EventPublisher | None = None,
        **kwargs: Any,
    ) -> None:
        super().__init__(**kwargs)
        self.topics = (self.settings.interventions_topic,)
        self.group_id = self.settings.dispatch_group_id
        self._interventions = interventions
        self._executors = {normalize_token(k): v for k, v in (executors or {}).items()}
        self._publisher = publisher

    async def handle(self, ctx: MessageContext, value: Any) -> None:
        event = validate_event("InterventionEvent", value)
        fields = to_mapping(event if event is not None else value)
        status = normalize_token(pick(fields, "status"))
        channel = normalize_token(pick(fields, "channel"))
        customer_id = pick(fields, "customer_id")
        intervention_id = pick(fields, "intervention_id", "id")
        method = normalize_token(pick(fields, "method", "recommended_method")) or None
        correlation_id = ensure_uuid(
            ctx.correlation_id or fields.get("correlation_id") or _deps.new_id()
        )

        if status != "approved":
            self.metrics.inc(
                "hoh_dispatch_total",
                {"outcome": "skipped_status", "channel": channel or "none"},
            )
            self.log.info(
                "dispatch_skipped_status",
                intervention_id=intervention_id,
                status=status or "unknown",
            )
            return
        if channel in {"voice", "none", ""}:
            self.metrics.inc(
                "hoh_dispatch_total",
                {"outcome": "skipped_channel", "channel": channel or "none"},
            )
            self.log.info(
                "dispatch_skipped_channel",
                intervention_id=intervention_id,
                channel=channel or "none",
            )
            return
        if intervention_id is None or not customer_id:
            raise NonRetryableError(
                "interventions.events approval is missing intervention_id/customer_id"
            )
        executor = self._executors.get(channel)
        if executor is None:
            raise NonRetryableError(f"no channel executor registered for '{channel}'")

        idempotency_key = as_str(pick(fields, "idempotency_key")) or _derive_idempotency_key(
            intervention_id, str(customer_id), channel, method
        )
        claim_raw = await call_maybe_async(
            self._interventions.begin_dispatch,
            intervention_id=intervention_id,
            idempotency_key=idempotency_key,
            channel=channel,
        )
        claim = normalize_claim(claim_raw)
        if claim != "claimed":
            self.metrics.inc(
                "hoh_dispatch_total", {"outcome": claim, "channel": channel}
            )
            self.log.info(
                "dispatch_claim_skipped",
                intervention_id=intervention_id,
                idempotency_key=idempotency_key,
                outcome=claim,
            )
            return

        claim_context = to_mapping(claim_raw)
        message = as_str(
            pick(claim_context, "outreach_message", "message", default=None)
        )
        recipient = as_str(
            pick(claim_context, "recipient", "phone_e164", "email", default=None)
        )
        if not message:
            await self._record_failure(
                intervention_id=intervention_id,
                customer_id=str(customer_id),
                channel=channel,
                error="missing outreach_message on the approved intervention",
                correlation_id=correlation_id,
            )
            return
        if not recipient:
            await self._record_failure(
                intervention_id=intervention_id,
                customer_id=str(customer_id),
                channel=channel,
                error=f"no recipient resolved for channel '{channel}'",
                correlation_id=correlation_id,
            )
            return
        try:
            result = await call_maybe_async(
                executor.execute,
                intervention_id=intervention_id,
                customer_id=str(customer_id),
                recipient=recipient,
                message=message,
                idempotency_key=idempotency_key,
            )
            execution = normalize_execution(result)
        except asyncio.CancelledError:
            raise
        except Exception as exc:  # noqa: BLE001 - provider failure is recorded
            execution = ExecutionView(
                executed=False, status="failed", error=str(exc), raw=None
            )

        if execution.executed:
            await call_maybe_async(
                self._interventions.mark_executed,
                intervention_id=intervention_id,
                provider_message_id=execution.provider_message_id,
            )
            await self._publish_sse(
                {
                    "type": "intervention_executed",
                    "intervention_id": intervention_id,
                    "customer_id": str(customer_id),
                    "channel": channel,
                    "status": "EXECUTED",
                    "provider_message_id": execution.provider_message_id,
                    "correlation_id": correlation_id,
                }
            )
            self.metrics.inc(
                "hoh_dispatch_total", {"outcome": "executed", "channel": channel}
            )
            self.log.info(
                "intervention_executed",
                intervention_id=intervention_id,
                customer_id=str(customer_id),
                channel=channel,
                provider_message_id=execution.provider_message_id,
            )
            return

        error = execution.error or f"channel executor returned status '{execution.status}'"
        await self._record_failure(
            intervention_id=intervention_id,
            customer_id=str(customer_id),
            channel=channel,
            error=error,
            correlation_id=correlation_id,
        )

    async def _record_failure(
        self,
        *,
        intervention_id: Any,
        customer_id: str,
        channel: str,
        error: str,
        correlation_id: str,
    ) -> None:
        await call_maybe_async(
            self._interventions.mark_failed,
            intervention_id=intervention_id,
            error=error,
        )
        await self._publish_sse(
            {
                "type": "intervention_failed",
                "intervention_id": intervention_id,
                "customer_id": customer_id,
                "channel": channel,
                "status": "FAILED",
                "error": error,
                "correlation_id": correlation_id,
            }
        )
        self.metrics.inc(
            "hoh_dispatch_total", {"outcome": "failed", "channel": channel}
        )
        self.log.error(
            "intervention_failed",
            intervention_id=intervention_id,
            customer_id=customer_id,
            channel=channel,
            error=error,
        )

    async def _publish_sse(self, payload: Mapping[str, Any]) -> None:
        if self._publisher is None:
            return
        try:
            await call_maybe_async(
                self._publisher.publish, self.settings.sse_channel, payload
            )
        except Exception as exc:  # noqa: BLE001 - SSE is best-effort
            self.log.warning("sse_publish_failed", error=str(exc))
            self.metrics.inc("hoh_sse_publish_failures_total", {"worker": self.name})


def build_dispatch_worker(
    settings: _deps.StreamingSettings | None = None, **overrides: Any
) -> DispatchWorker:
    """Compose the production worker from canonical adapters."""
    from .wiring import (
        PostgresInterventionWriter,
        RedisEventPublisher,
        resolve_executors,
    )

    settings = settings or _deps.StreamingSettings.from_env()
    interventions = overrides.pop("interventions", None) or PostgresInterventionWriter()
    executors = overrides.pop("executors", None) or resolve_executors()
    publisher = overrides.pop("publisher", None)
    if publisher is None:
        publisher = RedisEventPublisher(settings)
    return DispatchWorker(
        settings=settings,
        interventions=interventions,
        executors=executors,
        publisher=publisher,
        health_port=overrides.pop("health_port", settings.dispatch_health_port),
        **overrides,
    )


def main(argv: Any = None) -> int:
    settings = _deps.StreamingSettings.from_env()
    logger = get_logger("early_signal.streaming.dispatch_worker")
    logger.info(
        "starting_worker",
        worker="dispatch-worker",
        bootstrap_servers=settings.kafka_bootstrap_servers,
        topic=settings.interventions_topic,
    )
    worker = build_dispatch_worker(settings=settings)
    try:
        asyncio.run(worker.run())
    except KeyboardInterrupt:  # pragma: no cover
        pass
    return 0


if __name__ == "__main__":  # pragma: no cover
    raise SystemExit(main())
