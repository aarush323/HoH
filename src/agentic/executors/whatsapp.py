"""Twilio WhatsApp channel executor (LLD §6 / SWARM 2B.4).

Delivery goes through Twilio's REST API with httpx (no hard `twilio` SDK
dependency; the SDK import is guarded and never required). Behavior:

- Creds present  -> real REST send; `executed=True` only on 2xx with a message SID.
- Creds absent   -> explicit `SIMULATED` result with `executed=False`.
- Transport error / non-2xx -> `FAILED` with the provider error text.

`transport` is injectable for tests (any `async (url, auth, data) -> (status, json)`).
"""

from __future__ import annotations

import asyncio
from functools import partial
from typing import Any, Awaitable, Callable, Optional

from src.agentic.executors.base import (
    ExecutionResult,
    deterministic_idempotency_key,
    simulated_result,
)
from src.core.config import get_settings
from src.core.logging import get_logger
from src.core.resilience import (
    CircuitBreaker,
    CircuitOpenError,
    compute_backoff,
    is_retryable_http_status,
)

logger = get_logger(__name__)

TWILIO_MESSAGES_URL = "https://api.twilio.com/2010-04-01/Accounts/{sid}/Messages.json"

HttpTransport = Callable[[str, tuple[str, str], dict[str, str]], Awaitable[tuple[int, Any]]]


async def _httpx_transport(
    url: str,
    auth: tuple[str, str],
    data: dict[str, str],
    *,
    timeout: float = 15.0,
) -> tuple[int, Any]:
    import httpx  # optional at runtime; guarded like the twilio SDK

    async with httpx.AsyncClient(timeout=timeout) as client:
        resp = await client.post(url, data=data, auth=auth)
        try:
            payload = resp.json()
        except ValueError:
            payload = {"raw": resp.text}
        return resp.status_code, payload


class TwilioWhatsAppExecutor:
    channel = "whatsapp"

    def __init__(
        self,
        *,
        account_sid: Optional[str] = None,
        auth_token: Optional[str] = None,
        from_number: Optional[str] = None,
        transport: Optional[HttpTransport] = None,
        timeout_seconds: Optional[float] = None,
        max_retries: Optional[int] = None,
        backoff_base_seconds: Optional[float] = None,
        backoff_max_seconds: Optional[float] = None,
        circuit_breaker: Optional[CircuitBreaker] = None,
    ) -> None:
        settings = get_settings()
        self.account_sid = (
            account_sid if account_sid is not None else settings.twilio_account_sid
        )
        self.auth_token = (
            auth_token if auth_token is not None else settings.twilio_auth_token
        )
        self.from_number = (
            from_number if from_number is not None else settings.twilio_whatsapp_from
        )
        self.timeout_seconds = float(
            timeout_seconds
            if timeout_seconds is not None
            else settings.connector_timeout_seconds
        )
        self.max_retries = int(
            max_retries if max_retries is not None else settings.connector_max_retries
        )
        self.backoff_base_seconds = float(
            backoff_base_seconds
            if backoff_base_seconds is not None
            else settings.connector_backoff_base_seconds
        )
        self.backoff_max_seconds = float(
            backoff_max_seconds
            if backoff_max_seconds is not None
            else settings.connector_backoff_max_seconds
        )
        self.circuit_breaker = circuit_breaker or CircuitBreaker(
            "connector:whatsapp",
            failure_threshold=settings.circuit_breaker_failure_threshold,
            recovery_timeout_seconds=settings.circuit_breaker_recovery_timeout_seconds,
            half_open_max_calls=settings.circuit_breaker_half_open_max_calls,
        )
        self._transport: HttpTransport = transport or partial(
            _httpx_transport, timeout=self.timeout_seconds
        )

    @staticmethod
    def _whatsapp_address(value: str) -> str:
        return value if value.startswith("whatsapp:") else f"whatsapp:{value}"

    @property
    def configured(self) -> bool:
        return bool(self.account_sid and self.auth_token and self.from_number)

    async def execute(
        self,
        *,
        intervention_id: int,
        customer_id: str,
        recipient: str,
        message: str,
        idempotency_key: Optional[str] = None,
    ) -> ExecutionResult:
        key = idempotency_key or deterministic_idempotency_key(
            intervention_id, customer_id, self.channel
        )
        if not self.configured:
            return simulated_result(
                key,
                "Twilio credentials not configured (TWILIO_ACCOUNT_SID/AUTH_TOKEN/"
                "WHATSAPP_FROM) — message NOT delivered",
            )
        url = TWILIO_MESSAGES_URL.format(sid=self.account_sid)
        data = {
            "From": self._whatsapp_address(self.from_number),
            "To": self._whatsapp_address(recipient),
            "Body": message,
        }
        last_error = "Twilio transport error: request failed"
        last_detail: dict[str, Any] = {}
        for attempt in range(self.max_retries + 1):
            try:
                self.circuit_breaker.before_call()
            except CircuitOpenError as exc:
                return ExecutionResult(
                    executed=False,
                    status="FAILED",
                    error=f"Twilio circuit breaker open: {exc}",
                    idempotency_key=key,
                )
            try:
                status_code, payload = await asyncio.wait_for(
                    self._transport(
                        url, (self.account_sid, self.auth_token), data
                    ),
                    timeout=self.timeout_seconds,
                )
            except asyncio.CancelledError:
                self.circuit_breaker.release_probe()
                raise
            except Exception as exc:
                self.circuit_breaker.record_failure()
                if isinstance(exc, TimeoutError):
                    last_error = (
                        f"Twilio transport error: timed out after {self.timeout_seconds}s"
                    )
                else:
                    last_error = f"Twilio transport error: {exc}"
                logger.warning(
                    "whatsapp_dispatch_failed",
                    error=str(exc),
                    attempt=attempt + 1,
                    max_attempts=self.max_retries + 1,
                )
                if attempt < self.max_retries:
                    if self.circuit_breaker.state != "open":
                        await asyncio.sleep(
                            compute_backoff(
                                attempt,
                                self.backoff_base_seconds,
                                self.backoff_max_seconds,
                            )
                        )
                continue

            detail = payload if isinstance(payload, dict) else {}
            if 200 <= status_code < 300:
                self.circuit_breaker.record_success()
                return ExecutionResult(
                    executed=True,
                    provider_message_id=(
                        str(payload.get("sid")) if isinstance(payload, dict) else None
                    ),
                    status="EXECUTED",
                    idempotency_key=key,
                    detail=detail,
                )
            error_text = (
                payload.get("message") if isinstance(payload, dict) else str(payload)
            ) or f"HTTP {status_code}"
            last_detail = detail
            if is_retryable_http_status(status_code):
                self.circuit_breaker.record_failure()
                last_error = f"Twilio rejected send: {error_text}"
                logger.warning(
                    "whatsapp_dispatch_failed",
                    status_code=status_code,
                    attempt=attempt + 1,
                    max_attempts=self.max_retries + 1,
                )
                if attempt < self.max_retries:
                    if self.circuit_breaker.state != "open":
                        await asyncio.sleep(
                            compute_backoff(
                                attempt,
                                self.backoff_base_seconds,
                                self.backoff_max_seconds,
                            )
                        )
                continue
            # A 4xx rejection proves the provider is reachable and healthy.
            self.circuit_breaker.record_success()
            return ExecutionResult(
                executed=False,
                status="FAILED",
                error=f"Twilio rejected send: {error_text}",
                idempotency_key=key,
                detail=detail,
            )
        return ExecutionResult(
            executed=False,
            status="FAILED",
            error=last_error,
            idempotency_key=key,
            detail=last_detail,
        )
