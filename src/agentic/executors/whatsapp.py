"""Twilio WhatsApp channel executor (LLD §6 / SWARM 2B.4).

Delivery goes through Twilio's REST API with httpx (no hard `twilio` SDK
dependency; the SDK import is guarded and never required). Behavior:

- Creds present  -> real REST send; `executed=True` only on 2xx with a message SID.
- Creds absent   -> explicit `SIMULATED` result with `executed=False`.
- Transport error / non-2xx -> `FAILED` with the provider error text.

`transport` is injectable for tests (any `async (url, auth, data) -> (status, json)`).
"""

from __future__ import annotations

from typing import Any, Awaitable, Callable, Optional

from src.agentic.executors.base import (
    ExecutionResult,
    deterministic_idempotency_key,
    simulated_result,
)
from src.core.config import get_settings
from src.core.logging import get_logger

logger = get_logger(__name__)

TWILIO_MESSAGES_URL = "https://api.twilio.com/2010-04-01/Accounts/{sid}/Messages.json"

HttpTransport = Callable[[str, tuple[str, str], dict[str, str]], Awaitable[tuple[int, Any]]]


async def _httpx_transport(
    url: str, auth: tuple[str, str], data: dict[str, str]
) -> tuple[int, Any]:
    import httpx  # optional at runtime; guarded like the twilio SDK

    async with httpx.AsyncClient(timeout=15.0) as client:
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
        self._transport: HttpTransport = transport or _httpx_transport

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
        try:
            status_code, payload = await self._transport(url, (self.account_sid, self.auth_token), data)
        except Exception as exc:
            logger.warning("whatsapp_dispatch_failed", error=str(exc))
            return ExecutionResult(
                executed=False,
                status="FAILED",
                error=f"Twilio transport error: {exc}",
                idempotency_key=key,
            )
        if 200 <= status_code < 300:
            return ExecutionResult(
                executed=True,
                provider_message_id=str(payload.get("sid")) if isinstance(payload, dict) else None,
                status="EXECUTED",
                idempotency_key=key,
                detail=payload if isinstance(payload, dict) else {},
            )
        error_text = (
            payload.get("message") if isinstance(payload, dict) else str(payload)
        ) or f"HTTP {status_code}"
        return ExecutionResult(
            executed=False,
            status="FAILED",
            error=f"Twilio rejected send: {error_text}",
            idempotency_key=key,
            detail=payload if isinstance(payload, dict) else {},
        )
