"""Email channel executor: Resend API or SMTP, else explicit SIMULATED (LLD §6).

- `RESEND_API_KEY` set  -> REST send via httpx; `executed=True` only on 2xx.
- `SMTP_HOST` set       -> smtplib send in a worker thread; `executed=True`
  only when `sendmail` returns without error.
- Neither configured    -> explicit `SIMULATED` result with `executed=False`.

Transports are injectable (`http_transport`, `smtp_transport`) so unit tests
never touch the network.
"""

from __future__ import annotations

import asyncio
import logging
import os
import smtplib
from email.message import EmailMessage
from typing import Any, Awaitable, Callable, Optional

from src.agentic.executors.base import (
    ExecutionResult,
    deterministic_idempotency_key,
    simulated_result,
)

logger = logging.getLogger(__name__)

RESEND_API_URL = "https://api.resend.com/emails"

HttpTransport = Callable[[str, dict[str, str], dict[str, Any]], Awaitable[tuple[int, Any]]]
SmtpTransport = Callable[[str, int, str, str, str, str, str, str], Awaitable[None]]


async def _httpx_transport(
    url: str, headers: dict[str, str], payload: dict[str, Any]
) -> tuple[int, Any]:
    import httpx  # optional at runtime

    async with httpx.AsyncClient(timeout=15.0) as client:
        resp = await client.post(url, headers=headers, json=payload)
        try:
            body = resp.json()
        except ValueError:
            body = {"raw": resp.text}
        return resp.status_code, body


async def _smtplib_transport(
    host: str,
    port: int,
    username: str,
    password: str,
    sender: str,
    recipient: str,
    subject: str,
    body: str,
) -> None:
    def _send() -> str:
        msg = EmailMessage()
        msg["From"] = sender
        msg["To"] = recipient
        msg["Subject"] = subject
        msg.set_content(body)
        with smtplib.SMTP(host, port, timeout=15) as server:
            if username and password:
                server.starttls()
                server.login(username, password)
            send_result = server.send_message(msg)
        return str(send_result or "")

    # smtplib is blocking; keep the event loop free (LLD: fully async).
    await asyncio.to_thread(_send)


class EmailExecutor:
    channel = "email"

    def __init__(
        self,
        *,
        resend_api_key: Optional[str] = None,
        smtp_host: Optional[str] = None,
        smtp_port: Optional[int] = None,
        smtp_username: Optional[str] = None,
        smtp_password: Optional[str] = None,
        from_address: Optional[str] = None,
        http_transport: Optional[HttpTransport] = None,
        smtp_transport: Optional[SmtpTransport] = None,
    ) -> None:
        self.resend_api_key = (
            resend_api_key if resend_api_key is not None else os.getenv("RESEND_API_KEY")
        )
        self.smtp_host = smtp_host if smtp_host is not None else os.getenv("SMTP_HOST")
        self.smtp_port = smtp_port if smtp_port is not None else int(os.getenv("SMTP_PORT", "587"))
        self.smtp_username = (
            smtp_username if smtp_username is not None else os.getenv("SMTP_USERNAME")
        )
        self.smtp_password = (
            smtp_password if smtp_password is not None else os.getenv("SMTP_PASSWORD")
        )
        self.from_address = (
            from_address if from_address is not None else os.getenv("EMAIL_FROM_ADDRESS")
        )
        self._http_transport: HttpTransport = http_transport or _httpx_transport
        self._smtp_transport: SmtpTransport = smtp_transport or _smtplib_transport

    @property
    def mode(self) -> str:
        if self.resend_api_key:
            return "resend"
        if self.smtp_host:
            return "smtp"
        return "unconfigured"

    async def execute(
        self,
        *,
        intervention_id: int,
        customer_id: str,
        recipient: str,
        message: str,
        subject: str = "Early Signal — support options for your account",
        idempotency_key: Optional[str] = None,
    ) -> ExecutionResult:
        key = idempotency_key or deterministic_idempotency_key(
            intervention_id, customer_id, self.channel
        )
        if not self.from_address:
            return simulated_result(
                key, "EMAIL_FROM_ADDRESS not configured — message NOT delivered"
            )
        if self.mode == "resend":
            return await self._send_resend(key, recipient, subject, message)
        if self.mode == "smtp":
            return await self._send_smtp(key, recipient, subject, message)
        return simulated_result(
            key,
            "Neither RESEND_API_KEY nor SMTP_HOST configured — message NOT delivered",
        )

    async def _send_resend(
        self, key: str, recipient: str, subject: str, message: str
    ) -> ExecutionResult:
        try:
            status_code, payload = await self._http_transport(
                RESEND_API_URL,
                {"Authorization": f"Bearer {self.resend_api_key}"},
                {"from": self.from_address, "to": [recipient], "subject": subject, "text": message},
            )
        except Exception as exc:
            logger.warning("email (resend) dispatch failed: %s", exc)
            return ExecutionResult(
                executed=False, status="FAILED", error=f"Resend transport error: {exc}",
                idempotency_key=key,
            )
        if 200 <= status_code < 300:
            return ExecutionResult(
                executed=True,
                provider_message_id=str(payload.get("id")) if isinstance(payload, dict) else None,
                status="EXECUTED",
                idempotency_key=key,
                detail=payload if isinstance(payload, dict) else {},
            )
        return ExecutionResult(
            executed=False,
            status="FAILED",
            error=f"Resend rejected send: HTTP {status_code}",
            idempotency_key=key,
            detail=payload if isinstance(payload, dict) else {},
        )

    async def _send_smtp(
        self, key: str, recipient: str, subject: str, message: str
    ) -> ExecutionResult:
        try:
            await self._smtp_transport(
                self.smtp_host,
                self.smtp_port,
                self.smtp_username or "",
                self.smtp_password or "",
                self.from_address,
                recipient,
                subject,
                message,
            )
        except Exception as exc:
            logger.warning("email (smtp) dispatch failed: %s", exc)
            return ExecutionResult(
                executed=False, status="FAILED", error=f"SMTP error: {exc}",
                idempotency_key=key,
            )
        return ExecutionResult(
            executed=True,
            provider_message_id=None,
            status="EXECUTED",
            idempotency_key=key,
        )
