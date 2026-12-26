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
import smtplib
from email.message import EmailMessage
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

RESEND_API_URL = "https://api.resend.com/emails"

HttpTransport = Callable[[str, dict[str, str], dict[str, Any]], Awaitable[tuple[int, Any]]]
SmtpTransport = Callable[[str, int, str, str, str, str, str, str], Awaitable[None]]


async def _httpx_transport(
    url: str,
    headers: dict[str, str],
    payload: dict[str, Any],
    *,
    timeout: float = 15.0,
) -> tuple[int, Any]:
    import httpx  # optional at runtime

    async with httpx.AsyncClient(timeout=timeout) as client:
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
    *,
    use_tls: bool = True,
    timeout: float = 15.0,
) -> None:
    def _send() -> str:
        msg = EmailMessage()
        msg["From"] = sender
        msg["To"] = recipient
        msg["Subject"] = subject
        msg.set_content(body)
        with smtplib.SMTP(host, port, timeout=timeout) as server:
            if use_tls and username and password:
                server.starttls()
            if username and password:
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
        smtp_use_tls: Optional[bool] = None,
        from_address: Optional[str] = None,
        http_transport: Optional[HttpTransport] = None,
        smtp_transport: Optional[SmtpTransport] = None,
        timeout_seconds: Optional[float] = None,
        max_retries: Optional[int] = None,
        backoff_base_seconds: Optional[float] = None,
        backoff_max_seconds: Optional[float] = None,
        circuit_breaker: Optional[CircuitBreaker] = None,
    ) -> None:
        settings = get_settings()
        self.resend_api_key = (
            resend_api_key if resend_api_key is not None else settings.resend_api_key
        )
        self.smtp_host = smtp_host if smtp_host is not None else settings.smtp_host
        self.smtp_port = smtp_port if smtp_port is not None else settings.smtp_port
        self.smtp_username = (
            smtp_username if smtp_username is not None else settings.smtp_username
        )
        self.smtp_password = (
            smtp_password if smtp_password is not None else settings.smtp_password
        )
        self.smtp_use_tls = (
            smtp_use_tls if smtp_use_tls is not None else settings.smtp_use_tls
        )
        if from_address is not None:
            self.from_address = from_address
        elif self.resend_api_key:
            self.from_address = settings.resend_from_email
        else:
            self.from_address = settings.smtp_from_email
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
            "connector:email",
            failure_threshold=settings.circuit_breaker_failure_threshold,
            recovery_timeout_seconds=settings.circuit_breaker_recovery_timeout_seconds,
            half_open_max_calls=settings.circuit_breaker_half_open_max_calls,
        )
        self._http_transport: HttpTransport = http_transport or partial(
            _httpx_transport, timeout=self.timeout_seconds
        )
        self._smtp_transport: SmtpTransport = smtp_transport or partial(
            _smtplib_transport,
            use_tls=self.smtp_use_tls,
            timeout=self.timeout_seconds,
        )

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
                key, "Email sender is not configured — message NOT delivered"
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
        headers = {
            "Authorization": f"Bearer {self.resend_api_key}",
            "Idempotency-Key": key,
        }
        last_error = "Resend transport error: request failed"
        last_detail: dict[str, Any] = {}
        for attempt in range(self.max_retries + 1):
            try:
                self.circuit_breaker.before_call()
            except CircuitOpenError as exc:
                return ExecutionResult(
                    executed=False,
                    status="FAILED",
                    error=f"Resend circuit breaker open: {exc}",
                    idempotency_key=key,
                )
            try:
                status_code, payload = await asyncio.wait_for(
                    self._http_transport(
                        RESEND_API_URL,
                        headers,
                        {
                            "from": self.from_address,
                            "to": [recipient],
                            "subject": subject,
                            "text": message,
                        },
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
                        f"Resend transport error: timed out after {self.timeout_seconds}s"
                    )
                else:
                    last_error = f"Resend transport error: {exc}"
                logger.warning(
                    "email_resend_dispatch_failed",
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
                        str(payload.get("id")) if isinstance(payload, dict) else None
                    ),
                    status="EXECUTED",
                    idempotency_key=key,
                    detail=detail,
                )
            last_detail = detail
            last_error = f"Resend rejected send: HTTP {status_code}"
            if is_retryable_http_status(status_code):
                self.circuit_breaker.record_failure()
                logger.warning(
                    "email_resend_dispatch_failed",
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
            self.circuit_breaker.record_success()
            return ExecutionResult(
                executed=False,
                status="FAILED",
                error=last_error,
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

    async def _send_smtp(
        self, key: str, recipient: str, subject: str, message: str
    ) -> ExecutionResult:
        last_error = "SMTP error: request failed"
        for attempt in range(self.max_retries + 1):
            try:
                self.circuit_breaker.before_call()
            except CircuitOpenError as exc:
                return ExecutionResult(
                    executed=False,
                    status="FAILED",
                    error=f"SMTP circuit breaker open: {exc}",
                    idempotency_key=key,
                )
            try:
                await asyncio.wait_for(
                    self._smtp_transport(
                        self.smtp_host,
                        self.smtp_port,
                        self.smtp_username or "",
                        self.smtp_password or "",
                        self.from_address,
                        recipient,
                        subject,
                        message,
                    ),
                    timeout=self.timeout_seconds,
                )
            except asyncio.CancelledError:
                self.circuit_breaker.release_probe()
                raise
            except Exception as exc:
                if isinstance(exc, smtplib.SMTPRecipientsRefused) or isinstance(
                    exc, smtplib.SMTPAuthenticationError
                ):
                    self.circuit_breaker.record_success()
                    logger.warning("email_smtp_dispatch_failed", error=str(exc))
                    return ExecutionResult(
                        executed=False,
                        status="FAILED",
                        error=f"SMTP error: {exc}",
                        idempotency_key=key,
                    )
                response_retryable = True
                if isinstance(exc, smtplib.SMTPResponseException):
                    response_retryable = 400 <= int(exc.smtp_code) < 500
                if not response_retryable:
                    self.circuit_breaker.record_success()
                    logger.warning("email_smtp_dispatch_failed", error=str(exc))
                    return ExecutionResult(
                        executed=False,
                        status="FAILED",
                        error=f"SMTP error: {exc}",
                        idempotency_key=key,
                    )
                self.circuit_breaker.record_failure()
                if isinstance(exc, TimeoutError):
                    last_error = (
                        f"SMTP error: timed out after {self.timeout_seconds}s"
                    )
                else:
                    last_error = f"SMTP error: {exc}"
                logger.warning(
                    "email_smtp_dispatch_failed",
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
            self.circuit_breaker.record_success()
            return ExecutionResult(
                executed=True,
                provider_message_id=None,
                status="EXECUTED",
                idempotency_key=key,
            )
        return ExecutionResult(
            executed=False,
            status="FAILED",
            error=last_error,
            idempotency_key=key,
        )
