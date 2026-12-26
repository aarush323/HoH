"""Channel executors (WhatsApp / Email) with deterministic idempotency keys."""

from src.agentic.executors.base import (
    ChannelExecutor,
    ExecutionResult,
    deterministic_idempotency_key,
)
from src.agentic.executors.email import EmailExecutor
from src.agentic.executors.whatsapp import TwilioWhatsAppExecutor

__all__ = [
    "ChannelExecutor",
    "ExecutionResult",
    "EmailExecutor",
    "TwilioWhatsAppExecutor",
    "deterministic_idempotency_key",
]
