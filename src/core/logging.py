"""Structured JSON logging with ``correlation_id`` propagation.

* :func:`configure_logging` installs structlog + a stdlib ``ProcessorFormatter``
  so third-party logs (uvicorn, aiokafka, cassandra) are emitted as the same
  JSON shape as application logs.
* :func:`bind_correlation_id` / :func:`get_correlation_id` /
  :func:`clear_correlation_id` manage a ``ContextVar`` that survives ``await``
  boundaries. Kafka consumers bind the header value on poll and clear it after
  the offset commit, which makes every log line traceable end-to-end.
* :func:`correlation_context` is the scoped (async-safe) variant.
"""

from __future__ import annotations

import logging
import sys
import uuid
from contextlib import contextmanager
from contextvars import ContextVar, Token
from typing import Any, Iterator

import structlog

__all__ = [
    "configure_logging",
    "get_logger",
    "new_correlation_id",
    "ensure_correlation_id",
    "bind_correlation_id",
    "bind_correlation_id_token",
    "reset_correlation_id",
    "get_correlation_id",
    "clear_correlation_id",
    "correlation_context",
]

_correlation_id: ContextVar[str | None] = ContextVar("correlation_id", default=None)
_service_name: ContextVar[str] = ContextVar("service_name", default="early-signal")

_CONFIGURED = False
_NOISY_LOGGERS = (
    "aiokafka",
    "cassandra",
    "urllib3",
    "asyncio",
    "httpx",
    "httpcore",
)


# ---------------------------------------------------------------------------
# Correlation id helpers
# ---------------------------------------------------------------------------
def new_correlation_id() -> str:
    """Generate a fresh RFC-4122 correlation id (canonical UUID string)."""
    return str(uuid.uuid4())


def ensure_correlation_id(value: str | uuid.UUID | None) -> str:
    """Return a canonical UUID string, generating one when absent/invalid.

    HTTP middleware should call this so client-supplied ``X-Correlation-ID``
    values can never poison UUID-typed columns (Kafka headers, ``audit_events``).
    """
    if value is None or value == "":
        return new_correlation_id()
    try:
        return str(uuid.UUID(str(value)))
    except (ValueError, AttributeError, TypeError):
        return new_correlation_id()


def bind_correlation_id(
    correlation_id: str | uuid.UUID | None = None,
    *,
    canonicalize: bool = True,
) -> str:
    """Bind (or generate) the correlation id for the current context.

    Internal worker paths canonicalize to UUID; HTTP intake passes
    ``canonicalize=False`` to preserve externally supplied trace tokens.
    """
    if canonicalize:
        cid = ensure_correlation_id(correlation_id)
    else:
        raw = "" if correlation_id is None else str(correlation_id).strip()
        cid = raw or new_correlation_id()
    _correlation_id.set(cid)
    structlog.contextvars.bind_contextvars(correlation_id=cid)
    return cid


def bind_correlation_id_token(
    correlation_id: str | uuid.UUID | None = None,
    *,
    canonicalize: bool = True,
) -> tuple[str, Token[str | None]]:
    """Bind the correlation id and return its reset token for scoped tasks."""
    if canonicalize:
        cid = ensure_correlation_id(correlation_id)
    else:
        raw = "" if correlation_id is None else str(correlation_id).strip()
        cid = raw or new_correlation_id()
    token = _correlation_id.set(cid)
    structlog.contextvars.bind_contextvars(correlation_id=cid)
    return cid, token


def reset_correlation_id(token: Token[str | None]) -> None:
    """Restore the previous correlation id after :func:`bind_correlation_id_token`."""
    _correlation_id.reset(token)
    previous = _correlation_id.get()
    if previous is None:
        structlog.contextvars.unbind_contextvars("correlation_id")
    else:
        structlog.contextvars.bind_contextvars(correlation_id=previous)


def get_correlation_id() -> str | None:
    """Return the correlation id bound to the current task, if any."""
    return _correlation_id.get()


def clear_correlation_id() -> None:
    """Remove the correlation id from the current context."""
    _correlation_id.set(None)
    structlog.contextvars.unbind_contextvars("correlation_id")


@contextmanager
def correlation_context(
    correlation_id: str | uuid.UUID | None = None,
) -> Iterator[str]:
    """Scope a correlation id to a ``with`` block (async-safe, nestable)."""
    cid = ensure_correlation_id(correlation_id)
    token: Token[str | None] = _correlation_id.set(cid)
    try:
        with structlog.contextvars.bound_contextvars(correlation_id=cid):
            yield cid
    finally:
        _correlation_id.reset(token)


# ---------------------------------------------------------------------------
# structlog processors
# ---------------------------------------------------------------------------
def _add_correlation_id(
    _logger: Any, _method_name: str, event_dict: dict[str, Any]
) -> dict[str, Any]:
    cid = _correlation_id.get()
    if cid:
        event_dict.setdefault("correlation_id", cid)
    return event_dict


def _add_service_name(
    _logger: Any, _method_name: str, event_dict: dict[str, Any]
) -> dict[str, Any]:
    event_dict.setdefault("service", _service_name.get())
    return event_dict


def _shared_processors() -> list[Any]:
    return [
        structlog.contextvars.merge_contextvars,
        _add_service_name,
        _add_correlation_id,
        structlog.stdlib.add_log_level,
        structlog.stdlib.add_logger_name,
        structlog.processors.TimeStamper(fmt="iso", utc=True),
        structlog.processors.StackInfoRenderer(),
        structlog.processors.format_exc_info,
    ]


def configure_logging(
    *,
    level: str | int | None = None,
    json_logs: bool | None = None,
    service_name: str | None = None,
    force: bool = False,
) -> None:
    """Configure structlog + stdlib logging exactly once per process.

    Parameters default to the validated application :class:`Settings`.
    """
    global _CONFIGURED
    if _CONFIGURED and not force:
        return

    from src.core.config import get_settings

    settings = get_settings()
    resolved_level = level if level is not None else settings.log_level
    resolved_json = json_logs if json_logs is not None else settings.log_json
    _service_name.set(service_name or settings.service_name)

    numeric_level = (
        resolved_level
        if isinstance(resolved_level, int)
        else logging.getLevelName(str(resolved_level).upper())
    )
    if not isinstance(numeric_level, int):  # unknown string -> INFO
        numeric_level = logging.INFO

    renderer: Any
    if resolved_json:
        renderer = structlog.processors.JSONRenderer(sort_keys=True)
    else:
        renderer = structlog.dev.ConsoleRenderer(colors=sys.stderr.isatty())

    shared = _shared_processors()
    structlog.configure(
        processors=shared
        + [structlog.stdlib.ProcessorFormatter.wrap_for_formatter],
        logger_factory=structlog.stdlib.LoggerFactory(),
        wrapper_class=structlog.stdlib.BoundLogger,
        cache_logger_on_first_use=True,
    )

    formatter = structlog.stdlib.ProcessorFormatter(
        foreign_pre_chain=shared,
        processors=[
            structlog.stdlib.ProcessorFormatter.remove_processors_meta,
            renderer,
        ],
    )
    handler = logging.StreamHandler(sys.stdout)
    handler.setFormatter(formatter)

    root = logging.getLogger()
    for existing in list(root.handlers):
        root.removeHandler(existing)
    root.addHandler(handler)
    root.setLevel(numeric_level)

    for name in _NOISY_LOGGERS:
        logging.getLogger(name).setLevel(max(numeric_level, logging.WARNING))

    # Uvicorn installs its own handlers; make them propagate to ours.
    for name in ("uvicorn", "uvicorn.error", "uvicorn.access"):
        logger = logging.getLogger(name)
        logger.handlers = []
        logger.propagate = True

    _CONFIGURED = True


def get_logger(name: str | None = None) -> structlog.stdlib.BoundLogger:
    """Return a bound structlog logger (call :func:`configure_logging` first)."""
    return structlog.get_logger(name)
