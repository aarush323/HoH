"""Defensive, lazy bridges between the API tier and the sibling worker packages.

The API tier is implemented in parallel with the storage / ML / agentic / voice
tiers.  Every import that reaches outside ``src/api`` therefore goes through the
helpers in this module:

* the real module is used when it exists (single source of truth);
* a documented, dependency-free fallback keeps the gateway bootable and
  testable while the other tiers are still in flight.

Nothing here imports a third-party package at module import time (SQLAlchemy,
redis, cassandra-driver, aiokafka, passlib/bcrypt are all optional and lazy).
Only FastAPI/Pydantic/structlog/PyJWT are hard requirements of the web tier.
"""

from __future__ import annotations

import contextvars
import datetime as _dt
import importlib
import json
import math
import os
from dataclasses import asdict, is_dataclass
from decimal import Decimal
from functools import lru_cache
from typing import Any, Awaitable, Iterable, Mapping, Sequence

__all__ = [
    "ApiSettings",
    "call_first_method",
    "cors_origins",
    "current_correlation_id",
    "demo_mode",
    "first_attr",
    "get_logger",
    "get_settings",
    "import_optional",
    "intervention_statuses",
    "is_awaitable",
    "jsonify",
    "maybe_await",
    "now_utc",
    "optional_attr",
    "reset_settings_cache",
    "role_level",
    "role_value",
    "seed_demo_users",
    "set_correlation_id",
    "setting",
    "status_value",
    "to_dict",
    "to_records",
]

# ---------------------------------------------------------------------------
# Module loading
# ---------------------------------------------------------------------------


def import_optional(dotted: str) -> Any | None:
    """Import ``dotted`` and return the module, or ``None`` when unavailable."""

    try:
        return importlib.import_module(dotted)
    except Exception:  # pragma: no cover - depends on sibling worker timing
        return None


def optional_attr(dotted: str, attr: str) -> Any | None:
    """Return ``dotted.attr`` when both exist, else ``None``."""

    module = import_optional(dotted)
    if module is None:
        return None
    return getattr(module, attr, None)


# ---------------------------------------------------------------------------
# Settings
# ---------------------------------------------------------------------------

try:  # pragma: no cover - exercised everywhere, but branch depends on install
    from pydantic_settings import BaseSettings, SettingsConfigDict

    _HAS_PYDANTIC_SETTINGS = True
except Exception:  # pragma: no cover
    BaseSettings = object  # type: ignore[assignment,misc]
    SettingsConfigDict = dict  # type: ignore[assignment,misc]
    _HAS_PYDANTIC_SETTINGS = False


class ApiSettings:
    """Dependency-free fallback settings used when ``src.core.config`` is absent.

    Field names map 1:1 (case-insensitively) onto the environment variables
    documented in ``.env.example``: ``JWT_SECRET`` -> ``jwt_secret`` etc.
    """

    _DEFAULTS: dict[str, Any] = {
        "app_name": "Early Signal",
        "api_version": "2.0.0",
        "demo_mode": True,
        "jwt_secret": "dev-insecure-jwt-secret-change-me",
        "jwt_algorithm": "HS256",
        "jwt_expire_minutes": 60,
        "jwt_refresh_expire_minutes": 60 * 24 * 7,
        "ws_token_ttl_seconds": 300,
        "cors_origins": "http://localhost:5173,http://localhost:3000",
        "reports_dir": "reports",
        "artifacts_dir": "artifacts",
        "sse_heartbeat_seconds": 15.0,
        "sse_max_clients": 500,
        "startup_timeout_seconds": 5.0,
        "postgres_dsn": "",
        "redis_url": "redis://localhost:6379/0",
        "kafka_bootstrap_servers": "localhost:9092",
        "cassandra_contact_points": "localhost",
        "cassandra_keyspace": "predelinquency",
        "log_level": "INFO",
    }

    def __init__(self, **overrides: Any) -> None:
        values: dict[str, Any] = {}
        for key, default in self._DEFAULTS.items():
            raw = os.environ.get(key.upper())
            values[key] = _coerce_env(raw, default) if raw is not None else default
        values.update(overrides)
        for key, value in values.items():
            setattr(self, key, value)

    # pydantic-settings exposes .model_dump(); mirror it for uniformity.
    def model_dump(self, *_: Any, **__: Any) -> dict[str, Any]:
        return {key: getattr(self, key) for key in self._DEFAULTS}


def _coerce_env(raw: str, default: Any) -> Any:
    if isinstance(default, bool):
        return raw.strip().lower() in {"1", "true", "yes", "on"}
    if isinstance(default, int):
        try:
            return int(raw)
        except ValueError:
            return default
    if isinstance(default, float):
        try:
            return float(raw)
        except ValueError:
            return default
    return raw


@lru_cache(maxsize=1)
def get_settings() -> Any:
    """Return the process settings object.

    Prefers ``src.core.config`` (Wave 0 worker) and degrades to
    :class:`ApiSettings` so the gateway can always boot.
    """

    module = import_optional("src.core.config")
    if module is not None:
        for name in ("get_settings", "load_settings", "settings", "Settings"):
            candidate = getattr(module, name, None)
            if candidate is None:
                continue
            try:
                if name in {"settings", "SETTINGS"} and not callable(candidate):
                    return candidate
                return candidate()
            except Exception:  # pragma: no cover - mis-configured core settings
                continue
    return ApiSettings()


def reset_settings_cache() -> None:
    """Clear the memoised settings object (used by tests / reloads)."""

    get_settings.cache_clear()


def setting(settings: Any, *names: str, default: Any = None) -> Any:
    """Read the first present attribute from ``settings``.

    Handles the (real) chance that another worker exposes upper-case attribute
    names such as ``settings.CORS_ORIGINS``.
    """

    for name in names:
        for variant in (name, name.upper(), name.lower()):
            if hasattr(settings, variant):
                value = getattr(settings, variant)
                if value is not None:
                    return value
    return default


def demo_mode(settings: Any) -> bool:
    raw = setting(settings, "demo_mode", "DEMO_MODE", default=True)
    if isinstance(raw, bool):
        return raw
    return str(raw).strip().lower() in {"1", "true", "yes", "on"}


def seed_demo_users(settings: Any) -> bool:
    """Whether the documented dev accounts may be used (``scripts/migrate.py``)."""

    raw = setting(settings, "seed_demo_users", "SEED_DEMO_USERS", default=True)
    if isinstance(raw, bool):
        return raw
    return str(raw).strip().lower() in {"1", "true", "yes", "on"}


def cors_origins(settings: Any) -> list[str]:
    """Normalise ``CORS_ORIGINS`` to a strict list of origins.

    Accepts a comma-separated string (documented env format), a JSON-ish string
    or an already-parsed sequence, so it works with any settings implementation.
    """

    raw = setting(
        settings,
        "cors_origins",
        "cors_allow_origins",
        "allow_origins",
        default=["http://localhost:5173", "http://localhost:3000"],
    )
    if raw is None:
        return []
    if isinstance(raw, str):
        text = raw.strip()
        if text.startswith("["):
            try:
                parsed = json.loads(text)
                if isinstance(parsed, list):
                    return [str(item).strip().rstrip("/") for item in parsed if str(item).strip()]
            except json.JSONDecodeError:
                pass
        return [part.strip().rstrip("/") for part in text.split(",") if part.strip()]
    if isinstance(raw, (list, tuple, set, frozenset)):
        return [str(item).strip().rstrip("/") for item in raw if str(item).strip()]
    return []


# ---------------------------------------------------------------------------
# Domain enum normalisation (identity-agnostic: enum class may not exist yet)
# ---------------------------------------------------------------------------

ROLE_LEVELS: dict[str, int] = {"ANALYST": 1, "APPROVER": 2, "ADMIN": 3}

INTERVENTION_STATUSES: tuple[str, ...] = (
    "PENDING_APPROVAL",
    "APPROVED",
    "IN_PROGRESS",
    "EXECUTED",
    "FAILED",
    "REJECTED",
    "HARD_STOPPED",
)


def role_value(role: Any) -> str:
    """Return the canonical upper-case role string for enums or plain strings."""

    if role is None:
        return ""
    value = getattr(role, "value", role)
    return str(value).strip().upper()


def role_level(role: Any) -> int:
    """Numeric hierarchy level (ANALYST < APPROVER < ADMIN). 0 == unknown."""

    return ROLE_LEVELS.get(role_value(role), 0)


def status_value(status: Any) -> str:
    if status is None:
        return ""
    value = getattr(status, "value", status)
    return str(value).strip().upper()


def intervention_statuses() -> tuple[str, ...]:
    """Valid intervention statuses, sourced from ``src.domain.enums`` when present."""

    enum_cls = optional_attr("src.domain.enums", "InterventionStatus")
    if enum_cls is not None:
        try:
            return tuple(status_value(member) for member in enum_cls)
        except Exception:  # pragma: no cover
            pass
    return INTERVENTION_STATUSES


# ---------------------------------------------------------------------------
# Logging & correlation ids
# ---------------------------------------------------------------------------

_correlation_id_var: contextvars.ContextVar[str] = contextvars.ContextVar(
    "correlation_id", default="-"
)


def get_logger(name: str = "src.api") -> Any:
    factory = optional_attr("src.core.logging", "get_logger")
    if factory is not None:
        try:
            return factory(name)
        except Exception:  # pragma: no cover
            pass
    try:
        import structlog

        return structlog.get_logger(name)
    except Exception:  # pragma: no cover
        import logging

        return logging.getLogger(name)


def set_correlation_id(value: str) -> str:
    _correlation_id_var.set(value)
    binder = optional_attr("src.core.logging", "set_correlation_id")
    if binder is not None:
        try:
            binder(value)
        except Exception:  # pragma: no cover
            pass
    return value


def current_correlation_id() -> str:
    getter = optional_attr("src.core.logging", "get_correlation_id")
    if getter is not None:
        try:
            value = getter()
            if value:
                return str(value)
        except Exception:  # pragma: no cover
            pass
    return _correlation_id_var.get()


# ---------------------------------------------------------------------------
# Serialisation helpers (repos may return dicts, Pydantic models or DataFrames)
# ---------------------------------------------------------------------------


def now_utc() -> _dt.datetime:
    return _dt.datetime.now(_dt.timezone.utc)


def is_awaitable(value: Any) -> bool:
    return isinstance(value, Awaitable) or hasattr(value, "__await__")


async def maybe_await(value: Any) -> Any:
    if is_awaitable(value):
        return await value
    return value


def jsonify(value: Any) -> Any:
    """Convert a value into something ``jsonable_encoder``/JSON can carry."""

    if value is None or isinstance(value, (str, bool, int)):
        return value
    if isinstance(value, float):
        return None if (math.isnan(value) or math.isinf(value)) else value
    if isinstance(value, Decimal):
        return float(value)
    if isinstance(value, (_dt.datetime, _dt.date, _dt.time)):
        return value.isoformat()
    if isinstance(value, _dt.timedelta):
        return value.total_seconds()
    if isinstance(value, (bytes, bytearray)):
        return value.decode("utf-8", "replace")
    if isinstance(value, Mapping):
        return {str(key): jsonify(item) for key, item in value.items()}
    if isinstance(value, (list, tuple, set, frozenset)):
        return [jsonify(item) for item in value]
    # numpy scalars / pandas NaT / UUID / etc.
    for attr in ("item", "hex"):
        candidate = getattr(value, attr, None)
        if callable(candidate) and value.__class__.__module__ in {"numpy", "uuid"}:
            try:
                return jsonify(candidate())
            except Exception:  # pragma: no cover
                break
    if hasattr(value, "isoformat"):
        try:
            return value.isoformat()
        except Exception:  # pragma: no cover
            pass
    if is_dataclass(value):
        return jsonify(asdict(value))
    return str(value)


def to_dict(value: Any) -> dict[str, Any]:
    """Best-effort dict view of a repo / ML return value."""

    if value is None:
        return {}
    if isinstance(value, Mapping):
        return dict(value)
    for attr in ("model_dump", "dict", "_asdict"):
        dumper = getattr(value, attr, None)
        if callable(dumper):
            try:
                dumped = dumper()
                if isinstance(dumped, Mapping):
                    return dict(dumped)
            except Exception:  # pragma: no cover
                continue
    if is_dataclass(value):
        return asdict(value)
    if hasattr(value, "__dict__"):
        return {
            key: item
            for key, item in vars(value).items()
            if not key.startswith("_") and not callable(item)
        }
    return {}


def _is_dataframe(value: Any) -> bool:
    return (
        value.__class__.__name__ == "DataFrame"
        and hasattr(value, "to_dict")
        and hasattr(value, "columns")
    )


def to_records(value: Any) -> list[dict[str, Any]]:
    """Normalise a DataFrame / list / single dict into a JSON-safe record list."""

    if value is None:
        return []
    if _is_dataframe(value):
        try:
            return [jsonify(record) for record in value.to_dict("records")]
        except Exception:  # pragma: no cover
            return []
    if isinstance(value, Mapping):
        return [jsonify(dict(value))]
    if isinstance(value, (list, tuple, set)):
        records: list[dict[str, Any]] = []
        for item in value:
            record = to_dict(item) if not isinstance(item, Mapping) else dict(item)
            records.append(jsonify(record))
        return records
    record = to_dict(value)
    return [jsonify(record)] if record else []


# ---------------------------------------------------------------------------
# Tolerant repo / adapter invocation
# ---------------------------------------------------------------------------


def call_first_method(
    target: Any,
    names: Sequence[str],
    /,
    *args: Any,
    **kwargs: Any,
) -> tuple[bool, Any]:
    """Call the first method on ``target`` that accepts ``kwargs``.

    Returns ``(found, result)`` where ``result`` may be awaitable.  Repository
    implementations from the storage tier may name the same operation
    ``list_interventions`` or ``list``; this keeps the API coupled to the
    contract rather than to one spelling.
    """

    for name in names:
        method = getattr(target, name, None)
        if not callable(method):
            continue
        try:
            return True, method(*args, **kwargs)
        except TypeError:
            try:
                return True, method(*args)
            except TypeError:
                continue
    return False, None


def first_attr(value: Any, names: Iterable[str], default: Any = None) -> Any:
    for name in names:
        candidate = value.get(name) if isinstance(value, Mapping) else getattr(value, name, None)
        if candidate is not None:
            return candidate
    return default
