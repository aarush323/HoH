"""Pure shared utilities for configuration, streaming and adapter boundaries.

No framework, storage or domain-specific policy lives here.  Every helper is
deterministic with respect to its arguments and safe to use from ``src.core``
and higher layers.
"""

from __future__ import annotations

import asyncio
import inspect
import json
import math
import uuid
from contextlib import suppress
from dataclasses import asdict, is_dataclass
from datetime import date, datetime, time, timedelta, timezone
from decimal import Decimal
from enum import Enum
from typing import Any, Callable, Mapping

__all__ = [
    "utcnow",
    "new_id",
    "ensure_uuid",
    "uuid_or_none",
    "as_str",
    "normalize_token",
    "parse_date",
    "jsonable",
    "json_dumps",
    "to_mapping",
    "to_records",
    "pick",
    "coerce_int",
    "coerce_float",
    "await_maybe",
    "call_maybe_async",
    "call_with_supported_kwargs",
]

_UUID_NAMESPACE = uuid.uuid5(uuid.NAMESPACE_URL, "https://earlysignal.hoh/streaming")


def utcnow() -> datetime:
    """Timezone-aware UTC timestamp."""
    return datetime.now(timezone.utc)


def new_id() -> str:
    return str(uuid.uuid4())


def ensure_uuid(value: Any) -> str:
    """Return a canonical UUID string for the domain envelope contracts.

    External correlation tokens are deterministically mapped with UUIDv5 so the
    same token always produces the same traceable id.
    """
    if isinstance(value, uuid.UUID):
        return str(value)
    if value is None:
        return str(uuid.uuid4())
    text = str(value).strip()
    try:
        return str(uuid.UUID(text))
    except (ValueError, AttributeError, TypeError):
        return str(uuid.uuid5(_UUID_NAMESPACE, text))


def uuid_or_none(value: Any) -> uuid.UUID | None:
    if value is None:
        return None
    if isinstance(value, str) and not value.strip():
        return None
    try:
        return value if isinstance(value, uuid.UUID) else uuid.UUID(str(value))
    except (ValueError, AttributeError, TypeError):
        return uuid.UUID(ensure_uuid(value))


def as_str(value: Any) -> str | None:
    """Stringify enums/values while preserving ``None``."""
    if value is None:
        return None
    if isinstance(value, Enum):
        return str(value.value)
    return str(value)


def normalize_token(value: Any) -> str:
    """Lowercase, trimmed token used for status/channel/tier comparisons."""
    return (as_str(value) or "").strip().lower()


def parse_date(value: Any) -> date | None:
    """Parse ``date``/``datetime``/ISO string/``YYYY-MM-DD`` robustly."""
    if value is None:
        return None
    if isinstance(value, datetime):
        return value.date()
    if isinstance(value, date):
        return value
    if isinstance(value, str):
        text = value.strip()
        if not text:
            return None
        try:
            return date.fromisoformat(text[:10])
        except ValueError:
            parsed = datetime.fromisoformat(text.replace("Z", "+00:00"))
            return parsed.date()
    if hasattr(value, "date") and callable(getattr(value, "date")):
        with suppress(Exception):
            parsed = value.date()  # pandas.Timestamp
            if isinstance(parsed, datetime):
                return parsed.date()
            if isinstance(parsed, date):
                return parsed
    raise ValueError(f"cannot parse date from {value!r}")


def jsonable(value: Any) -> Any:
    """Recursively convert domain objects into JSON-safe primitives."""
    if value is None or isinstance(value, (str, bool, int)):
        return value
    if isinstance(value, float):
        return value if math.isfinite(value) else None
    if isinstance(value, Enum):
        return jsonable(value.value)
    if isinstance(value, Decimal):
        return jsonable(float(value))
    if isinstance(value, (datetime, date, time)):
        return value.isoformat()
    if isinstance(value, timedelta):
        return value.total_seconds()
    if isinstance(value, (bytes, bytearray)):
        return value.decode("utf-8", "replace")
    if isinstance(value, (uuid.UUID,)):
        return str(value)
    if isinstance(value, Mapping):
        return {str(k): jsonable(v) for k, v in value.items()}
    if isinstance(value, (list, tuple, set, frozenset)):
        return [jsonable(v) for v in value]
    if hasattr(value, "model_dump"):
        with suppress(Exception):
            return jsonable(value.model_dump(mode="json"))
        with suppress(Exception):
            return jsonable(value.model_dump())
    if is_dataclass(value) and not isinstance(value, type):
        return jsonable(asdict(value))
    if hasattr(value, "item"):  # numpy scalars
        with suppress(Exception):
            return jsonable(value.item())
    if hasattr(value, "isoformat"):
        with suppress(Exception):
            return value.isoformat()
    return str(value)


def json_dumps(value: Any) -> str:
    return json.dumps(jsonable(value), ensure_ascii=False, separators=(",", ":"))


def to_mapping(value: Any) -> dict[str, Any]:
    """Best-effort mapping view over dicts, Pydantic models and objects."""
    if value is None:
        return {}
    if isinstance(value, Mapping):
        return dict(value)
    for attr in ("model_dump", "dict", "_asdict"):
        dumper = getattr(value, attr, None)
        if callable(dumper):
            with suppress(Exception):
                dumped = dumper()
                if isinstance(dumped, Mapping):
                    return dict(dumped)
    if is_dataclass(value) and not isinstance(value, type):
        return asdict(value)
    if hasattr(value, "__dict__"):
        return {
            key: val
            for key, val in vars(value).items()
            if not key.startswith("_") and not callable(val)
        }
    return {}


def to_records(value: Any) -> list[dict[str, Any]]:
    """Normalise a DataFrame / list / single object into JSON-safe records."""
    if value is None:
        return []
    if (
        value.__class__.__name__ == "DataFrame"
        and hasattr(value, "to_dict")
        and hasattr(value, "columns")
    ):
        with suppress(Exception):
            return [jsonable(record) for record in value.to_dict("records")]
        return []
    if isinstance(value, Mapping):
        return [jsonable(dict(value))]
    if isinstance(value, (list, tuple, set, frozenset)):
        return [jsonable(to_mapping(item)) for item in value]
    record = to_mapping(value)
    return [jsonable(record)] if record else []


def pick(mapping: Mapping[str, Any], *names: str, default: Any = None) -> Any:
    """First non-``None`` value among ``names``."""
    for name in names:
        if name in mapping and mapping[name] is not None:
            return mapping[name]
    return default


def coerce_int(value: Any, default: int = 0) -> int:
    try:
        return int(value)
    except (TypeError, ValueError):
        return default


def coerce_float(value: Any, default: float | None = None) -> float | None:
    try:
        number = float(value)
    except (TypeError, ValueError):
        return default
    return number if math.isfinite(number) else default


async def await_maybe(value: Any) -> Any:
    """Await ``value`` when it is awaitable, otherwise return it unchanged."""
    if inspect.isawaitable(value):
        return await value
    return value


async def call_maybe_async(
    fn: Callable[..., Any],
    /,
    *args: Any,
    offload: bool = True,
    **kwargs: Any,
) -> Any:
    """Invoke a sync or async dependency without blocking the event loop.

    Synchronous callables are executed in a worker thread via
    :func:`asyncio.to_thread`; coroutine functions are awaited directly.
    Callables that return an awaitable are awaited as well.
    """
    if inspect.iscoroutinefunction(fn):
        return await fn(*args, **kwargs)
    if offload:
        result = await asyncio.to_thread(fn, *args, **kwargs)
    else:
        result = fn(*args, **kwargs)
    return await await_maybe(result)


def call_with_supported_kwargs(
    fn: Callable[..., Any], /, *args: Any, **kwargs: Any
) -> Any:
    """Call ``fn`` filtering ``kwargs`` down to its accepted parameter names.

    Functions declaring ``**kwargs`` receive everything.
    """
    try:
        signature = inspect.signature(fn)
    except (TypeError, ValueError):
        return fn(*args, **kwargs)
    params = signature.parameters
    if any(p.kind is inspect.Parameter.VAR_KEYWORD for p in params.values()):
        return fn(*args, **kwargs)
    allowed = {
        name
        for name, param in params.items()
        if param.kind
        in (inspect.Parameter.POSITIONAL_OR_KEYWORD, inspect.Parameter.KEYWORD_ONLY)
    }
    filtered = {key: value for key, value in kwargs.items() if key in allowed}
    if not filtered and not args and kwargs:
        required = [
            p
            for p in params.values()
            if p.default is inspect.Parameter.empty
            and p.kind is inspect.Parameter.POSITIONAL_OR_KEYWORD
        ]
        if len(required) == 1:
            return fn(kwargs[next(iter(kwargs))])
    return fn(*args, **filtered)
