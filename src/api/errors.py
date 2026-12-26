"""Structured API errors and exception handlers.

Every failure path returns a real HTTP status code with a stable JSON envelope::

    {"error": {"code": "...", "message": "...", "detail": {...}},
     "correlation_id": "..."}

There is no code path in this package that returns ``200`` with an error body.
"""

from __future__ import annotations

from typing import Any, Mapping

from fastapi import FastAPI
from fastapi.exceptions import RequestValidationError
from fastapi.responses import JSONResponse
from starlette.exceptions import HTTPException as StarletteHTTPException

from ..core.logging import get_correlation_id, get_logger
from ..core.utils import jsonable

__all__ = [
    "ApiError",
    "BadRequest",
    "Conflict",
    "Forbidden",
    "NotFound",
    "ServiceUnavailable",
    "Unauthorized",
    "UnprocessableEntity",
    "error_body",
    "install_exception_handlers",
    "unhandled_error_response",
]

_log = get_logger("src.api.errors")

_STATUS_CODES: dict[int, str] = {
    400: "bad_request",
    401: "unauthorized",
    403: "forbidden",
    404: "not_found",
    405: "method_not_allowed",
    409: "conflict",
    422: "unprocessable_entity",
    429: "rate_limited",
    500: "internal_error",
    503: "service_unavailable",
}

# Headers a handler must not let Starlette overwrite (WWW-Authenticate is fine).
_DEFAULT_CODES: dict[int, str] = dict(_STATUS_CODES)


class ApiError(Exception):
    """Base class for all deliberate API failures."""

    status_code: int = 500
    code: str = "internal_error"

    def __init__(
        self,
        message: str,
        *,
        status_code: int | None = None,
        code: str | None = None,
        detail: Mapping[str, Any] | None = None,
        headers: Mapping[str, str] | None = None,
    ) -> None:
        super().__init__(message)
        self.message = message
        if status_code is not None:
            self.status_code = status_code
        if code is not None:
            self.code = code
        elif self.status_code in _DEFAULT_CODES:
            self.code = _DEFAULT_CODES[self.status_code]
        self.detail: dict[str, Any] = jsonable(dict(detail or {}))
        self.headers: dict[str, str] = dict(headers or {})


class BadRequest(ApiError):
    status_code = 400
    code = "bad_request"


class Unauthorized(ApiError):
    status_code = 401
    code = "unauthorized"


class Forbidden(ApiError):
    status_code = 403
    code = "forbidden"


class NotFound(ApiError):
    status_code = 404
    code = "not_found"


class Conflict(ApiError):
    status_code = 409
    code = "conflict"


class UnprocessableEntity(ApiError):
    status_code = 422
    code = "unprocessable_entity"


class ServiceUnavailable(ApiError):
    status_code = 503
    code = "service_unavailable"


def error_body(
    code: str,
    message: str,
    *,
    detail: Mapping[str, Any] | None = None,
    correlation_id: str | None = None,
) -> dict[str, Any]:
    payload: dict[str, Any] = {
        "error": {
            "code": code,
            "message": message,
            "detail": jsonable(dict(detail or {})),
        }
    }
    cid = correlation_id or get_correlation_id()
    if cid and cid != "-":
        payload["correlation_id"] = cid
    return payload


def _request_correlation_id(request: Any) -> str | None:
    state = getattr(request, "state", None)
    return getattr(state, "correlation_id", None) or get_correlation_id()


def _response(
    status_code: int,
    code: str,
    message: str,
    *,
    detail: Mapping[str, Any] | None = None,
    headers: Mapping[str, str] | None = None,
    correlation_id: str | None = None,
) -> JSONResponse:
    return JSONResponse(
        status_code=status_code,
        content=error_body(
            code, message, detail=detail, correlation_id=correlation_id
        ),
        headers=dict(headers or {}),
    )


def unhandled_error_response(request: Any, exc: Exception) -> JSONResponse:
    """Log and envelope an unexpected exception while request context is bound."""
    _log.exception(
        "unhandled_api_exception",
        path=getattr(getattr(request, "url", None), "path", None),
        error=repr(exc),
    )
    return _response(
        500,
        "internal_error",
        "Internal server error",
        detail={"type": exc.__class__.__name__},
        correlation_id=_request_correlation_id(request),
    )


def install_exception_handlers(app: FastAPI) -> None:
    """Register handlers so no exception escapes as a 200/HTML error page."""

    @app.exception_handler(ApiError)
    async def _api_error_handler(request, exc: ApiError) -> JSONResponse:  # type: ignore[no-untyped-def]
        headers = dict(exc.headers)
        if exc.status_code == 401 and "WWW-Authenticate" not in headers:
            headers["WWW-Authenticate"] = "Bearer"
        return _response(
            exc.status_code,
            exc.code,
            exc.message,
            detail=exc.detail,
            headers=headers,
            correlation_id=_request_correlation_id(request),
        )

    @app.exception_handler(StarletteHTTPException)
    async def _http_error_handler(request, exc: StarletteHTTPException) -> JSONResponse:  # type: ignore[no-untyped-def]
        detail = exc.detail
        message = "Request failed"
        extra: dict[str, Any] = {}
        if isinstance(detail, str):
            message = detail
        elif isinstance(detail, Mapping):
            message = str(detail.get("message") or detail.get("detail") or message)
            extra = {key: value for key, value in detail.items() if key not in {"message", "detail"}}
        code = _DEFAULT_CODES.get(exc.status_code, "http_error")
        return _response(
            exc.status_code,
            code,
            message,
            detail=extra,
            headers=getattr(exc, "headers", None),
            correlation_id=_request_correlation_id(request),
        )

    @app.exception_handler(RequestValidationError)
    async def _validation_error_handler(request, exc: RequestValidationError) -> JSONResponse:  # type: ignore[no-untyped-def]
        return _response(
            422,
            "unprocessable_entity",
            "Request validation failed",
            detail={"errors": jsonable(exc.errors())},
            correlation_id=_request_correlation_id(request),
        )

    @app.exception_handler(Exception)
    async def _unhandled_error_handler(request, exc: Exception) -> JSONResponse:  # type: ignore[no-untyped-def]
        return unhandled_error_response(request, exc)
