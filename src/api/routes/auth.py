"""``/api/auth`` — JWT login, refresh and identity (LLD §8)."""

from __future__ import annotations

from typing import Any

from fastapi import APIRouter, Depends, Request

from ...core.config import Settings
from ...core.logging import get_logger
from ...core.utils import to_mapping
from ...domain.enums import ROLE_LEVELS, role_level, role_value
from ..auth import (
    authenticate,
    create_access_token,
    create_refresh_token,
    decode_token,
    get_current_principal,
    principal_from_claims,
    require_role,
)
from ..deps import get_app_settings, get_users_repo_optional
from ..errors import ServiceUnavailable, Unauthorized
from ..schemas import LoginRequest, MeResponse, RefreshRequest, TokenResponse, UserOut

router = APIRouter(prefix="/api/auth", tags=["auth"])

_log = get_logger("src.api.routes.auth")

_PERMISSIONS: dict[str, list[str]] = {
    "ANALYST": [
        "dashboard:read",
        "customers:read",
        "models:read",
        "whatif:run",
        "ingest:write",
        "stream:read",
        "audit:read",
    ],
    "APPROVER": ["approvals:write", "voice:write"],
    "ADMIN": ["admin:manage", "policy:write", "dlq:read"],
}


def permissions_for(role: Any) -> list[str]:
    level = role_level(role)
    granted: list[str] = []
    for name, required_level in ROLE_LEVELS.items():
        if level >= required_level:
            granted.extend(_PERMISSIONS[name])
    return granted


def _user_out(user: dict[str, Any]) -> UserOut:
    data = to_mapping(user)
    return UserOut(
        id=str(data.get("id") or data.get("user_id") or data.get("email") or "unknown"),
        email=str(data.get("email") or ""),
        full_name=data.get("full_name") or data.get("name"),
        role=role_value(data.get("role") or "ANALYST"),
        is_active=bool(data.get("is_active", True)),
    )


def _token_pair(user: dict[str, Any], settings: Settings) -> dict[str, Any]:
    user_id = str(user.get("id") or user.get("user_id") or user.get("email"))
    email = str(user.get("email") or "")
    role = role_value(user.get("role") or "ANALYST")
    minutes = settings.jwt_expire_minutes
    return {
        "access_token": create_access_token(user_id, email, role, settings=settings),
        "refresh_token": create_refresh_token(user_id, email, role, settings=settings),
        "expires_in": minutes * 60,
        "user": _user_out({**user, "id": user_id, "email": email, "role": role}),
    }


@router.post("/login", response_model=TokenResponse)
async def login(
    body: LoginRequest,
    request: Request,
    users_repo: Any | None = Depends(get_users_repo_optional),
) -> TokenResponse:
    settings = get_app_settings(request)
    user = await authenticate(
        body.email,
        body.password,
        users_repo=users_repo,
        settings=settings,
    )
    return TokenResponse(**_token_pair(user, settings))


async def _stored_user(
    users_repo: Any | None, user_id: str, settings: Settings
) -> dict[str, Any]:
    if users_repo is None:
        if settings.is_production:
            raise ServiceUnavailable("User directory unavailable")
        return {}
    try:
        user = to_mapping(await users_repo.get_by_id(user_id))
    except Exception as exc:  # noqa: BLE001 - role change / deletion mid-session
        if settings.is_production:
            _log.warning("auth_user_lookup_failed", error=repr(exc))
            raise ServiceUnavailable("User directory unavailable") from exc
        return {}
    if not user and settings.is_production:
        raise Unauthorized("User account not found", code="account_not_found")
    return user


@router.post("/refresh", response_model=TokenResponse)
async def refresh(
    body: RefreshRequest,
    request: Request,
    users_repo: Any | None = Depends(get_users_repo_optional),
) -> TokenResponse:
    settings = get_app_settings(request)
    claims = decode_token(body.refresh_token, settings=settings, expected_type="refresh")
    principal = principal_from_claims(claims)

    user: dict[str, Any] = {
        "id": principal.user_id,
        "email": principal.email,
        "role": principal.role,
        "is_active": True,
    }
    stored = await _stored_user(users_repo, principal.user_id, settings)
    if stored:
        if not bool(stored.get("is_active", True)):
            raise Unauthorized("Account is disabled", code="account_disabled")
        user.update({key: value for key, value in stored.items() if value is not None})
    return TokenResponse(**_token_pair(user, settings))


@router.get("/me", response_model=MeResponse)
async def me(
    request: Request,
    principal: Any = Depends(require_role("ANALYST")),
    users_repo: Any | None = Depends(get_users_repo_optional),
) -> MeResponse:
    user: dict[str, Any] = {
        "id": principal.user_id,
        "email": principal.email,
        "role": principal.role,
        "is_active": True,
    }
    settings = get_app_settings(request)
    stored = await _stored_user(users_repo, principal.user_id, settings)
    if stored:
        user.update({key: value for key, value in stored.items() if value is not None})
    return MeResponse(
        user=_user_out(user),
        permissions=permissions_for(user.get("role") or principal.role),
    )


@router.get("/principal", response_model=MeResponse)
async def principal_info(
    request: Request,
    principal: Any = Depends(get_current_principal),
) -> MeResponse:
    """Alias of ``/me`` for clients holding only the bearer principal."""

    return MeResponse(
        user=_user_out(
            {
                "id": principal.user_id,
                "email": principal.email,
                "role": principal.role,
                "is_active": True,
            }
        ),
        permissions=permissions_for(principal.role),
    )
