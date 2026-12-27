"""JWT (HS*/RS256) authentication, RBAC dependencies and password hashing.

Security invariants enforced here:

* the authenticated actor (``user_id`` / ``role`` / ``email``) always comes from
  a *verified* JWT — never from a request body;
* roles are hierarchical: ``ANALYST`` < ``APPROVER`` < ``ADMIN``;
* WebSocket / EventSource transports use short-lived, session-scoped tokens
  rather than the long-lived access token;
* password hashing/verification lives in ``src.core.passwords`` and remains
  interoperable with existing bcrypt/passlib/argon2 hashes.
"""

from __future__ import annotations

import hmac
import uuid
from dataclasses import dataclass, field
from functools import lru_cache
from typing import Any, Awaitable, Callable, Mapping

import jwt
from fastapi import Depends, Request
from fastapi.security import HTTPAuthorizationCredentials, HTTPBearer

from ..core.config import Settings, get_settings
from ..core.logging import get_logger
from ..core.passwords import hash_password, verify_password
from ..core.utils import to_mapping, utcnow
from ..domain.enums import role_level, role_value
from .errors import Forbidden, ServiceUnavailable, Unauthorized

__all__ = [
    "DEV_PASSWORD",
    "DEV_SEEDS",
    "Principal",
    "authenticate",
    "bearer_scheme",
    "create_access_token",
    "create_refresh_token",
    "create_ws_token",
    "decode_token",
    "dev_seed_user",
    "get_current_principal",
    "hash_password",
    "principal_from_claims",
    "remember_token_claims",
    "require_role",
    "role_at_least",
    "verify_password",
]

# ---------------------------------------------------------------------------
# Dev seed accounts (must stay in lockstep with scripts/migrate.py seeds)
# ---------------------------------------------------------------------------

DEV_PASSWORD = "EarlySignal!123"

DEV_SEEDS: dict[str, dict[str, str]] = {
    "analyst@earlysignal.local": {"role": "ANALYST", "full_name": "Analyst Demo"},
    "approver@earlysignal.local": {"role": "APPROVER", "full_name": "Approver Demo"},
    "admin@earlysignal.local": {"role": "ADMIN", "full_name": "Admin Demo"},
}

_DEV_NAMESPACE = uuid.UUID("6f9619ff-8b86-d011-b42d-00c04fc964ff")

_log = get_logger("src.api.auth")


@lru_cache(maxsize=1)
def _dev_password_hash() -> str:
    return hash_password(DEV_PASSWORD)


def dev_seed_user(email: str) -> dict[str, Any] | None:
    """Deterministic dev user record (stable ids across restarts/tests)."""

    seed = DEV_SEEDS.get((email or "").strip().lower())
    if seed is None:
        return None
    return {
        "id": str(uuid.uuid5(_DEV_NAMESPACE, seed["role"].lower() + ":" + email.strip().lower())),
        "email": email.strip().lower(),
        "full_name": seed["full_name"],
        "role": seed["role"],
        "is_active": True,
        "password_hash": _dev_password_hash(),
    }


# ---------------------------------------------------------------------------
# Tokens
# ---------------------------------------------------------------------------

_ACCESS = "access"
_REFRESH = "refresh"
_WS = "ws"


def _secret(settings: Settings) -> tuple[str, str]:
    return settings.jwt_secret, settings.jwt_algorithm


@lru_cache(maxsize=8)
def _rsa_verify_key(secret: str) -> Any:
    if "PRIVATE KEY" not in secret:
        return secret
    from cryptography.hazmat.primitives import serialization

    key = serialization.load_pem_private_key(secret.encode("utf-8"), password=None)
    return key.public_key()


def _encode(claims: dict[str, Any], *, settings: Settings | None, ttl_seconds: int) -> str:
    secret, algorithm = _secret(settings or get_settings())
    issued = utcnow()
    payload = {
        **claims,
        "jti": uuid.uuid4().hex,
        "iat": int(issued.timestamp()),
        "nbf": int(issued.timestamp()),
        "exp": int((issued.timestamp() + ttl_seconds)),
        "iss": "early-signal",
    }
    return jwt.encode(payload, secret, algorithm=algorithm)


def create_access_token(
    subject: str,
    email: str,
    role: Any,
    *,
    settings: Settings | None = None,
    expires_minutes: int | None = None,
) -> str:
    resolved = settings or get_settings()
    minutes = expires_minutes if expires_minutes is not None else resolved.jwt_expire_minutes
    return _encode(
        {"sub": str(subject), "email": email, "role": role_value(role), "token_type": _ACCESS},
        settings=resolved,
        ttl_seconds=int(minutes * 60),
    )


def create_refresh_token(
    subject: str,
    email: str,
    role: Any,
    *,
    settings: Settings | None = None,
    expires_minutes: int | None = None,
) -> str:
    resolved = settings or get_settings()
    minutes = (
        expires_minutes
        if expires_minutes is not None
        else resolved.jwt_refresh_expire_days * 60 * 24
    )
    return _encode(
        {"sub": str(subject), "email": email, "role": role_value(role), "token_type": _REFRESH},
        settings=resolved,
        ttl_seconds=int(minutes * 60),
    )


def create_ws_token(
    session_id: str,
    subject: str,
    role: Any,
    *,
    settings: Settings | None = None,
    ttl_seconds: int | None = None,
) -> str:
    """Mint a short-lived, session-scoped token for the voice WebSocket."""

    resolved = settings or get_settings()
    ttl = ttl_seconds if ttl_seconds is not None else resolved.ws_token_expire_seconds
    return _encode(
        {
            "sub": str(subject),
            "role": role_value(role),
            "token_type": _WS,
            "session_id": str(session_id),
        },
        settings=resolved,
        ttl_seconds=int(ttl),
    )


def decode_token(
    token: str,
    *,
    settings: Settings | None = None,
    expected_type: str | None = None,
    session_id: str | None = None,
) -> dict[str, Any]:
    """Verify a token and return its claims, raising :class:`Unauthorized`."""

    if not token or not isinstance(token, str):
        raise Unauthorized("Missing bearer token")
    secret, algorithm = _secret(settings or get_settings())
    verify_key = _rsa_verify_key(secret) if algorithm == "RS256" else secret
    try:
        claims = jwt.decode(
            token,
            verify_key,
            algorithms=[algorithm],
            options={"require": ["exp", "sub"]},
        )
    except jwt.ExpiredSignatureError as exc:
        raise Unauthorized("Token expired", code="token_expired") from exc
    except jwt.InvalidTokenError as exc:
        raise Unauthorized("Invalid token", code="invalid_token") from exc
    except Exception as exc:  # noqa: BLE001 - malformed key material never 500s
        raise Unauthorized("Invalid token", code="invalid_token") from exc

    token_type = str(claims.get("token_type") or _ACCESS)
    if expected_type is not None and token_type != expected_type:
        raise Unauthorized(
            f"Wrong token type: expected {expected_type}",
            code="invalid_token_type",
            detail={"token_type": token_type},
        )
    if expected_type == _WS:
        if session_id is not None and str(claims.get("session_id")) != str(session_id):
            raise Forbidden("Token is not scoped to this voice session", code="token_scope_mismatch")
    return claims


@dataclass(frozen=True)
class Principal:
    """The verified caller, stamped onto every mutation."""

    user_id: str
    email: str
    role: str
    claims: Mapping[str, Any] = field(default_factory=dict)

    def is_at_least(self, minimum: Any) -> bool:
        return role_level(self.role) >= role_level(minimum)

    def as_dict(self) -> dict[str, Any]:
        return {"user_id": self.user_id, "email": self.email, "role": self.role}


def role_at_least(role: Any, minimum: Any) -> bool:
    return role_level(role) >= role_level(minimum)


def principal_from_claims(claims: Mapping[str, Any]) -> Principal:
    user_id = claims.get("sub")
    role = role_value(claims.get("role"))
    if not user_id or not role:
        raise Unauthorized("Token missing subject or role", code="invalid_token")
    return Principal(
        user_id=str(user_id),
        email=str(claims.get("email") or ""),
        role=role,
        claims=dict(claims),
    )


# ---------------------------------------------------------------------------
# Per-request decode cache
# ---------------------------------------------------------------------------
# The rate-limit middleware already verifies the bearer token to pick a budget
# bucket.  Stash that verified result on ``request.state`` so the auth
# dependency re-uses it instead of decoding the same JWT a second time.


def remember_token_claims(request: Any, token: str, claims: Mapping[str, Any]) -> None:
    """Cache a successfully verified token's claims on ``request.state``."""

    state = getattr(request, "state", None)
    if state is None:
        return
    try:
        state.jwt_token = token
        state.jwt_claims = dict(claims)
    except Exception:  # noqa: BLE001 - state cache is strictly best effort
        return


def _cached_principal(request: Any, token: str) -> Principal | None:
    state = getattr(request, "state", None)
    if state is None or getattr(state, "jwt_token", None) != token:
        return None
    principal = getattr(state, "jwt_principal", None)
    if isinstance(principal, Principal):
        return principal
    claims = getattr(state, "jwt_claims", None)
    if not claims:
        return None
    resolved = principal_from_claims(claims)
    try:
        state.jwt_principal = resolved
    except Exception:  # noqa: BLE001 - state cache is strictly best effort
        pass
    return resolved


# ---------------------------------------------------------------------------
# Login / refresh
# ---------------------------------------------------------------------------


async def authenticate(
    email: str,
    password: str,
    *,
    users_repo: Any | None = None,
    settings: Settings | None = None,
) -> dict[str, Any]:
    """Authenticate a user, tolerating an unavailable/mocked users repository.

    The dev seed accounts remain usable only while ``DEMO_MODE`` is enabled.
    """

    resolved = settings or get_settings()
    normalised = (email or "").strip().lower()
    if not normalised or not password:
        raise Unauthorized("Invalid email or password")

    allow_dev_seeds = bool(resolved.demo_mode or resolved.seed_demo_users)
    user: dict[str, Any] | None = None
    if users_repo is None:
        if not allow_dev_seeds:
            raise ServiceUnavailable("Authentication provider unavailable")
    else:
        try:
            user = await _repo_authenticate(users_repo, normalised, password)
        except Exception as exc:  # noqa: BLE001 - map repo outage honestly
            if not allow_dev_seeds:
                _log.warning("auth_repo_unavailable", error=repr(exc))
                raise ServiceUnavailable("Authentication provider unavailable") from exc
            user = None

    if user:
        if not bool(user.get("is_active", True)):
            raise Forbidden("Account is disabled", code="account_disabled")
        user.setdefault("email", normalised)
        user.setdefault("role", "ANALYST")
        return user

    # Documented dev accounts (scripts/migrate.py seeds). Never available in
    # production: SEED_DEMO_USERS/DEMO_MODE are both forced false there.
    if allow_dev_seeds:
        seed = dev_seed_user(normalised)
        if seed is not None and hmac.compare_digest(password, DEV_PASSWORD):
            return seed

    raise Unauthorized("Invalid email or password")


async def _repo_authenticate(users_repo: Any | None, email: str, password: str) -> dict[str, Any] | None:
    """Verify credentials through the storage tier (sha/bcrypt/passlib)."""

    if users_repo is None:
        return None
    user = to_mapping(await users_repo.authenticate(email=email, password=password))
    return user or None


# ---------------------------------------------------------------------------
# FastAPI dependencies
# ---------------------------------------------------------------------------

bearer_scheme = HTTPBearer(auto_error=False, scheme_name="BearerJWT")


def settings_from_app(request: Any) -> Settings:
    settings = getattr(request.app.state, "settings", None)
    return settings if isinstance(settings, Settings) else get_settings()


def _token_from_credentials(
    request: Any,
    credentials: HTTPAuthorizationCredentials | None,
    query_token: str | None = None,
) -> str:
    if credentials is not None and credentials.scheme.lower() == "bearer" and credentials.credentials:
        return credentials.credentials
    if query_token:
        return query_token
    header_token = None
    try:
        header_token = request.query_params.get("token")
    except Exception:  # pragma: no cover
        header_token = None
    if header_token:
        return str(header_token)
    raise Unauthorized("Missing bearer token", code="missing_token")


async def get_current_principal(
    request: Request,
    credentials: HTTPAuthorizationCredentials | None = Depends(bearer_scheme),
    token: str | None = None,
) -> Principal:
    """Return the verified caller for any authenticated endpoint."""

    raw = _token_from_credentials(request, credentials, token)
    cached = _cached_principal(request, raw)
    if cached is not None:
        return cached
    claims = decode_token(raw, settings=settings_from_app(request), expected_type=_ACCESS)
    principal = principal_from_claims(claims)
    remember_token_claims(request, raw, claims)
    state = getattr(request, "state", None)
    if state is not None:
        try:
            state.jwt_principal = principal
        except Exception:  # noqa: BLE001 - state cache is strictly best effort
            pass
    return principal


def require_role(minimum: Any) -> Callable[..., Awaitable[Principal]]:
    """Build a dependency enforcing the RBAC hierarchy (ANALYST<APPROVER<ADMIN)."""

    minimum_level = role_level(minimum)
    if minimum_level <= 0:
        raise ValueError(f"Unknown role: {minimum!r}")
    label = role_value(minimum)

    async def dependency(
        request: Request,
        credentials: HTTPAuthorizationCredentials | None = Depends(bearer_scheme),
    ) -> Principal:
        principal = await get_current_principal(request, credentials)
        if role_level(principal.role) < minimum_level:
            raise Forbidden(
                f"Role {label} or higher required",
                code="insufficient_role",
                detail={"required": label, "actual": principal.role},
            )
        return principal

    dependency.__name__ = f"require_role_{label.lower()}"
    return dependency
