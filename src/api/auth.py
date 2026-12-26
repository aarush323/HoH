"""JWT (HS256) authentication, RBAC dependencies and password hashing.

Security invariants enforced here:

* the authenticated actor (``user_id`` / ``role`` / ``email``) always comes from
  a *verified* JWT — never from a request body;
* roles are hierarchical: ``ANALYST`` < ``APPROVER`` < ``ADMIN``;
* WebSocket / EventSource transports use short-lived, session-scoped tokens
  rather than the long-lived access token;
* password verification supports bcrypt/passlib hashes when those packages are
  installed and a stdlib PBKDF2-SHA256 implementation otherwise, so the dev seed
  accounts work in a bare environment.
"""

from __future__ import annotations

import base64
import hashlib
import hmac
import os
import uuid
from dataclasses import dataclass, field
from typing import Any, Awaitable, Callable, Mapping

import jwt
from fastapi import Depends, Request
from fastapi.security import HTTPAuthorizationCredentials, HTTPBearer

from ._compat import (
    call_first_method,
    demo_mode,
    get_settings,
    maybe_await,
    now_utc,
    role_level,
    role_value,
    seed_demo_users,
    setting,
    to_dict,
)
from .errors import Forbidden, Unauthorized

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
        "password_hash": hash_password(DEV_PASSWORD),
    }


# ---------------------------------------------------------------------------
# Password hashing: PBKDF2-SHA256 (stdlib) with bcrypt/passlib interop
# ---------------------------------------------------------------------------

_SCHEME = "pbkdf2_sha256"
_ITERATIONS = 260_000


def hash_password(password: str, *, iterations: int = _ITERATIONS) -> str:
    """Hash a password with stdlib PBKDF2-SHA256 (``scheme$iters$salt$hash``)."""

    if not isinstance(password, str) or not password:
        raise ValueError("password must be a non-empty string")
    salt = os.urandom(16)
    digest = hashlib.pbkdf2_hmac("sha256", password.encode("utf-8"), salt, iterations)
    return "$".join(
        (
            _SCHEME,
            str(iterations),
            base64.b64encode(salt).decode("ascii"),
            base64.b64encode(digest).decode("ascii"),
        )
    )


def _b64decode(value: str) -> bytes:
    padding = "=" * (-len(value) % 4)
    return base64.b64decode(value + padding)


def _ab64_decode(value: str) -> bytes:
    """Decode passlib's ``ab64`` alphabet (``.`` replaces ``+``)."""

    return _b64decode(value.replace(".", "+"))


def _verify_pbkdf2(password: str, stored: str) -> bool | None:
    """Verify our format or passlib's ``$pbkdf2-sha256$``; ``None`` if unknown."""

    if stored.startswith(_SCHEME + "$"):
        try:
            _, iterations, salt_b64, hash_b64 = stored.split("$", 3)
            expected = _b64decode(hash_b64)
            actual = hashlib.pbkdf2_hmac(
                "sha256", password.encode("utf-8"), _b64decode(salt_b64), int(iterations)
            )
            return hmac.compare_digest(actual, expected)
        except Exception:
            return False
    if stored.startswith("$pbkdf2-sha256$"):
        try:
            _, _name, rounds, salt_ab64, checksum_ab64 = stored.split("$", 4)
            expected = _ab64_decode(checksum_ab64)
            actual = hashlib.pbkdf2_hmac(
                "sha256", password.encode("utf-8"), _ab64_decode(salt_ab64), int(rounds)
            )
            return hmac.compare_digest(actual, expected)
        except Exception:
            return False
    return None


def _verify_with_passlib(password: str, stored: str) -> bool | None:
    try:  # optional dependency; never required
        import passlib.exc  # noqa: F401
        from passlib.context import CryptContext
    except Exception:
        return None
    try:
        context = CryptContext(
            schemes=["bcrypt", "pbkdf2_sha256", "pbkdf2_sha512", "argon2"],
            deprecated="auto",
        )
        return bool(context.verify(password, stored))
    except Exception:
        return False


def verify_password(password: str, stored: str | None) -> bool:
    """Constant-time password verification across supported hash formats."""

    if not password or not stored or not isinstance(stored, str):
        return False
    result = _verify_pbkdf2(password, stored)
    if result is not None:
        return result
    if stored.startswith(("$2a$", "$2b$", "$2y$", "$argon2", "$pbkdf2-")):
        passlib_result = _verify_with_passlib(password, stored)
        if passlib_result is not None:
            return passlib_result
    return False


# ---------------------------------------------------------------------------
# Tokens
# ---------------------------------------------------------------------------

_ACCESS = "access"
_REFRESH = "refresh"
_WS = "ws"


def _secret(settings: Any) -> tuple[str, str]:
    secret = setting(
        settings,
        "jwt_secret",
        "jwt_secret_key",
        "secret_key",
        default="dev-insecure-jwt-secret-change-me",
    )
    algorithm = str(setting(settings, "jwt_algorithm", default="HS256") or "HS256").upper()
    if algorithm != "HS256":  # HS256-only contract (LLD §8); ignore stray config
        algorithm = "HS256"
    return str(secret), algorithm


def _encode(claims: dict[str, Any], *, settings: Any | None, ttl_seconds: int) -> str:
    secret, algorithm = _secret(settings or get_settings())
    issued = now_utc()
    payload = {
        **claims,
        "jti": uuid.uuid4().hex,
        "iat": int(issued.timestamp()),
        "nbf": int(issued.timestamp()),
        "exp": int((issued.timestamp() + ttl_seconds)),
        "iss": "early-signal",
    }
    return jwt.encode(payload, secret, algorithm=algorithm)


def _minutes(settings: Any, name: str, default: int) -> int:
    raw = setting(settings, name, default=default)
    try:
        return int(raw)
    except (TypeError, ValueError):
        return default


def create_access_token(
    subject: str,
    email: str,
    role: Any,
    *,
    settings: Any | None = None,
    expires_minutes: int | None = None,
) -> str:
    resolved = settings or get_settings()
    minutes = expires_minutes if expires_minutes is not None else _minutes(resolved, "jwt_expire_minutes", 60)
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
    settings: Any | None = None,
    expires_minutes: int | None = None,
) -> str:
    resolved = settings or get_settings()
    if expires_minutes is not None:
        minutes = expires_minutes
    else:
        days = setting(resolved, "jwt_refresh_expire_days", default=None)
        if days is not None:
            try:
                minutes = int(days) * 60 * 24
            except (TypeError, ValueError):
                minutes = 60 * 24 * 7
        else:
            minutes = _minutes(resolved, "jwt_refresh_expire_minutes", 60 * 24 * 7)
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
    settings: Any | None = None,
    ttl_seconds: int | None = None,
) -> str:
    """Mint a short-lived, session-scoped token for the voice WebSocket."""

    resolved = settings or get_settings()
    if ttl_seconds is not None:
        ttl = ttl_seconds
    else:
        ttl = _minutes(
            resolved,
            "ws_token_expire_seconds",
            _minutes(resolved, "ws_token_ttl_seconds", 300),
        )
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
    settings: Any | None = None,
    expected_type: str | None = None,
    session_id: str | None = None,
) -> dict[str, Any]:
    """Verify a token and return its claims, raising :class:`Unauthorized`."""

    if not token or not isinstance(token, str):
        raise Unauthorized("Missing bearer token")
    secret, algorithm = _secret(settings or get_settings())
    try:
        claims = jwt.decode(
            token,
            secret,
            algorithms=[algorithm],
            options={"require": ["exp", "sub"]},
        )
    except jwt.ExpiredSignatureError as exc:
        raise Unauthorized("Token expired", code="token_expired") from exc
    except jwt.InvalidTokenError as exc:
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
# Login / refresh
# ---------------------------------------------------------------------------


async def _lookup_user(users_repo: Any, email: str) -> dict[str, Any] | None:
    if users_repo is None:
        return None

    found, result = call_first_method(
        users_repo,
        ("get_by_email", "find_by_email", "get_user_by_email", "lookup_by_email"),
        email=email,
    )
    if not found:
        found, result = call_first_method(
            users_repo,
            ("get_by_email", "find_by_email", "get_user_by_email", "lookup_by_email"),
            email,
        )
    if not found:
        return None
    user = await maybe_await(result)
    return to_dict(user) or None


async def authenticate(
    email: str,
    password: str,
    *,
    users_repo: Any | None = None,
    settings: Any | None = None,
) -> dict[str, Any]:
    """Authenticate a user, tolerating an unavailable/mocked users repository.

    The dev seed accounts remain usable only while ``DEMO_MODE`` is enabled.
    """

    resolved = settings or get_settings()
    normalised = (email or "").strip().lower()
    if not normalised or not password:
        raise Unauthorized("Invalid email or password")

    user: dict[str, Any] | None = None
    try:
        user = await _repo_authenticate(users_repo, normalised, password)
    except Exception:  # repo unavailable / mocked: fall through to dev seeds
        user = None

    if user:
        if not bool(user.get("is_active", True)):
            raise Forbidden("Account is disabled", code="account_disabled")
        user.setdefault("email", normalised)
        user.setdefault("role", "ANALYST")
        return user

    # Documented dev accounts (scripts/migrate.py seeds). Never available in
    # production: SEED_DEMO_USERS/DEMO_MODE are both forced false there.
    if demo_mode(resolved) or seed_demo_users(resolved):
        seed = dev_seed_user(normalised)
        if seed is not None and hmac.compare_digest(password, DEV_PASSWORD):
            return seed

    raise Unauthorized("Invalid email or password")


async def _repo_authenticate(users_repo: Any | None, email: str, password: str) -> dict[str, Any] | None:
    """Verify credentials through the storage tier (sha/bcrypt/passlib)."""

    if users_repo is None:
        return None

    verifier = getattr(users_repo, "authenticate", None)
    if callable(verifier):
        try:
            result = verifier(email=email, password=password)
        except TypeError:
            result = verifier(email, password)
        user = to_dict(await maybe_await(result))
        return user or None

    user = await _lookup_user(users_repo, email)
    if not user:
        return None
    stored = user.get("password_hash") or user.get("hashed_password") or user.get("password")
    return user if verify_password(password, stored) else None


# ---------------------------------------------------------------------------
# FastAPI dependencies
# ---------------------------------------------------------------------------

bearer_scheme = HTTPBearer(auto_error=False, scheme_name="BearerJWT")


def settings_from_app(request: Any) -> Any:
    return getattr(request.app.state, "settings", None) or get_settings()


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
    claims = decode_token(raw, settings=settings_from_app(request), expected_type=_ACCESS)
    return principal_from_claims(claims)


def require_role(minimum: Any) -> Callable[..., Awaitable[Principal]]:
    """Build a dependency enforcing the RBAC hierarchy (ANALYST<APPROVER<ADMIN).

    Accepts a ``src.domain.enums.Role`` member or a plain string so the API does
    not depend on the enum class being importable yet.
    """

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
