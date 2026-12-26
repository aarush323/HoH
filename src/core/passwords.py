"""Canonical password hashing and verification for every Early Signal tier.

New passwords use stdlib PBKDF2-SHA256 (``pbkdf2_sha256$iters$salt$hash``).
Verification remains compatible with existing bcrypt, passlib and argon2 hashes
so stored credentials keep working without a forced reset.
"""

from __future__ import annotations

import base64
import hashlib
import hmac
import os
from functools import lru_cache
from typing import Any

__all__ = ["hash_password", "verify_password"]

_SCHEME = "pbkdf2_sha256"
_ITERATIONS = 260_000


def hash_password(password: str, *, iterations: int = _ITERATIONS) -> str:
    """Hash a non-empty password with PBKDF2-SHA256."""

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


def _verify_bcrypt(password: str, stored: str) -> bool | None:
    try:
        import bcrypt
    except ImportError:
        return None
    try:
        return bool(
            bcrypt.checkpw(password.encode("utf-8"), stored.encode("utf-8"))
        )
    except Exception:
        return False


@lru_cache(maxsize=1)
def _passlib_context() -> Any:
    try:
        from passlib.context import CryptContext
    except Exception:
        return None
    return CryptContext(
        schemes=["bcrypt", "pbkdf2_sha256", "pbkdf2_sha512", "argon2"],
        deprecated="auto",
    )


def _verify_with_passlib(password: str, stored: str) -> bool | None:
    context = _passlib_context()
    if context is None:
        return None
    try:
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
    if stored.startswith(("$2a$", "$2b$", "$2y$")):
        bcrypt_result = _verify_bcrypt(password, stored)
        if bcrypt_result is not None:
            return bcrypt_result
        passlib_result = _verify_with_passlib(password, stored)
        return bool(passlib_result)
    if stored.startswith(("$argon2", "$pbkdf2-")):
        passlib_result = _verify_with_passlib(password, stored)
        if passlib_result is not None:
            return passlib_result
    return False
