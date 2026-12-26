"""RBAC users + password hashing (bcrypt via passlib). LLD §4.1."""

from __future__ import annotations

import uuid
from typing import Any

from sqlalchemy import select, update
from sqlalchemy.ext.asyncio import AsyncSession

try:  # bcrypt direct (passlib 1.9 is incompatible with bcrypt >= 4.1)
    import bcrypt as _bcrypt

    def hash_password(password: str) -> str:
        return _bcrypt.hashpw(password.encode("utf-8"), _bcrypt.gensalt()).decode("utf-8")

    def verify_password(password: str, password_hash: str) -> bool:
        try:
            return _bcrypt.checkpw(password.encode("utf-8"), password_hash.encode("utf-8"))
        except Exception:  # noqa: BLE001 - malformed hash must not 500
            return False

except ImportError:  # pragma: no cover - fallback when bcrypt is unavailable
    from passlib.context import CryptContext

    _pwd = CryptContext(schemes=["bcrypt"], deprecated="auto")

    def hash_password(password: str) -> str:
        return _pwd.hash(password)

    def verify_password(password: str, password_hash: str) -> bool:
        try:
            return _pwd.verify(password, password_hash)
        except Exception:  # noqa: BLE001 - malformed hash must not 500
            return False


async def create_user(
    session: AsyncSession,
    email: str,
    password: str,
    role: str,
    full_name: str | None = None,
    user_id: uuid.UUID | None = None,
    commit: bool = True,
) -> Any:
    """Insert a user (commit=True flushes immediately; pass False to batch)."""
    from src.storage.postgres.tables import users as users_table

    stmt = (
        users_table.insert()
        .values(
            id=user_id or uuid.uuid4(),
            email=email.strip().lower(),
            password_hash=hash_password(password),
            full_name=full_name,
            role=role,
            is_active=True,
        )
        .returning(users_table)
    )
    row = (await session.execute(stmt)).mappings().one()
    if commit:
        await session.commit()
    return row


async def get_by_email(session: AsyncSession, email: str) -> Any:
    from src.storage.postgres.tables import users as users_table

    stmt = select(users_table).where(users_table.c.email == email.strip().lower())
    return (await session.execute(stmt)).mappings().first()


async def get_by_id(session: AsyncSession, user_id: uuid.UUID) -> Any:
    from src.storage.postgres.tables import users as users_table

    stmt = select(users_table).where(users_table.c.id == user_id)
    return (await session.execute(stmt)).mappings().first()


async def list_users(session: AsyncSession, limit: int = 100, offset: int = 0) -> list[Any]:
    from src.storage.postgres.tables import users as users_table

    stmt = (
        select(users_table)
        .order_by(users_table.c.created_at.asc())
        .limit(limit)
        .offset(offset)
    )
    return list((await session.execute(stmt)).mappings().all())


async def update_user(session: AsyncSession, user_id: uuid.UUID, changes: dict,
                      commit: bool = True) -> Any:
    from src.storage.postgres.tables import users as users_table

    allowed = {"full_name", "role", "is_active"}
    values = {k: v for k, v in changes.items() if k in allowed}
    if "password" in changes:
        values["password_hash"] = hash_password(changes["password"])
    if not values:
        return await get_by_id(session, user_id)
    stmt = (
        update(users_table)
        .where(users_table.c.id == user_id)
        .values(**values)
        .returning(users_table)
    )
    row = (await session.execute(stmt)).mappings().first()
    if commit:
        await session.commit()
    return row


async def deactivate_user(session: AsyncSession, user_id: uuid.UUID) -> Any:
    return await update_user(session, user_id, {"is_active": False})


async def authenticate(session: AsyncSession, email: str, password: str) -> Any | None:
    """Return the user row iff credentials are valid AND account is active."""
    user = await get_by_email(session, email)
    if user is None or not user["is_active"]:
        return None
    if not verify_password(password, user["password_hash"]):
        return None
    return user
