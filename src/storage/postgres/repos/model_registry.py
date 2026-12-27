"""Model registry repo: transactional promotion + production lookup (MLOps).

The DB enforces a single `status='production'` row via a partial unique index;
this module additionally takes a transaction-scoped advisory lock so concurrent
promotions serialise instead of racing to violate the index.
"""

from __future__ import annotations

from typing import Any

from sqlalchemy import func, select, text, update
from sqlalchemy.dialects.postgresql import insert as pg_insert
from sqlalchemy.ext.asyncio import AsyncSession

from src.storage.postgres.tables import model_registry

_PROMOTION_LOCK_KEY = 0x6D6F64656C  # "model"


async def promote_model(
    session: AsyncSession,
    *,
    model_version: str,
    artifact_digest: str,
    metrics: dict[str, Any] | None = None,
    promoted_by: str | None = None,
    notes: str | None = None,
    commit: bool = True,
) -> dict[str, Any]:
    """Archive the incumbent and make (version, digest) the production model."""
    await session.execute(
        text("SELECT pg_advisory_xact_lock(:key)"), {"key": _PROMOTION_LOCK_KEY}
    )
    await session.execute(
        update(model_registry)
        .where(model_registry.c.status == "production")
        .values(status="archived")
    )
    stmt = (
        pg_insert(model_registry)
        .values(
            model_version=str(model_version)[:64],
            artifact_digest=str(artifact_digest)[:64],
            status="production",
            metrics=metrics or {},
            promoted_by=promoted_by,
            promoted_at=func.now(),
            notes=notes,
            created_at=func.now(),
        )
        .on_conflict_do_update(
            constraint="uq_model_registry_version_digest",
            set_={
                "status": "production",
                "metrics": metrics or {},
                "promoted_by": promoted_by,
                "promoted_at": func.now(),
                "notes": notes,
            },
        )
        .returning(*model_registry.c)
    )
    row = (await session.execute(stmt)).mappings().first()
    if commit:
        await session.commit()
    return dict(row) if row else {}


async def get_production(session: AsyncSession) -> dict[str, Any] | None:
    result = await session.execute(
        select(model_registry)
        .where(model_registry.c.status == "production")
        .order_by(model_registry.c.promoted_at.desc())
        .limit(1)
    )
    row = result.mappings().first()
    return dict(row) if row else None


async def list_models(
    session: AsyncSession, *, limit: int = 50
) -> list[dict[str, Any]]:
    result = await session.execute(
        select(model_registry)
        .order_by(model_registry.c.created_at.desc())
        .limit(max(1, min(int(limit), 500)))
    )
    return [dict(row) for row in result.mappings().all()]
