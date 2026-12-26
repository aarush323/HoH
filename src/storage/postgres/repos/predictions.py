"""Model predictions repo: idempotent upsert + latest/history reads (LLD §4.1)."""

from __future__ import annotations

from datetime import date
from typing import Any

from sqlalchemy import func, select
from sqlalchemy.dialects.postgresql import insert as pg_insert
from sqlalchemy.ext.asyncio import AsyncSession

from src.storage.postgres.tables import customers, model_predictions

_UPSERT_COLUMNS = (
    "week_idx",
    "risk_score",
    "risk_tier",
    "lgb_prob",
    "gru_prob",
    "meta_raw_prob",
    "fired_rules",
    "top_factors",
    "attention_weights",
    "predicted_at",
)


async def upsert_prediction(
    session: AsyncSession,
    customer_id: str,
    observation_week: date,
    model_version: str,
    risk_score: float,
    risk_tier: str,
    *,
    week_idx: int | None = None,
    lgb_prob: float | None = None,
    gru_prob: float | None = None,
    meta_raw_prob: float | None = None,
    fired_rules: dict | list | None = None,
    top_factors: dict | list | None = None,
    attention_weights: Any = None,
    commit: bool = True,
) -> Any:
    """Idempotent upsert on (customer_id, observation_week, model_version)."""
    week = observation_week if isinstance(observation_week, date) else date.fromisoformat(str(observation_week)[:10])
    values = {
        "customer_id": str(customer_id),
        "observation_week": week,
        "model_version": str(model_version),
        "risk_score": float(risk_score),
        "risk_tier": str(risk_tier),
        "week_idx": week_idx,
        "lgb_prob": lgb_prob,
        "gru_prob": gru_prob,
        "meta_raw_prob": meta_raw_prob,
        "fired_rules": fired_rules,
        "top_factors": top_factors,
        "attention_weights": attention_weights,
        "predicted_at": func.now(),
    }
    stmt = pg_insert(model_predictions).values(**values)
    stmt = stmt.on_conflict_do_update(
        index_elements=[
            model_predictions.c.customer_id,
            model_predictions.c.observation_week,
            model_predictions.c.model_version,
        ],
        set_={col: stmt.excluded[col] for col in _UPSERT_COLUMNS},
    )
    row = (await session.execute(stmt.returning(model_predictions))).mappings().one()
    if commit:
        await session.commit()
    return row


async def latest(session: AsyncSession, customer_id: str, model_version: str | None = None) -> Any:
    """Newest prediction for a customer (optionally pinned to one model version)."""
    stmt = select(model_predictions).where(model_predictions.c.customer_id == str(customer_id))
    if model_version:
        stmt = stmt.where(model_predictions.c.model_version == str(model_version))
    stmt = stmt.order_by(
        model_predictions.c.observation_week.desc(),
        model_predictions.c.predicted_at.desc(),
    ).limit(1)
    return (await session.execute(stmt)).mappings().first()


async def history(
    session: AsyncSession,
    customer_id: str,
    limit: int = 12,
    model_version: str | None = None,
) -> list[Any]:
    """Chronological (ASC) weekly prediction trajectory for Customer 360 charts."""
    stmt = select(model_predictions).where(model_predictions.c.customer_id == str(customer_id))
    if model_version:
        stmt = stmt.where(model_predictions.c.model_version == str(model_version))
    rows = (await session.execute(
        stmt.order_by(
            model_predictions.c.observation_week.desc(),
            model_predictions.c.predicted_at.desc(),
        ).limit(int(limit))
    )).mappings().all()
    # Reverse DESC result into chronological ASC.
    return list(reversed(list(rows)))
