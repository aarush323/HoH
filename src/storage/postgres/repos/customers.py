"""Customers repo: profile upserts, compliance flags, paginated watchlist (LLD §4.1)."""

from __future__ import annotations

from datetime import date
from typing import Any

from sqlalchemy import func, select, text, true
from sqlalchemy.dialects.postgresql import insert as pg_insert
from sqlalchemy.ext.asyncio import AsyncSession

from src.storage.postgres.tables import customers, model_predictions as model_predictions_tbl

# Columns a TelemetryRecord46 can populate on the profile snapshot.
PROFILE_COLUMNS = (
    "full_name",
    "phone_e164",
    "email",
    "age",
    "customer_segment",
    "geography_zone",
    "product_type",
    "account_vintage_months",
    "monthly_income_inr",
    "emi_amount_inr",
    "loan_amount_inr",
    "emi_to_income_ratio",
)

COMPLIANCE_FLAG_COLUMNS = (
    "fraud_flag",
    "legal_npa_flag",
    "existing_restructuring",
    "kyc_lapsed",
)

_RISK_COLUMNS = ("latest_week", "latest_risk_score", "latest_risk_tier", "latest_shock_type")

# Whitelist of sortable watchlist columns -> SQL expressions.
_SORTABLE = {
    "customer_id": customers.c.customer_id,
    "full_name": customers.c.full_name,
    "risk_score": customers.c.latest_risk_score,
    "risk_tier": customers.c.latest_risk_tier,
    "latest_week": customers.c.latest_week,
    "monthly_income_inr": customers.c.monthly_income_inr,
    "emi_amount_inr": customers.c.emi_amount_inr,
    "geography_zone": customers.c.geography_zone,
    "updated_at": customers.c.updated_at,
}


async def upsert_from_telemetry(
    session: AsyncSession,
    customer_id: str,
    profile: dict | None = None,
    risk: dict | None = None,
    commit: bool = True,
) -> Any:
    """Upsert a customer profile row from telemetry + denormalized latest risk.

    The denormalized risk columns are only advanced when the incoming
    ``observation_week`` is >= the stored ``latest_week`` (guards out-of-order
    Kafka partitions from overwriting newer snapshots with stale scores).
    """
    profile = profile or {}
    risk = risk or {}

    values: dict[str, Any] = {"customer_id": str(customer_id)}
    for col in PROFILE_COLUMNS:
        if profile.get(col) is not None:
            values[col] = profile[col]
    for col in COMPLIANCE_FLAG_COLUMNS:
        if col in profile and profile[col] is not None:
            values[col] = bool(profile[col])

    week = risk.get("observation_week") or risk.get("latest_week")
    latest_set: dict[str, Any] = {}
    if week is not None:
        latest_set["latest_week"] = week if isinstance(week, date) else date.fromisoformat(str(week)[:10])
    for src, col in (
        ("risk_score", "latest_risk_score"),
        ("risk_tier", "latest_risk_tier"),
        ("shock_type", "latest_shock_type"),
    ):
        if risk.get(src) is not None:
            latest_set[col] = risk[src]
    values.update(latest_set)

    guard_where = (
        text("customers.latest_week IS NULL OR EXCLUDED.latest_week >= customers.latest_week")
        if latest_set
        else None
    )
    stmt = pg_insert(customers).values(**values)
    on_conflict = stmt.on_conflict_do_update(
        index_elements=[customers.c.customer_id],
        # Profile fields refresh unconditionally; risk fields only move forward.
        set_={
            **{k: v for k, v in values.items() if k in PROFILE_COLUMNS or k in COMPLIANCE_FLAG_COLUMNS},
            "updated_at": func.now(),
            **{col: stmt.excluded[col] for col in latest_set},
        },
        # Guard: never regress the denormalized risk snapshot to an older week.
        where=guard_where,
    )
    row = (await session.execute(on_conflict.returning(customers))).mappings().first()
    if row is None:
        # Forward-only guard blocked the update (stale telemetry week) —
        # return the newer existing profile untouched.
        row = await get(session, customer_id)
    if commit:
        await session.commit()
    return row


async def update_compliance_flags(
    session: AsyncSession,
    customer_id: str,
    fraud_flag: bool | None = None,
    legal_npa_flag: bool | None = None,
    existing_restructuring: bool | None = None,
    kyc_lapsed: bool | None = None,
    commit: bool = True,
) -> Any:
    """Update real compliance hard-stop flags (used by PolicyEngine reads)."""
    changes = {}
    if fraud_flag is not None:
        changes["fraud_flag"] = bool(fraud_flag)
    if legal_npa_flag is not None:
        changes["legal_npa_flag"] = bool(legal_npa_flag)
    if existing_restructuring is not None:
        changes["existing_restructuring"] = bool(existing_restructuring)
    if kyc_lapsed is not None:
        changes["kyc_lapsed"] = bool(kyc_lapsed)
    if not changes:
        return await get(session, customer_id)
    changes["updated_at"] = func.now()
    stmt = (
        customers.update()
        .where(customers.c.customer_id == str(customer_id))
        .values(**changes)
        .returning(customers)
    )
    row = (await session.execute(stmt)).mappings().first()
    if commit:
        await session.commit()
    return row


async def get(session: AsyncSession, customer_id: str) -> Any:
    stmt = select(customers).where(customers.c.customer_id == str(customer_id))
    return (await session.execute(stmt)).mappings().first()


async def get_compliance_flags(session: AsyncSession, customer_id: str) -> dict:
    """The 4 hard-stop booleans only (PolicyEngine input contract)."""
    stmt = select(
        customers.c.fraud_flag,
        customers.c.legal_npa_flag,
        customers.c.existing_restructuring,
        customers.c.kyc_lapsed,
    ).where(customers.c.customer_id == str(customer_id))
    row = (await session.execute(stmt)).first()
    if row is None:
        return {
            "fraud_flag": False,
            "legal_npa_flag": False,
            "existing_restructuring": False,
            "kyc_lapsed": False,
        }
    return {
        "fraud_flag": bool(row[0]),
        "legal_npa_flag": bool(row[1]),
        "existing_restructuring": bool(row[2]),
        "kyc_lapsed": bool(row[3]),
    }


async def list_watchlist(
    session: AsyncSession,
    *,
    tier: str | None = None,
    shock_type: str | None = None,
    geography: str | None = None,
    q: str | None = None,
    order_by: str = "risk_score",
    direction: str = "desc",
    limit: int = 50,
    offset: int = 0,
) -> dict:
    """Server-paginated, sortable, filterable watchlist with week-over-week delta.

    Returns ``{"items": [...], "total": int}``. Each item includes
    ``prev_risk_score`` and ``risk_delta_pp`` (latest minus previous week, in
    probability points) computed from real model_predictions history.
    """
    sort_col = _SORTABLE.get(order_by, customers.c.latest_risk_score)
    sort_expr = sort_col.desc() if str(direction).lower() == "desc" else sort_col.asc()
    # Stable tiebreaker so pagination never shuffles equal keys.
    tiebreak = customers.c.customer_id.asc()

    # Previous week's score via a single LEFT JOIN LATERAL instead of a
    # correlated scalar subquery that Postgres would re-execute per output row.
    prev_score = (
        select(model_predictions_tbl.c.risk_score.label("prev_risk_score"))
        .where(model_predictions_tbl.c.customer_id == customers.c.customer_id)
        .where(model_predictions_tbl.c.observation_week < customers.c.latest_week)
        .order_by(
            model_predictions_tbl.c.observation_week.desc(),
            model_predictions_tbl.c.predicted_at.desc(),
        )
        .limit(1)
        .correlate(customers)
        .lateral()
    )

    base = select(customers, prev_score.c.prev_risk_score).select_from(
        customers.outerjoin(prev_score, true())
    )
    count_base = select(func.count()).select_from(customers)

    conditions = []
    if tier:
        conditions.append(customers.c.latest_risk_tier == tier)
    if shock_type:
        conditions.append(customers.c.latest_shock_type == shock_type)
    if geography:
        conditions.append(customers.c.geography_zone == geography)
    if q:
        like = f"%{q.strip()}%"
        conditions.append(
            customers.c.customer_id.ilike(like)
            | customers.c.full_name.ilike(like)
            | customers.c.email.ilike(like)
        )
    if conditions:
        base = base.where(*conditions)
        count_base = count_base.where(*conditions)

    rows = (await session.execute(
        base.order_by(sort_expr, tiebreak).limit(int(limit)).offset(int(offset))
    )).mappings().all()
    # The window function (count(*) OVER ()) forced Postgres to materialise the
    # whole filtered set just to read one page. A plain count + a LIMIT-ed page
    # is cheaper and lets the planner use an index-only scan; the API needs an
    # exact ``total`` (the Watchlist paginates on it) so we always issue it.
    total = (await session.execute(count_base)).scalar_one()

    items = []
    for row in rows:
        item = dict(row)
        latest = item.get("latest_risk_score")
        prev = item.get("prev_risk_score")
        item["risk_delta_pp"] = (
            round(float(latest) - float(prev), 6)
            if latest is not None and prev is not None
            else None
        )
        items.append(item)

    return {"items": items, "total": int(total)}


async def distinct_geographies(session: AsyncSession) -> list[str]:
    stmt = select(customers.c.geography_zone).distinct().order_by(customers.c.geography_zone)
    return [r[0] for r in (await session.execute(stmt)) if r[0] is not None]
