"""Dashboard repo — 100% real SQL KPIs, shock breakdown, trends (LLD §4, §8).

Zero hardcoded constants: every number is derived from the customers /
model_predictions / interventions / voice_sessions tables. Empty portfolios
honestly return zeros/empty lists.
"""

from __future__ import annotations

from sqlalchemy import text
from sqlalchemy.ext.asyncio import AsyncSession


async def portfolio_stats(session: AsyncSession) -> dict:
    """Watchlist top-strip KPIs: monitored counts, INR exposure, queue + rates."""
    rows = (await session.execute(text("""
        WITH tiers AS (
            SELECT
                count(*)                                        AS total_monitored,
                count(*) FILTER (WHERE latest_risk_tier = 'High')   AS high_count,
                count(*) FILTER (WHERE latest_risk_tier = 'Medium') AS medium_count,
                count(*) FILTER (WHERE latest_risk_tier = 'Low')    AS low_count,
                coalesce(sum(emi_amount_inr) FILTER (
                    WHERE latest_risk_tier IN ('High', 'Medium')), 0) AS exposure_inr_high_medium,
                coalesce(sum(monthly_income_inr) FILTER (
                    WHERE latest_risk_tier IN ('High', 'Medium')), 0) AS income_inr_high_medium
            FROM customers
        ),
        iv AS (
            SELECT
                count(*) FILTER (WHERE status = 'PENDING_APPROVAL') AS pending_approvals,
                count(*) FILTER (WHERE status = 'EXECUTED')         AS executed,
                count(*) FILTER (WHERE status = 'FAILED')           AS failed,
                count(*) FILTER (WHERE status = 'REJECTED')         AS rejected,
                count(*) FILTER (WHERE status = 'HARD_STOPPED')     AS hard_stopped,
                count(*) FILTER (WHERE status = 'IN_PROGRESS')      AS in_progress,
                count(*) FILTER (WHERE status = 'APPROVED')         AS approved,
                count(*)                                            AS total_cases
            FROM interventions
        )
        SELECT
            t.total_monitored,
            t.high_count,
            t.medium_count,
            t.low_count,
            t.exposure_inr_high_medium,
            t.income_inr_high_medium,
            iv.pending_approvals,
            iv.executed,
            iv.failed,
            iv.rejected,
            iv.hard_stopped,
            iv.in_progress,
            iv.approved,
            iv.total_cases,
            -- Resolution rate: fully-terminal successful outcomes over all terminal cases
            CASE WHEN (iv.executed + iv.failed + iv.rejected + iv.hard_stopped) > 0
                 THEN iv.executed::double precision
                      / (iv.executed + iv.failed + iv.rejected + iv.hard_stopped)
                 ELSE 0.0 END AS resolution_rate,
            -- Acceptance rate: dispatches that actually succeeded over all attempts
            CASE WHEN (iv.executed + iv.failed) > 0
                 THEN iv.executed::double precision / (iv.executed + iv.failed)
                 ELSE 0.0 END AS acceptance_rate
        FROM tiers t, iv iv
    """))).mappings().one()
    return dict(rows)


async def tier_counts(session: AsyncSession) -> list[dict]:
    rows = (await session.execute(text("""
        SELECT latest_risk_tier AS tier, count(*) AS count
        FROM customers
        WHERE latest_risk_tier IS NOT NULL
        GROUP BY latest_risk_tier
        ORDER BY count(*) DESC
    """))).all()
    return [{"tier": r[0], "count": int(r[1])} for r in rows]


async def channel_mix(session: AsyncSession) -> list[dict]:
    rows = (await session.execute(text("""
        SELECT channel, count(*) AS count
        FROM interventions
        WHERE channel IS NOT NULL
        GROUP BY channel
        ORDER BY count(*) DESC
    """))).all()
    return [{"channel": r[0], "count": int(r[1])} for r in rows]


async def shock_breakdown(session: AsyncSession) -> list[dict]:
    """Real geography_zone x shock_type matrix from customers' latest snapshot.

    Only counts customers whose latest scored week actually carried an
    external shock (latest_shock_type IS NOT NULL).
    """
    rows = (await session.execute(text("""
        SELECT geography_zone, latest_shock_type AS shock_type, count(*) AS count
        FROM customers
        WHERE latest_shock_type IS NOT NULL AND geography_zone IS NOT NULL
        GROUP BY geography_zone, latest_shock_type
        ORDER BY geography_zone, latest_shock_type
    """))).all()
    return [
        {"geography_zone": r[0], "shock_type": r[1], "count": int(r[2])}
        for r in rows
    ]


async def risk_trend(session: AsyncSession, weeks: int = 12) -> list[dict]:
    """Avg calibrated risk score by observation_week (real prediction history)."""
    rows = (await session.execute(text("""
        SELECT observation_week,
               model_version,
               round(avg(risk_score)::numeric, 6)::double precision AS avg_risk_score,
               count(*) FILTER (WHERE risk_tier = 'High')   AS high,
               count(*) FILTER (WHERE risk_tier = 'Medium') AS medium,
               count(*) FILTER (WHERE risk_tier = 'Low')    AS low,
               count(*)                                     AS scored
        FROM model_predictions
        GROUP BY observation_week, model_version
        ORDER BY observation_week DESC
        LIMIT :weeks
    """), {"weeks": int(weeks)})).mappings().all()
    # Chronological ASC for charting.
    return [dict(r) for r in reversed(list(rows))]


async def voice_outcomes(session: AsyncSession) -> dict:
    """Voice program KPIs: acceptance / escalation / latency from real calls."""
    row = (await session.execute(text("""
        SELECT
            count(*)                                                        AS total_calls,
            count(*) FILTER (WHERE status = 'COMPLETED')                    AS completed,
            count(*) FILTER (WHERE status = 'FAILED')                       AS failed,
            count(*) FILTER (WHERE escalate = TRUE)                         AS escalated,
            count(*) FILTER (WHERE outcome ILIKE 'accepted%')               AS accepted,
            round(avg(duration_sec)::numeric, 3)::double precision          AS avg_duration_sec,
            round(avg(turns_taken)::numeric, 3)::double precision           AS avg_turns,
            round(avg(avg_asr_ms)::numeric, 1)::double precision            AS avg_asr_ms,
            round(avg(avg_llm_ms)::numeric, 1)::double precision            AS avg_llm_ms,
            round(avg(avg_tts_ms)::numeric, 1)::double precision            AS avg_tts_ms
        FROM voice_sessions
    """))).mappings().one()
    return dict(row)


async def intervention_outcomes(session: AsyncSession) -> list[dict]:
    """Outcome counts by method x status — feeds resolution-rate cards."""
    rows = (await session.execute(text("""
        SELECT recommended_method, status, count(*) AS count
        FROM interventions
        GROUP BY recommended_method, status
        ORDER BY recommended_method, status
    """))).all()
    return [
        {"method": r[0], "status": r[1], "count": int(r[2])}
        for r in rows
    ]


async def full_snapshot(session: AsyncSession) -> dict:
    """Everything the Watchlist / LiveOps dashboards need in one call."""
    return {
        "stats": dict(await portfolio_stats(session)),
        "tier_counts": await tier_counts(session),
        "channel_mix": await channel_mix(session),
        "shock_breakdown": await shock_breakdown(session),
        "risk_trend": await risk_trend(session),
        "voice_outcomes": dict(await voice_outcomes(session)),
        "intervention_outcomes": await intervention_outcomes(session),
    }
