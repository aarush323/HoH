"""Dashboard repo — 100% real SQL KPIs, shock breakdown, trends (LLD §4, §8).

Zero hardcoded constants: every number is derived from the customers /
model_predictions / interventions / voice_sessions tables. Empty portfolios
honestly return zeros/empty lists.
"""

from __future__ import annotations

import asyncio
import json
from datetime import date
from decimal import Decimal
from typing import Any

from sqlalchemy import text
from sqlalchemy.ext.asyncio import AsyncSession

from src.core.config import get_settings

_PORTFOLIO_STATS_SQL = """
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
"""

_TIER_COUNTS_SQL = """
    SELECT latest_risk_tier AS tier, count(*) AS count
    FROM customers
    WHERE latest_risk_tier IS NOT NULL
    GROUP BY latest_risk_tier
    ORDER BY count(*) DESC
"""

_CHANNEL_MIX_SQL = """
    SELECT channel, count(*) AS count
    FROM interventions
    WHERE channel IS NOT NULL
    GROUP BY channel
    ORDER BY count(*) DESC
"""

_SHOCK_BREAKDOWN_SQL = """
    SELECT geography_zone, latest_shock_type AS shock_type, count(*) AS count
    FROM customers
    WHERE latest_shock_type IS NOT NULL AND geography_zone IS NOT NULL
    GROUP BY geography_zone, latest_shock_type
    ORDER BY geography_zone, latest_shock_type
"""

_RISK_TREND_SQL = """
    SELECT observation_week,
           model_version,
           round(avg(risk_score)::numeric, 6)::double precision AS avg_risk_score,
           count(*) FILTER (WHERE risk_tier = 'High')   AS high,
           count(*) FILTER (WHERE risk_tier = 'Medium') AS medium,
           count(*) FILTER (WHERE risk_tier = 'Low')    AS low,
           count(*)                                     AS scored
    FROM model_predictions
    -- Bound the scan to the trailing :weeks weeks so the planner can range-scan
    -- ix_predictions_week_model instead of aggregating the whole history. The
    -- anchor is the newest stored week (not now()) so backfills/replays behave.
    WHERE observation_week >= (
        SELECT max(observation_week) FROM model_predictions
    ) - make_interval(weeks => :weeks)
    GROUP BY observation_week, model_version
    ORDER BY observation_week DESC
    LIMIT :weeks
"""

_VOICE_OUTCOMES_SQL = """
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
"""

_INTERVENTION_OUTCOMES_SQL = """
    SELECT recommended_method AS method, status, count(*) AS count
    FROM interventions
    GROUP BY recommended_method, status
    ORDER BY recommended_method, status
"""

# One statement = one PostgreSQL snapshot and one network round-trip for the
# whole dashboard payload. Each metric SQL above is the single source reused by
# both its standalone helper and this composition.
_SNAPSHOT_SQL = f"""
    SELECT
        s.*,
        (SELECT coalesce(
                    json_agg(row_to_json(t) ORDER BY t.count DESC), '[]'::json
                )::text
         FROM ({_TIER_COUNTS_SQL}) t) AS tier_counts_json,
        (SELECT coalesce(
                    json_agg(row_to_json(c) ORDER BY c.count DESC), '[]'::json
                )::text
         FROM ({_CHANNEL_MIX_SQL}) c) AS channel_mix_json,
        (SELECT coalesce(
                    json_agg(row_to_json(b) ORDER BY b.geography_zone, b.shock_type), '[]'::json
                )::text
         FROM ({_SHOCK_BREAKDOWN_SQL}) b) AS shock_breakdown_json,
        (SELECT coalesce(
                    json_agg(row_to_json(r) ORDER BY r.observation_week DESC), '[]'::json
                )::text
         FROM ({_RISK_TREND_SQL}) r) AS risk_trend_json,
        (SELECT row_to_json(v)::text
         FROM ({_VOICE_OUTCOMES_SQL}) v) AS voice_outcomes_json,
        (SELECT coalesce(
                    json_agg(row_to_json(i) ORDER BY i.method, i.status), '[]'::json
                )::text
         FROM ({_INTERVENTION_OUTCOMES_SQL}) i) AS intervention_outcomes_json
    FROM ({_PORTFOLIO_STATS_SQL}) s
"""

_JSON_SNAPSHOT_FIELDS = (
    "tier_counts_json",
    "channel_mix_json",
    "shock_breakdown_json",
    "risk_trend_json",
    "voice_outcomes_json",
    "intervention_outcomes_json",
)


async def portfolio_stats(session: AsyncSession) -> dict:
    """Watchlist top-strip KPIs: monitored counts, INR exposure, queue + rates."""
    rows = (await session.execute(text(_PORTFOLIO_STATS_SQL))).mappings().one()
    return dict(rows)


async def tier_counts(session: AsyncSession) -> list[dict]:
    rows = (await session.execute(text(_TIER_COUNTS_SQL))).all()
    return [{"tier": r[0], "count": int(r[1])} for r in rows]


async def channel_mix(session: AsyncSession) -> list[dict]:
    rows = (await session.execute(text(_CHANNEL_MIX_SQL))).all()
    return [{"channel": r[0], "count": int(r[1])} for r in rows]


async def shock_breakdown(session: AsyncSession) -> list[dict]:
    """Real geography_zone x shock_type matrix from customers' latest snapshot.

    Only counts customers whose latest scored week actually carried an
    external shock (latest_shock_type IS NOT NULL).
    """
    rows = (await session.execute(text(_SHOCK_BREAKDOWN_SQL))).all()
    return [
        {"geography_zone": r[0], "shock_type": r[1], "count": int(r[2])}
        for r in rows
    ]


async def risk_trend(session: AsyncSession, weeks: int = 12) -> list[dict]:
    """Avg calibrated risk score by observation_week (real prediction history)."""
    rows = (await session.execute(text(_RISK_TREND_SQL), {"weeks": int(weeks)})).mappings().all()
    # Chronological ASC for charting.
    return [dict(r) for r in reversed(list(rows))]


async def voice_outcomes(session: AsyncSession) -> dict:
    """Voice program KPIs: acceptance / escalation / latency from real calls."""
    row = (await session.execute(text(_VOICE_OUTCOMES_SQL))).mappings().one()
    return dict(row)


async def intervention_outcomes(session: AsyncSession) -> list[dict]:
    """Outcome counts by method x status — feeds resolution-rate cards."""
    rows = (await session.execute(text(_INTERVENTION_OUTCOMES_SQL))).all()
    return [
        {"method": r[0], "status": r[1], "count": int(r[2])}
        for r in rows
    ]


def _decode_rows(raw: str | None) -> list[dict]:
    return json.loads(raw) if raw else []


# --------------------------------------------------------------- read cache
# A short-TTL Redis cache in front of the (still single-statement) snapshot.
# There is no cheap write-hook in the storage layer that knows when a scored
# week lands (that lives in the Kafka/AI workers), so invalidation is purely
# TTL-based. The cache is per-process fault-isolated: one Redis hiccup disables
# it for this process instead of making every dashboard read wait on a timeout.
_CACHE_KEY_PREFIX = "dash:snapshot:"
_CACHE_OP_TIMEOUT_SECONDS = 0.5
_cache_unavailable = False


def _cache_ttl_seconds() -> int:
    # Live Ops tolerates a few seconds of lag, not the generic 5-minute cache.
    return max(1, min(int(getattr(get_settings(), "redis_cache_ttl_seconds", 30)), 15))


def _cache_client() -> Any | None:
    if _cache_unavailable:
        return None
    try:
        from src.storage.redis.client import get_redis_if_ready

        return get_redis_if_ready()
    except Exception:  # noqa: BLE001 - cache is strictly optional
        return None


async def _cache_get(key: str) -> Any | None:
    global _cache_unavailable
    client = _cache_client()
    if client is None:
        return None
    try:
        return await asyncio.wait_for(
            client.get_json(key), timeout=_CACHE_OP_TIMEOUT_SECONDS
        )
    except Exception:  # noqa: BLE001 - degrade to the live query
        _cache_unavailable = True
        return None


async def _cache_set(key: str, payload: dict) -> None:
    global _cache_unavailable
    client = _cache_client()
    if client is None:
        return
    try:
        await asyncio.wait_for(
            client.set_json(key, payload, ttl=_cache_ttl_seconds()),
            timeout=_CACHE_OP_TIMEOUT_SECONDS,
        )
    except Exception:  # noqa: BLE001 - a failed cache write must never surface
        _cache_unavailable = True


def _normalise_stats(stats: dict) -> dict:
    # Numeric SUMs arrive as Decimal; coerce to float so a cache round-trip
    # (JSON has no Decimal) and the live path serialise identically.
    return {
        key: (float(value) if isinstance(value, Decimal) else value)
        for key, value in stats.items()
    }


def _restore_trend(rows: list[dict]) -> list[dict]:
    for item in rows:
        week = item.get("observation_week")
        if isinstance(week, str):
            item["observation_week"] = date.fromisoformat(week)
    return rows


def _build_snapshot(row: Any) -> dict:
    stats = _normalise_stats(
        {k: v for k, v in row.items() if k not in _JSON_SNAPSHOT_FIELDS}
    )
    trend = _decode_rows(row["risk_trend_json"])
    trend.reverse()  # DB returns DESC for the LIMIT; charts want ASC
    return {
        "stats": stats,
        "tier_counts": _decode_rows(row["tier_counts_json"]),
        "channel_mix": _decode_rows(row["channel_mix_json"]),
        "shock_breakdown": _decode_rows(row["shock_breakdown_json"]),
        "risk_trend": _restore_trend(trend),
        "voice_outcomes": json.loads(row["voice_outcomes_json"] or "{}"),
        "intervention_outcomes": _decode_rows(row["intervention_outcomes_json"]),
    }


async def full_snapshot(session: AsyncSession, weeks: int = 12) -> dict:
    """Everything the Watchlist / LiveOps dashboards need in one query.

    Served from a short-TTL Redis cache when one is wired; a cache miss,
    malformed payload or Redis failure transparently falls back to the single
    PostgreSQL snapshot.
    """
    cache_key = f"{_CACHE_KEY_PREFIX}{int(weeks)}"
    cached = await _cache_get(cache_key)
    if isinstance(cached, dict) and "stats" in cached:
        return {
            **cached,
            "risk_trend": _restore_trend(list(cached.get("risk_trend") or [])),
        }

    row = (
        await session.execute(text(_SNAPSHOT_SQL), {"weeks": int(weeks)})
    ).mappings().one()
    snapshot = _build_snapshot(row)
    await _cache_set(cache_key, snapshot)
    return snapshot

