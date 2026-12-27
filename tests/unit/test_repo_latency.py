"""Query-shape contracts for dashboard snapshot and watchlist pagination."""

from __future__ import annotations

from datetime import date

import pytest

from src.storage.postgres.repos import customers, dashboard


@pytest.fixture(autouse=True)
def _disable_dashboard_cache(monkeypatch: pytest.MonkeyPatch) -> None:
    """Keep these query-shape tests hermetic: never touch a real Redis."""
    monkeypatch.setattr(dashboard, "_cache_unavailable", True)


class _Mappings:
    def __init__(self, rows: list[dict]) -> None:
        self._rows = rows

    def one(self) -> dict:
        assert len(self._rows) == 1
        return self._rows[0]

    def all(self) -> list[dict]:
        return self._rows


class _Result:
    def __init__(self, rows: list[dict], scalar: int | None = None) -> None:
        self._rows = rows
        self._scalar = scalar

    def mappings(self) -> _Mappings:
        return _Mappings(self._rows)

    def scalar_one(self) -> int:
        assert self._scalar is not None
        return self._scalar


class _Session:
    def __init__(self, results: list[_Result]) -> None:
        self._results = results
        self.calls: list[tuple[str, dict | None]] = []

    async def execute(self, statement, params=None) -> _Result:
        self.calls.append((str(statement), params))
        return self._results.pop(0)


async def test_dashboard_full_snapshot_is_one_statement_and_restores_types() -> None:
    row = {
        "total_monitored": 4,
        "high_count": 1,
        "tier_counts_json": '[{"tier": "High", "count": 1}]',
        "channel_mix_json": '[{"channel": "voice", "count": 2}]',
        "shock_breakdown_json": '[{"geography_zone": "NORTH", "shock_type": "FLOOD", "count": 1}]',
        "risk_trend_json": (
            '[{"observation_week": "2026-01-12", "avg_risk_score": 0.6},'
            ' {"observation_week": "2026-01-05", "avg_risk_score": 0.5}]'
        ),
        "voice_outcomes_json": '{"total_calls": 2}',
        "intervention_outcomes_json": '[{"method": "monitor_only", "status": "EXECUTED", "count": 3}]',
    }
    session = _Session([_Result([row])])

    snapshot = await dashboard.full_snapshot(session)

    assert len(session.calls) == 1
    sql, params = session.calls[0]
    assert "AS tier_counts_json" in sql and "AS risk_trend_json" in sql
    assert params == {"weeks": 12}
    assert snapshot["stats"] == {"total_monitored": 4, "high_count": 1}
    assert snapshot["tier_counts"] == [{"tier": "High", "count": 1}]
    assert snapshot["risk_trend"] == [
        {"observation_week": date(2026, 1, 5), "avg_risk_score": 0.5},
        {"observation_week": date(2026, 1, 12), "avg_risk_score": 0.6},
    ]
    assert snapshot["voice_outcomes"] == {"total_calls": 2}


async def test_watchlist_uses_lateral_join_and_separate_count() -> None:
    row = {
        "customer_id": "C1",
        "latest_risk_score": 0.7,
        "prev_risk_score": 0.5,
    }
    session = _Session([_Result([row]), _Result([], scalar=9)])

    result = await customers.list_watchlist(session, limit=1, offset=0)

    # One page query + one count query — never a window function over the set.
    assert len(session.calls) == 2
    page_sql = session.calls[0][0]
    assert "LATERAL" in page_sql.upper()
    assert "count(*) OVER" not in page_sql
    assert result["total"] == 9
    assert len(result["items"]) == 1
    assert result["items"][0]["risk_delta_pp"] == 0.2
    assert "_total" not in result["items"][0]


async def test_watchlist_empty_page_still_returns_exact_total() -> None:
    session = _Session([_Result([]), _Result([], scalar=4)])

    result = await customers.list_watchlist(session, limit=5, offset=99)

    assert len(session.calls) == 2
    assert result == {"items": [], "total": 4}


async def test_watchlist_filtered_count_applies_the_same_predicate() -> None:
    session = _Session([_Result([]), _Result([], scalar=2)])

    result = await customers.list_watchlist(session, tier="High", limit=5)

    assert result["total"] == 2
    count_sql = session.calls[1][0]
    assert "latest_risk_tier" in count_sql
