"""Query-shape contracts for dashboard snapshot and watchlist pagination."""

from __future__ import annotations

from datetime import date

from src.storage.postgres.repos import customers, dashboard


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


async def test_watchlist_uses_window_total_for_nonempty_page() -> None:
    row = {
        "customer_id": "C1",
        "latest_risk_score": 0.7,
        "prev_risk_score": 0.5,
        "_total": 9,
    }
    session = _Session([_Result([row])])

    result = await customers.list_watchlist(session, limit=1, offset=0)

    assert len(session.calls) == 1
    assert "count(*) OVER ()" in session.calls[0][0]
    assert result["total"] == 9
    assert len(result["items"]) == 1
    assert result["items"][0]["risk_delta_pp"] == 0.2
    assert "_total" not in result["items"][0]


async def test_watchlist_counts_separately_only_when_page_is_empty() -> None:
    session = _Session([_Result([]), _Result([], scalar=4)])

    result = await customers.list_watchlist(session, limit=5, offset=99)

    assert len(session.calls) == 2
    assert result == {"items": [], "total": 4}
