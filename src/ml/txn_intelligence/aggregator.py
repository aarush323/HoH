"""12-week transaction aggregation and canonical EWS override emission (LLD §5.2).

Velocity math fix vs. legacy: compare **mean weekly spend over the last 4
weeks** against **mean weekly spend over the prior 8 weeks**
(``pct = (avg_4w - avg_8w) / max(avg_8w, 1.0) * 100``) with an explicit
``is_new_spend`` flag when the baseline is 0. Flat spending therefore yields
exactly ``0.0`` — never the legacy ``-50%`` artifact of comparing a 4-week
total against an 8-week total.

Every ``ews_overrides`` key matches a real column of
``pipeline/pre_delinquency_dataset.csv`` so the dict can be passed straight to
``ScorerService.score_customer_week(..., overrides=...)``.
"""

from __future__ import annotations

import asyncio
import datetime as _dt
import re
from typing import Any, Iterable, Mapping, Optional, Sequence

try:  # pandas is optional; DataFrames are accepted when installed
    import pandas as pd
except Exception:  # pragma: no cover
    pd = None

from .classifier import (
    ALLOWED_CATEGORIES,
    ClassificationResult,
    classify_unknown_batch,
    classify,
)

WEEKS_IN_WINDOW = 12
RECENT_WEEKS = 4
BASELINE_WEEKS = 8
VELOCITY_MIN_PCT = -100.0
VELOCITY_MAX_PCT = 500.0

_WEEK_LABEL_RE = re.compile(r"W(\d{1,2})$", re.IGNORECASE)

# Internal category -> spend feature name (legacy-compatible feature keys).
CATEGORY_SPEND_KEYS: dict[str, str] = {
    "gambling": "gambling_lottery_spend_inr",
    "discretionary": "discretionary_spend_inr",
    "luxury": "luxury_spend_inr",
    "gig_income": "gig_income_inr",
    "recreation": "recreation_spend_inr",
    "lending_app": "lending_app_amount_inr",
    "essential": "essential_spend_inr",
    "salary": "salary_income_inr",
    "atm": "atm_withdrawal_amount_inr",
    "quasi_cash": "atm_withdrawal_amount_inr",
    "restaurant": "discretionary_spend_inr",
    "fast_food": "discretionary_spend_inr",
}

# Categories folded into the canonical `discretionary_spend_inr` EWS column.
# (restaurant/fast_food already map onto the same internal feature key, so only
# luxury's separate `luxury_spend_inr` bucket needs folding in here.)
_DISCRETIONARY_FOLD = ("discretionary", "luxury")


def empty_features() -> dict[str, Any]:
    features: dict[str, Any] = {
        key: 0 for key in set(CATEGORY_SPEND_KEYS.values())
    }
    features["lending_app_count"] = 0
    features["atm_withdrawal_count"] = 0
    features["total_transactions"] = 0
    return features


# --- input parsing -----------------------------------------------------------

def _row_get(row: Mapping[str, Any], *names: str) -> Any:
    for name in names:
        if name in row and row[name] is not None:
            return row[name]
    return None


def _parse_week(value: Any) -> Optional[int]:
    """Week as int 1..12; accepts ints, '2026-W07', 'W7', '7'."""
    if value is None:
        return None
    if isinstance(value, bool):
        return None
    if isinstance(value, (int, float)):
        week = int(value)
        return week if 1 <= week <= WEEKS_IN_WINDOW else None
    text = str(value).strip()
    label_match = _WEEK_LABEL_RE.search(text)
    if label_match:
        week = int(label_match.group(1))
        return week if 1 <= week <= WEEKS_IN_WINDOW else None
    if text.isdigit():
        week = int(text)
        return week if 1 <= week <= WEEKS_IN_WINDOW else None
    return None  # dates are resolved relative to the payload's latest date


def _normalize_rows(txns: Any) -> list[dict[str, Any]]:
    """Accept list[dict], dict[week_key, list[dict]], or pandas DataFrame."""
    if pd is not None and isinstance(txns, pd.DataFrame):
        records = txns.to_dict("records")
        grouped = False
    elif isinstance(txns, Mapping):
        records = []
        for week_key, week_txns in txns.items():
            for txn in week_txns or []:
                records.append({**dict(txn), "__bucket_week": week_key})
        grouped = True
    elif isinstance(txns, Sequence):
        records = [dict(txn) for txn in txns]
        grouped = False
    else:
        raise TypeError(
            "txns must be a list of dicts, a dict of week -> list, or a DataFrame"
        )

    # Pass 1: explicit week fields, keeping any dict-level bucket as fallback.
    has_dates = False
    for row in records:
        bucket = row.pop("__bucket_week", None)
        week = _parse_week(_row_get(row, "week", "observation_week", "week_number"))
        if week is None and bucket is not None:
            week = _parse_week(bucket)
        if week is None:
            raw_date = _row_get(row, "date", "txn_date", "timestamp", "ts")
            if raw_date is not None:
                try:
                    row["__date"] = _dt.date.fromisoformat(str(raw_date)[:10])
                    has_dates = True
                    continue
                except (TypeError, ValueError):
                    pass
        row["__week"] = week

    # Pass 2: date-bearing rows bucketed by ISO week relative to the latest
    # date in the payload (last 12 weeks of activity).
    if has_dates:
        max_date = max(row["__date"] for row in records if "__date" in row)
        for row in records:
            if "__date" in row:
                delta_weeks = (max_date - row.pop("__date")).days // 7
                row["__week"] = max(1, min(WEEKS_IN_WINDOW, WEEKS_IN_WINDOW - delta_weeks))

    # Default: rows with no time information are assumed to be in the latest
    # observation week of the 12-week window.
    for row in records:
        if row.get("__week") is None:
            row["__week"] = WEEKS_IN_WINDOW
    return records


# --- single-pass classification ----------------------------------------------

def _categorize_rows(rows: list[dict[str, Any]]) -> list[dict[str, Any]]:
    """Classify every row exactly once (rows already carrying a valid
    ``category`` are never re-classified — zero double classification)."""
    categorized: list[dict[str, Any]] = []
    for row in rows:
        week = row["__week"]
        base = {
            "merchant": _row_get(row, "merchant", "name", "description") or "",
            "amount": float(_row_get(row, "amount", "amt", "value") or 0.0),
            "mcc": _row_get(row, "mcc"),
            "week": week,
            "week_label": f"2026-W{int(week):02d}",
        }
        existing = _row_get(row, "category")
        if isinstance(existing, str) and existing in ALLOWED_CATEGORIES:
            base.update(
                category=existing,
                source=row.get("source", "prelabeled"),
                confidence=float(row.get("confidence", 1.0)),
                reason=row.get("reason", "category provided with input"),
            )
        else:
            result: ClassificationResult = classify(
                base["merchant"], mcc=base["mcc"]
            )
            base.update(result)
        categorized.append(base)
    return categorized


def aggregate_features(rows: Iterable[Mapping[str, Any]]) -> dict[str, Any]:
    """Sum per-category spend / counts for a set of categorized rows."""
    features = empty_features()
    total = 0
    for row in rows:
        category = str(row.get("category", "other"))
        amount = float(row.get("amount", 0) or 0)
        key = CATEGORY_SPEND_KEYS.get(category)
        if key:
            features[key] += amount
        if category == "lending_app":
            features["lending_app_count"] += 1
        if category in ("atm", "quasi_cash"):
            features["atm_withdrawal_count"] += 1
        total += 1
    features["total_transactions"] = total
    features = {k: (round(v, 2) if isinstance(v, float) else v) for k, v in features.items()}
    return features


# --- velocity math -----------------------------------------------------------

def velocity(avg_recent: float, avg_baseline: float) -> dict[str, Any]:
    """Recent-4w vs prior-8w weekly-average velocity.

    Returns ``{"velocity_pct": float, "is_new_spend": bool}``. Flat spend
    yields exactly 0.0; a zero baseline yields ``is_new_spend=True``.
    """
    avg_recent = float(avg_recent)
    avg_baseline = float(avg_baseline)
    if avg_baseline <= 0.0:
        if avg_recent <= 0.0:
            return {"velocity_pct": 0.0, "is_new_spend": False}
        pct = (avg_recent - 0.0) / 1.0 * 100.0  # max(avg_8w, 1.0) == 1.0 here
        pct = min(VELOCITY_MAX_PCT, pct)
        return {"velocity_pct": round(pct, 2), "is_new_spend": True}
    pct = (avg_recent - avg_baseline) / max(avg_baseline, 1.0) * 100.0
    pct = max(VELOCITY_MIN_PCT, min(VELOCITY_MAX_PCT, pct))
    return {"velocity_pct": round(pct, 2), "is_new_spend": False}


def _window_means(weekly: dict[int, dict[str, Any]], key: str) -> tuple[float, float]:
    """(mean weekly value over last 4 weeks, mean over prior 8 weeks)."""
    weeks = sorted(weekly)
    if not weeks:
        return 0.0, 0.0
    recent = weeks[-RECENT_WEEKS:]
    baseline = [w for w in weeks[:-RECENT_WEEKS]][-BASELINE_WEEKS:]
    avg_recent = sum(weekly[w].get(key, 0) for w in recent) / len(recent)
    if not baseline:
        return avg_recent, 0.0
    avg_baseline = sum(weekly[w].get(key, 0) for w in baseline) / len(baseline)
    return avg_recent, avg_baseline


TREND_CATEGORIES = (
    "gambling", "discretionary", "luxury", "recreation", "essential",
    "salary", "gig_income", "lending_app", "atm",
)


def _build_trends(weekly: dict[int, dict[str, Any]]) -> dict[str, dict[str, Any]]:
    trends: dict[str, dict[str, Any]] = {}
    for category in TREND_CATEGORIES:
        key = CATEGORY_SPEND_KEYS[category]
        avg_4w, avg_8w = _window_means(weekly, key)
        vel = velocity(avg_4w, avg_8w)
        trends[category] = {
            "feature": key,
            "avg_4w_inr": round(avg_4w, 2),
            "avg_8w_inr": round(avg_8w, 2),
            **vel,
        }
    return trends


def _build_ews_overrides(
    weekly: dict[int, dict[str, Any]], trends: dict[str, dict[str, Any]]
) -> dict[str, float]:
    """Canonical EWS behavioral columns (names match the dataset CSV header)."""
    discretionary_4w = sum(trends[c]["avg_4w_inr"] for c in _DISCRETIONARY_FOLD)
    discretionary_8w = sum(trends[c]["avg_8w_inr"] for c in _DISCRETIONARY_FOLD)
    disc_vel = velocity(discretionary_4w, discretionary_8w)

    atm_4w = trends["atm"]["avg_4w_inr"]
    salary_4w = trends["salary"]["avg_4w_inr"]
    drawdown = min(100.0, 100.0 * atm_4w / max(salary_4w, 1.0)) if atm_4w > 0 else 0.0

    return {
        "discretionary_spend_inr": round(discretionary_4w, 2),
        "discretionary_vs_4w_avg_pct": disc_vel["velocity_pct"],
        "gambling_lottery_spend_inr": trends["gambling"]["avg_4w_inr"],
        "gambling_4w_change_pct": trends["gambling"]["velocity_pct"],
        "upi_to_lending_apps_count": round(
            _window_means(weekly, "lending_app_count")[0], 2
        ),
        "upi_to_lending_apps_amount_inr": trends["lending_app"]["avg_4w_inr"],
        "atm_vs_4w_avg_pct": trends["atm"]["velocity_pct"],
        "savings_withdrawal_count": round(
            _window_means(weekly, "atm_withdrawal_count")[0], 2
        ),
        "savings_drawdown_pct": round(drawdown, 2),
    }


# --- public API ---------------------------------------------------------------

def analyze_transactions(
    txns: Any,
    *,
    llm_fallback: Optional[Any] = None,
    classifier: Optional[Any] = None,
) -> dict[str, Any]:
    """Categorize + aggregate transactions; return EWS-ready analysis.

    Args:
        txns: list[dict], dict of week -> list[dict], or a pandas DataFrame.
        llm_fallback: optional async callable ``(prompt) -> str`` used for ONE
            batched LLM classification call over unknown merchants (strict
            enum allowlist, 10s timeout, graceful ``rule_fallback`` labeling).
        classifier: optional MerchantClassifier (defaults to module singleton).

    Single-pass guarantee: each uncategorized transaction is classified exactly
    once; rows already carrying a canonical ``category`` are never re-classified.
    """
    del classifier  # reserved for DI; default singleton keeps LRU warm
    rows = _normalize_rows(txns)

    if llm_fallback is not None:
        # Pre-classify with the deterministic rule layer first so the ONE
        # batched LLM call only carries merchants rules genuinely cannot
        # classify (never steals known merchants from the keyword layer).
        pending: list[dict[str, Any]] = []
        for row in rows:
            if (
                isinstance(_row_get(row, "category"), str)
                and _row_get(row, "category") in ALLOWED_CATEGORIES
            ):
                continue
            merchant = _row_get(row, "merchant", "name", "description") or ""
            rule_result = classify(merchant, mcc=_row_get(row, "mcc"))
            if rule_result["category"] != "other":
                row.update(rule_result)
            else:
                pending.append(row)

        unknown_merchants = sorted(
            {
                _row_get(row, "merchant", "name", "description") or ""
                for row in pending
                if _row_get(row, "merchant", "name", "description")
            }
        )
        if unknown_merchants:
            batch = asyncio.run(
                classify_unknown_batch(unknown_merchants, llm_fn=llm_fallback)
            )
            for row in pending:
                merchant = _row_get(row, "merchant", "name", "description") or ""
                hit = batch.get(merchant)
                if hit is not None:
                    row.update(hit)

    categorized = _categorize_rows(rows)

    weekly: dict[int, list[dict[str, Any]]] = {}
    for row in categorized:
        weekly.setdefault(row["week"], []).append(row)
    weekly_features = {
        week: aggregate_features(week_rows) for week, week_rows in weekly.items()
    }
    weekly_by_label = {
        f"2026-W{week:02d}": features for week, features in sorted(weekly_features.items())
    }

    trends = _build_trends(weekly_features)
    return {
        "transactions": categorized,
        "weekly": weekly_by_label,
        "totals": aggregate_features(categorized),
        "trends": trends,
        "ews_overrides": _build_ews_overrides(weekly_features, trends),
        "week_count": len(weekly),
    }


__all__ = [
    "analyze_transactions",
    "aggregate_features",
    "empty_features",
    "velocity",
    "WEEKS_IN_WINDOW",
]
