"""Sample demo profiles, loaded from ``sample_profiles.json``.

Replaces the 524-line ``SAMPLE_PROFILES`` literal in legacy
``txn_intelligence/engine.py`` so fixture data lives outside code.
"""

from __future__ import annotations

import json
from pathlib import Path
from typing import Any

JSON_PATH = Path(__file__).with_name("sample_profiles.json")

_CACHE: dict[str, dict[str, Any]] | None = None


def load_sample_profiles() -> dict[str, dict[str, Any]]:
    """Load all profiles: {profile_key: {customer_id, name, profile,
    description, transactions_by_week: {"2026-W01": [{merchant, amount}, ...]}}}.
    """
    global _CACHE
    if _CACHE is None:
        with JSON_PATH.open("r", encoding="utf-8") as fh:
            _CACHE = json.load(fh)
    return _CACHE


def get_sample_profiles() -> list[dict[str, str]]:
    """Summary list for frontend dropdown selection."""
    return [
        {
            "key": key,
            "name": data["name"],
            "profile": data["profile"],
            "description": data["description"],
        }
        for key, data in load_sample_profiles().items()
    ]


def get_profile_transactions(profile_key: str) -> dict[str, list[dict]]:
    """Raw 12-week transaction history for one profile (empty dict if unknown)."""
    data = load_sample_profiles().get(profile_key)
    return data["transactions_by_week"] if data else {}


def flatten_profile_transactions(
    profile_key: str,
) -> list[dict[str, Any]]:
    """Flatten one profile into analyze_transactions-ready rows with week ints."""
    rows: list[dict[str, Any]] = []
    for week_label, txns in get_profile_transactions(profile_key).items():
        week_num = int(week_label.split("-W")[-1])
        for txn in txns:
            rows.append({**txn, "week": week_num})
    return rows


__all__ = [
    "load_sample_profiles",
    "get_sample_profiles",
    "get_profile_transactions",
    "flatten_profile_transactions",
]
