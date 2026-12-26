"""Wave 1C unit tests: src/ml/txn_intelligence (LLD §5.2).

Proves:
    - flat spend velocity == 0.0% (NOT the legacy -50% artifact);
    - "Swiggy Instamart" -> groceries (never discretionary);
    - longest-match-first keyword ordering + typo fixes;
    - zero double classification (single pass; pre-categorized rows untouched);
    - batched unknown-merchant LLM fallback labels `rule_fallback` on failure;
    - every emitted ews_overrides key exists in the dataset CSV header;
    - sample profiles load from JSON.
"""

from __future__ import annotations

import asyncio
import csv
import json
import sys
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parents[2]
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

from src.ml.txn_intelligence import aggregator, classifier, profiles  # noqa: E402
from src.ml.txn_intelligence.aggregator import analyze_transactions  # noqa: E402
from src.ml.txn_intelligence.classifier import (  # noqa: E402
    ALLOWED_CATEGORIES,
    classify,
    classify_unknown_batch,
)

CSV_PATH = ROOT / "pipeline" / "pre_delinquency_dataset.csv"


# --- fixtures ----------------------------------------------------------------

def flat_week_txns(merchant: str = "GROCERY", amount: float = 2000.0) -> dict:
    """12 identical weeks -> flat spend."""
    return {
        f"2026-W{w:02d}": [{"merchant": merchant, "amount": amount}]
        for w in range(1, 13)
    }


# --- velocity math -----------------------------------------------------------

def test_flat_spend_velocity_is_zero_not_minus_fifty():
    result = analyze_transactions(flat_week_txns("ELECTRICITY", 2000.0))
    essential = result["trends"]["essential"]
    assert essential["avg_4w_inr"] == pytest.approx(2000.0)
    assert essential["avg_8w_inr"] == pytest.approx(2000.0)
    assert essential["velocity_pct"] == 0.0, (
        "flat spend must be 0.0% velocity, not the legacy -50% total-vs-total bug"
    )
    assert essential["is_new_spend"] is False


def test_velocity_math_matches_lld_formula():
    # avg_4w=1000, avg_8w=800 -> (1000-800)/max(800,1)*100 = 25.0%
    assert aggregator.velocity(1000.0, 800.0)["velocity_pct"] == pytest.approx(25.0)
    # avg_4w=400, avg_8w=800 -> -50.0%
    assert aggregator.velocity(400.0, 800.0)["velocity_pct"] == pytest.approx(-50.0)


def test_zero_baseline_flags_is_new_spend():
    gambling_ramp = {
        **flat_week_txns("SALARY", 30000),
        "2026-W11": [{"merchant": "SALARY", "amount": 30000},
                     {"merchant": "BETWAY", "amount": 5000}],
        "2026-W12": [{"merchant": "SALARY", "amount": 30000},
                     {"merchant": "BETWAY", "amount": 6000}],
    }
    result = analyze_transactions(gambling_ramp)
    gambling = result["trends"]["gambling"]
    assert gambling["avg_8w_inr"] == 0.0
    assert gambling["is_new_spend"] is True
    assert gambling["velocity_pct"] > 0
    # and a completely quiet category is neither new nor moving
    assert result["trends"]["luxury"]["velocity_pct"] == 0.0
    assert result["trends"]["luxury"]["is_new_spend"] is False


# --- classifier semantics ----------------------------------------------------

def test_swiggy_instamart_is_groceries_not_discretionary():
    result = classify("Swiggy Instamart")
    assert result["category"] == "groceries"
    assert result["source"] == "keyword"
    # plain Swiggy (food delivery) stays discretionary
    assert classify("SWIGGY")["category"] == "discretionary"
    assert classify("ZOMATO")["category"] == "discretionary"


def test_longest_match_first_ordering():
    lengths = [len(kw) for kw, _cat, _pat in classifier.COMPILED_RULES]
    assert lengths == sorted(lengths, reverse=True), (
        "keyword rules must be sorted longest-first"
    )
    # "swiggy instamart" (16) must win over "swiggy" (6)
    assert classify("swiggy instamart monthly order")["category"] == "groceries"


def test_typo_and_rule_fixes():
    assert classify("DUNZO DELIVERY")["category"] == "gig_income"  # was " Dunzo"
    assert classify("NINTENDO SWITCH")["category"] == "recreation"  # case fix
    assert classify("CHANEL NO 5")["category"] == "luxury"  # brand is "chanel"
    assert classify("Discovery Channel")["category"] != "luxury"  # common word
    assert classify("TANISHQ JEWELLERS")["category"] == "luxury"
    tanishq_rules = [
        kw for kw, cat, _ in classifier.COMPILED_RULES if kw == "tanishq"
    ]
    assert len(tanishq_rules) == 1, "duplicate tanishq keyword must be removed"


def test_cred_word_boundary_no_false_lending_on_salary_credit():
    result = classify("HDFC SALARY CREDIT")
    assert result["category"] == "salary"
    assert classify("CRED")["category"] == "lending_app"


def test_all_rule_categories_are_in_allowlist():
    for category in classifier.KEYWORD_RULES:
        assert category in ALLOWED_CATEGORIES
    for cat in classifier.MCC_CATEGORIES.values():
        assert cat in ALLOWED_CATEGORIES


def test_classification_is_deterministic_and_cached():
    first = classify("NETFLIX")
    second = classify("NETFLIX")
    assert first == second
    assert first["category"] == "recreation"
    assert first["confidence"] == pytest.approx(0.92)


def test_redis_cache_hook_is_used():
    class FakeRedis:
        def __init__(self):
            self.store = {}
            self.sets = 0

        def get(self, key):
            return self.store.get(key)

        def set(self, key, value, ttl=86400):
            self.store[key] = value
            self.sets += 1

    cache = FakeRedis()
    hooked = classifier.MerchantClassifier(cache=cache)
    first = hooked.classify("BETWAY")
    second = hooked.classify("BETWAY")  # served from the injected cache
    assert first == second
    assert cache.sets == 1
    assert first["category"] == "gambling"


# --- zero double classification ----------------------------------------------

def test_zero_double_classification_single_pass(monkeypatch):
    calls = {"n": 0}

    real_classify = classifier.classify

    def counting(merchant, mcc=None):
        calls["n"] += 1
        return real_classify(merchant, mcc)

    monkeypatch.setattr(aggregator, "classify", counting)

    txns = {
        "2026-W01": [
            {"merchant": "ZOMATO", "amount": 400},
            {"merchant": "NETFLIX", "amount": 499},
        ],
        "2026-W02": [{"merchant": "DREAM11", "amount": 800}],
        "2026-W03": [{"merchant": "ZOMATO", "amount": 350}],  # repeats fine
    }
    result = analyze_transactions(txns)

    # one classify call per uncategorized txn — never re-classified for
    # weekly aggregation, totals or trends.
    assert calls["n"] == 4
    assert result["totals"]["total_transactions"] == 4
    assert len(result["transactions"]) == 4
    assert all("category" in txn for txn in result["transactions"])


def test_precategorized_rows_are_never_reclassified(monkeypatch):
    calls = {"n": 0}

    def must_not_classify(merchant, mcc=None):
        calls["n"] += 1
        raise AssertionError("pre-categorized row must not hit the classifier")

    monkeypatch.setattr(aggregator, "classify", must_not_classify)

    txns = [
        {"merchant": "MYSTERY PAYMENT", "amount": 900,
         "category": "transfer", "source": "prelabeled"},
        {"merchant": "WEIRD MERCHANT", "amount": 100, "category": "other"},
    ]
    result = analyze_transactions(txns)
    assert calls["n"] == 0
    by_merchant = {t["merchant"]: t for t in result["transactions"]}
    assert by_merchant["MYSTERY PAYMENT"]["category"] == "transfer"
    assert by_merchant["MYSTERY PAYMENT"]["source"] == "prelabeled"


# --- batched LLM fallback ----------------------------------------------------

def test_batch_fallback_labels_rule_fallback_on_failure():
    async def broken_llm(prompt: str) -> str:
        raise RuntimeError("LLM provider down")

    merchants = ["MYSTERY_MART", "GLORBO PAY", "FLUXCORE"]
    results = asyncio.run(classify_unknown_batch(merchants, llm_fn=broken_llm))
    assert set(results) == set(merchants)
    for merchant, result in results.items():
        assert result["source"] == "rule_fallback"
        assert result["source"] != "AI Classification Layer"
        assert result["category"] == "other"


def test_batch_fallback_validates_strict_enum_allowlist():
    async def hallucinating_llm(prompt: str) -> str:
        # returns a category outside the allowlist -> validation must reject it
        return json.dumps(
            {"results": [{"merchant": "MYSTERY_MART", "category": "space_magic"}]}
        )

    results = asyncio.run(
        classify_unknown_batch(["MYSTERY_MART"], llm_fn=hallucinating_llm)
    )
    assert results["MYSTERY_MART"]["source"] == "rule_fallback"
    assert results["MYSTERY_MART"]["category"] in ALLOWED_CATEGORIES


def test_batch_fallback_accepts_valid_llm_response():
    async def good_llm(prompt: str) -> str:
        return json.dumps(
            {
                "results": [
                    {"merchant": "MYSTERY_MART", "category": "groceries"},
                    {"merchant": "GLORBO PAY", "category": "transfer"},
                ]
            }
        )

    results = asyncio.run(
        classify_unknown_batch(["MYSTERY_MART", "GLORBO PAY"], llm_fn=good_llm)
    )
    assert results["MYSTERY_MART"]["category"] == "groceries"
    assert results["MYSTERY_MART"]["source"] == "llm"
    assert results["GLORBO PAY"]["category"] == "transfer"


def test_analyze_uses_llm_fallback_batch_and_never_double_labels():
    prompts: list[str] = []

    async def llm(prompt: str) -> str:
        prompts.append(prompt)
        return json.dumps(
            {"results": [{"merchant": "OBSIDIAN LABS", "category": "luxury"}]}
        )

    txns = [
        {"merchant": "OBSIDIAN LABS", "amount": 4000},
        {"merchant": "NETFLIX", "amount": 499},
    ]
    result = analyze_transactions(txns, llm_fallback=llm)
    assert len(prompts) == 1, "exactly ONE batched LLM call"
    assert "OBSIDIAN LABS" in prompts[0]
    by_merchant = {t["merchant"]: t for t in result["transactions"]}
    assert by_merchant["OBSIDIAN LABS"]["source"] == "llm"
    assert by_merchant["OBSIDIAN LABS"]["category"] == "luxury"
    assert by_merchant["NETFLIX"]["source"] == "keyword"


# --- EWS override contract ----------------------------------------------------

def _csv_header() -> set[str]:
    with CSV_PATH.open(newline="", encoding="utf-8") as fh:
        return set(next(csv.reader(fh)))


def test_emitted_override_keys_exist_in_csv_header():
    header = _csv_header()
    result = analyze_transactions(
        {
            **flat_week_txns("SALARY", 30000),
            "2026-W12": [
                {"merchant": "SALARY", "amount": 30000},
                {"merchant": "DREAM11", "amount": 2000},
                {"merchant": "CRED", "amount": 1500},
                {"merchant": "ATM WITHDRAWAL", "amount": 10000},
            ],
        }
    )
    overrides = result["ews_overrides"]
    assert set(overrides) <= header, (
        f"override keys missing from CSV header: {set(overrides) - header}"
    )
    expected = {
        "discretionary_spend_inr",
        "discretionary_vs_4w_avg_pct",
        "gambling_lottery_spend_inr",
        "gambling_4w_change_pct",
        "upi_to_lending_apps_count",
        "upi_to_lending_apps_amount_inr",
        "atm_vs_4w_avg_pct",
        "savings_withdrawal_count",
        "savings_drawdown_pct",
    }
    assert expected <= set(overrides)
    assert overrides["upi_to_lending_apps_amount_inr"] > 0
    assert overrides["gambling_lottery_spend_inr"] > 0


# --- sample profiles -----------------------------------------------------------

def test_sample_profiles_load_from_json():
    data = profiles.load_sample_profiles()
    assert len(data) == 7
    for key, profile in data.items():
        assert profile["customer_id"]
        weeks = profile["transactions_by_week"]
        assert len(weeks) == 12, f"{key} must have a 12-week history"
        for week, txns in weeks.items():
            assert week.startswith("2026-W")
            assert txns and all("merchant" in t and "amount" in t for t in txns)


def test_sample_profiles_feed_analyzer():
    rows = profiles.flatten_profile_transactions("gambler_vicky")
    result = analyze_transactions(rows)
    assert result["week_count"] == 12
    # gambling ramps 2k -> 30k: recent-4w mean must exceed prior-8w mean
    gambling = result["trends"]["gambling"]
    assert gambling["avg_4w_inr"] > gambling["avg_8w_inr"]
    assert gambling["velocity_pct"] > 0
    assert result["ews_overrides"]["gambling_lottery_spend_inr"] > 0


def test_profile_dropdown_shape():
    dropdown = profiles.get_sample_profiles()
    assert {"key", "name", "profile", "description"} <= set(dropdown[0])
    assert profiles.get_profile_transactions("does_not_exist") == {}
