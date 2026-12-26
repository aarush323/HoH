"""Deterministic merchant classifier (LLD §5.2).

Fixes vs. legacy ``txn_intelligence/engine.py``:
    - all keyword rules normalized to lowercase, matched with word boundaries;
    - patterns ordered longest-first so ``"swiggy instamart"`` always wins over
      ``"swiggy"`` (groceries, not discretionary);
    - typo / rule fixes: ``" Dunzo"`` -> ``"dunzo"``, ``"Nintendo"`` ->
      ``"nintendo"``, luxury brand is ``"chanel"`` (not the common word
      ``"channel"``), duplicate ``"tanishq"`` removed, car-brand noise
      (``"diesel"``) dropped, ``"google pay"``/``"phonepe"`` are transfers
      (not salary), ``"cred"`` is word-bounded so ``"SALARY CREDITED"`` is no
      longer miscategorized as a lending app;
    - ``functools.lru_cache`` on ``merchant_norm`` plus an optional injected
      Redis cache hook;
    - unknown merchants are batched into a single async LLM call (10s timeout,
      strict Pydantic enum allowlist validation). Any failure degrades
      gracefully to source ``"rule_fallback"`` -- never "AI Classification Layer".
"""

from __future__ import annotations

import asyncio
import json
import re
from enum import Enum
from functools import lru_cache
from typing import Awaitable, Callable, Iterable, Mapping, Optional, Protocol, Union

from pydantic import BaseModel, ValidationError

from src.core.logging import get_logger

logger = get_logger(__name__)

# The legacy failure label that must never appear again.
FORBIDDEN_SOURCE = "AI Classification Layer"

LLM_TIMEOUT_SECONDS = 10.0
LLM_CONFIDENCE = 0.75
RULE_FALLBACK_CONFIDENCE = 0.35
KEYWORD_CONFIDENCE = 0.92
MCC_CONFIDENCE = 0.95


class Category(str, Enum):
    """Clean allowlist of transaction categories (single source of truth)."""

    GAMBLING = "gambling"
    DISCRETIONARY = "discretionary"
    GROCERIES = "groceries"
    LUXURY = "luxury"
    GIG_INCOME = "gig_income"
    RECREATION = "recreation"
    LENDING_APP = "lending_app"
    ESSENTIAL = "essential"
    SALARY = "salary"
    TRANSFER = "transfer"
    ATM = "atm"
    QUASI_CASH = "quasi_cash"
    TRANSPORTATION = "transportation"
    RESTAURANT = "restaurant"
    FAST_FOOD = "fast_food"
    TELECOM = "telecom"
    UTILITIES = "utilities"
    RETAIL = "retail"
    OTHER = "other"


ALLOWED_CATEGORIES = frozenset(item.value for item in Category)

# --- Layer 1: MCC codes ------------------------------------------------------
MCC_CATEGORIES: dict[str, str] = {
    "5812": "restaurant",
    "5814": "fast_food",
    "5311": "retail",
    "5411": "groceries",
    "4834": "telecom",
    "4900": "utilities",
    "6011": "atm",
    "6051": "quasi_cash",
    "4121": "transportation",
    "7512": "transportation",
}

# --- Layer 2: keyword rules (all lowercase, deduplicated, typo-fixed) --------
KEYWORD_RULES: dict[str, list[str]] = {
    "gambling": [
        "dream11", "fantasy league", "bet365", "betway", "parimatch",
        "lottery", "casino", "rummy", "poker", "bingo", "slot", "kbc",
        "satta", "matka", "1xbet", "melbet", "jeetwin", "punters",
    ],
    "groceries": [
        "swiggy instamart", "instamart", "zepto", "blinkit", "bigbasket",
        "grofers", "blinkit dark store", "dmart", "grocery", "kirana",
        "more supermarket", "nature basket",
    ],
    "discretionary": [
        "zomato", "swiggy", "amazon", "flipkart", "myntra", "bookmyshow",
        "fashion", "jewellery", "apparel", "shopping", "ajio", "westside",
        "pantaloons", "shoppers stop", "nykaa",
    ],
    "luxury": [
        "gucci", "louis vuitton", "rolex", "tanishq", "cartier", "dior",
        "hermes", "prada", "versace", "burberry", "fendi", "chanel",
        "malabar gold", "joyalukkas", "kalyan jewellers", "armani", "hugo boss",
        "bmw", "mercedes", "audi", "jaguar",
    ],
    "gig_income": [
        "ola money", "uber trip", "rapido", "dunzo", "urbancompany",
        "urban company", "urbanclap", "taskrabbit", "porter", "locus",
        "deliveree", "bharatpe", "paytm money", "zomato partner",
        "swiggy partner",
    ],
    "recreation": [
        "netflix", "spotify", "prime video", "hotstar", "sonyliv",
        "jio cinema", "voot", "zee5", "steam", "playstation", "xbox",
        "nintendo", "epic games", "garena", "freefire", "pubg", "gaming",
        "dream sports",
    ],
    "lending_app": [
        "kreditbee", "kredit bee", "earlysalary", "flexsalary", "moneytap",
        "cashe", "flexmoney", "slice it", "slice", "cred", "lending",
        "loan", "nira", "moneyview", "dhani",
    ],
    "essential": [
        "electricity", "broadband", "insurance", "mutual fund", "recharge",
        "bill payment", "bill", "water", "gas", "emi", "rent", "sip",
    ],
    "salary": [
        "salary credit", "salary", "payroll", "inward remittance", "wages",
    ],
    "transfer": [
        "bank transfer", "upi transfer", "wallet transfer", "neft", "rtgs",
        "imps", "upi", "google pay", "gpay", "phonepe", "paytm wallet",
        "paytm", "wallet",
    ],
    "atm": ["atm withdrawal", "cash withdrawal", "atm cash", "atm"],
}


def _normalize_text(value: str) -> str:
    """Lowercase and collapse punctuation so 'PAYTM*DREAM11' -> 'paytm dream11'."""
    lowered = re.sub(r"[^a-z0-9]+", " ", (value or "").lower())
    return re.sub(r"\s+", " ", lowered).strip()


# Longest-match-first ordering: build one flat rule table sorted by keyword
# length descending (ties broken deterministically), so "swiggy instamart"
# is always evaluated before "swiggy".
COMPILED_RULES: list[tuple[str, str, re.Pattern[str]]] = sorted(
    (
        (keyword, category, re.compile(rf"\b{re.escape(keyword)}\b"))
        for category, keywords in KEYWORD_RULES.items()
        for keyword in keywords
    ),
    key=lambda rule: (-len(rule[0]), rule[0], rule[1]),
)


class ClassificationResult(dict):
    """Plain dict with a stable key contract: category, confidence, source."""

    def __new__(cls, category: str, confidence: float, source: str, reason: str = ""):
        self = super().__new__(
            cls,
            category=category,
            confidence=confidence,
            source=source,
            reason=reason,
        )
        return self


def mcc_classify(merchant: str, mcc: Optional[str] = None) -> Optional[ClassificationResult]:
    if mcc and str(mcc) in MCC_CATEGORIES:
        category = MCC_CATEGORIES[str(mcc)]
        return ClassificationResult(
            category=category,
            confidence=MCC_CONFIDENCE,
            source="mcc",
            reason=f"MCC code {mcc} maps to {category}",
        )
    return None


@lru_cache(maxsize=8192)
def _keyword_classify_cached(merchant_norm: str) -> Optional[ClassificationResult]:
    for keyword, category, pattern in COMPILED_RULES:
        if pattern.search(merchant_norm):
            return ClassificationResult(
                category=category,
                confidence=KEYWORD_CONFIDENCE,
                source="keyword",
                reason=f"Keyword '{keyword}' matched {category} pattern",
            )
    return None


class CacheProtocol(Protocol):
    """Minimal cache hook (e.g. a wrapped redis.Redis client) to inject."""

    def get(self, key: str) -> Optional[str]: ...

    def set(self, key: str, value: str, ttl: int = 86400) -> None: ...


class MerchantClassifier:
    """Cache-fronted classifier. ``cache`` may be any CacheProtocol (Redis)."""

    def __init__(self, cache: Optional[CacheProtocol] = None, ttl: int = 86400):
        self.cache = cache
        self.ttl = ttl

    @staticmethod
    def normalize(merchant: str) -> str:
        return _normalize_text(merchant)

    def classify(self, merchant: str, mcc: Optional[str] = None) -> ClassificationResult:
        merchant_norm = self.normalize(merchant)
        cache_key = f"txn_intel:v1:{merchant_norm}:{mcc or ''}"

        cached = self._cache_get(cache_key)
        if cached is not None:
            return cached

        result = self._classify_uncached(merchant, mcc)
        self._cache_set(cache_key, result)
        return result

    def _classify_uncached(self, merchant: str, mcc: Optional[str]) -> ClassificationResult:
        merchant_norm = self.normalize(merchant)
        mcc_hit = mcc_classify(merchant, mcc)
        if mcc_hit:
            return mcc_hit
        keyword_hit = _keyword_classify_cached(merchant_norm)
        if keyword_hit:
            return keyword_hit
        return ClassificationResult(
            category=Category.OTHER.value,
            confidence=0.40,
            source="keyword",
            reason="No rule matched; defaulted to other",
        )

    def _cache_get(self, key: str) -> Optional[ClassificationResult]:
        if self.cache is None:
            return None
        try:
            raw = self.cache.get(key)
            if raw:
                data = json.loads(raw)
                return ClassificationResult(
                    category=data["category"],
                    confidence=float(data["confidence"]),
                    source=data["source"],
                    reason=data.get("reason", ""),
                )
        except Exception:  # cache must never break classification
            logger.debug("classifier_cache_read_failed", exc_info=True)
        return None

    def _cache_set(self, key: str, result: ClassificationResult) -> None:
        if self.cache is None:
            return
        try:
            self.cache.set(
                key,
                json.dumps(
                    {
                        "category": result["category"],
                        "confidence": result["confidence"],
                        "source": result["source"],
                        "reason": result["reason"],
                    }
                ),
                ttl=self.ttl,
            )
        except Exception:
            logger.debug("classifier_cache_write_failed", exc_info=True)


default_classifier = MerchantClassifier()


def classify(merchant: str, mcc: Optional[str] = None) -> ClassificationResult:
    """Deterministic single-merchant classification (module-level convenience)."""
    return default_classifier.classify(merchant, mcc)


# --- Layer 3: single batched async LLM fallback ------------------------------

class LLMCategoryItem(BaseModel):
    merchant: str
    category: Category  # strict enum allowlist validation


class LLMBatchResponse(BaseModel):
    results: list[LLMCategoryItem]


LLMPromptFn = Callable[[str], Awaitable[str]]


def _build_batch_prompt(merchants: Iterable[str]) -> str:
    allowlist = ", ".join(sorted(ALLOWED_CATEGORIES))
    bullet_list = "\n".join(f"- {m}" for m in merchants)
    return (
        "Classify each bank transaction merchant into exactly ONE category "
        f"from this allowlist: [{allowlist}].\n\nMerchants:\n{bullet_list}\n\n"
        'Respond ONLY with JSON: {"results": [{"merchant": "<verbatim merchant>", '
        '"category": "<one allowlist value>"}]} — every input merchant exactly once.'
    )


def _strip_code_fences(text: str) -> str:
    cleaned = text.strip()
    if cleaned.startswith("```"):
        cleaned = re.sub(r"^```[a-zA-Z]*\n?", "", cleaned)
        cleaned = re.sub(r"\n?```\s*$", "", cleaned)
    return cleaned.strip()


def _rule_fallback(merchant: str, reason: str) -> ClassificationResult:
    return ClassificationResult(
        category=Category.OTHER.value,
        confidence=RULE_FALLBACK_CONFIDENCE,
        source="rule_fallback",
        reason=reason,
    )


async def classify_unknown_batch(
    merchants: Iterable[str],
    *,
    llm_fn: Optional[LLMPromptFn] = None,
    classifier: Optional[MerchantClassifier] = None,
) -> dict[str, ClassificationResult]:
    """Classify a batch of unknown merchants in ONE async LLM call.

    - strict Pydantic enum allowlist validation of every returned category;
    - 10s timeout and graceful failure: on any error every merchant is labeled
      ``category="other", source="rule_fallback"`` (never "AI Classification Layer").
    """
    merchant_list = list(dict.fromkeys(merchants or []))
    classifier = classifier or default_classifier
    by_norm: dict[str, ClassificationResult] = {}

    if not merchant_list:
        return {}

    if llm_fn is not None:
        prompt = _build_batch_prompt(merchant_list)
        try:
            raw = await asyncio.wait_for(llm_fn(prompt), timeout=LLM_TIMEOUT_SECONDS)
            parsed = LLMBatchResponse.model_validate(
                json.loads(_strip_code_fences(raw))
            )
            for item in parsed.results:
                norm = _normalize_text(item.merchant)
                if norm and norm not in by_norm:
                    by_norm[norm] = ClassificationResult(
                        category=Category(item.category).value,  # allowlist-safe
                        confidence=LLM_CONFIDENCE,
                        source="llm",
                        reason="LLM batch classification (enum-validated)",
                    )
        except (asyncio.TimeoutError, TimeoutError, json.JSONDecodeError,
                ValidationError, ValueError, TypeError) as exc:
            logger.warning(
                "classifier_llm_batch_failed", error=str(exc), fallback="rule"
            )
        except Exception as exc:  # never let the LLM break the pipeline
            logger.warning(
                "classifier_llm_batch_error", error=str(exc), fallback="rule"
            )

    results: dict[str, ClassificationResult] = {}
    for merchant in merchant_list:
        norm = _normalize_text(merchant)
        hit = by_norm.get(norm)
        if hit is not None:
            results[merchant] = hit
        else:
            results[merchant] = _rule_fallback(
                merchant, "LLM unavailable or response invalid; defaulted to other"
            )
    return results


__all__ = [
    "ALLOWED_CATEGORIES",
    "Category",
    "ClassificationResult",
    "MerchantClassifier",
    "classify",
    "classify_unknown_batch",
    "default_classifier",
    "mcc_classify",
]
