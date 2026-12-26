"""Refactored Transaction Intelligence package (HoH v2, LLD §5.2).

Layers:
    - classifier.py : deterministic MCC/keyword rules + cached batched LLM fallback
    - aggregator.py : 12-week behavioral aggregation + canonical EWS overrides
    - profiles.py   : sample demo profiles loaded from sample_profiles.json
"""

from .classifier import (
    ALLOWED_CATEGORIES,
    Category,
    MerchantClassifier,
    classify,
    classify_unknown_batch,
    default_classifier,
)
from .aggregator import analyze_transactions, aggregate_features, velocity
from .profiles import (
    get_profile_transactions,
    get_sample_profiles,
    load_sample_profiles,
)

__all__ = [
    "ALLOWED_CATEGORIES",
    "Category",
    "MerchantClassifier",
    "classify",
    "classify_unknown_batch",
    "default_classifier",
    "analyze_transactions",
    "aggregate_features",
    "velocity",
    "get_profile_transactions",
    "get_sample_profiles",
    "load_sample_profiles",
]
