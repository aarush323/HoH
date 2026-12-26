"""Direct port of ``prathameshk421/delinquency-ews`` ``src/ews`` (LLD §5.1).

Environment guards MUST run before ``lightgbm``/``torch`` are imported anywhere:
both ship their own OpenMP runtime and running both multi-threaded in one
process can deadlock. Scoring one record at a time needs no parallelism, so
every helper is pinned to a single thread at import time.
"""
import os

os.environ.setdefault("OMP_NUM_THREADS", "1")
os.environ.setdefault("KMP_DUPLICATE_LIB_OK", "TRUE")

__all__ = [
    "config",
    "data",
    "features",
    "tabular",
    "sequence",
    "stacking",
    "prefilter",
    "explain",
    "metrics",
    "inference",
]
