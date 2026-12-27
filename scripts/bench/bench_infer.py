"""In-process EWS inference benchmark: latency percentiles + thread scaling.

Runs inside the backend image (model + artifacts present), no DB/Kafka needed:

    docker run --rm -v "$PWD/scripts/bench:/bench:ro" -e PYTHONPATH=/app \
        earlysignal-backend:latest python /bench/bench_infer.py --json out.json

Reports:
  * score_raw latency p50/p95/p99 (explain_seq on/off)
  * throughput scaling with 1/2/4/8 threads (bounds the API's to_thread pool)
  * one simulate_relief, and the strategist's N-method loop (the 2x-per-method
    duplicate "before" cost)
  * policy tier gate throughput
"""
from __future__ import annotations

import argparse
import json
import os
import statistics
import time
from concurrent.futures import ThreadPoolExecutor

os.environ.setdefault("OMP_NUM_THREADS", "1")

from src.domain.enums import InterventionMethod, ProductType, RiskTier  # noqa: E402
from src.domain.policy import PolicyEngine  # noqa: E402
from src.ml.ews import config as C  # noqa: E402
from src.ml.ews import data as ews_data  # noqa: E402
from src.ml.service import ScorerService  # noqa: E402

CUSTOMERS = ["C00001", "C00002", "C00005", "C00007", "C00009", "C00011"]
METHODS = [
    InterventionMethod.PAYMENT_HOLIDAY,
    InterventionMethod.RESTRUCTURING,
    InterventionMethod.FINANCIAL_COUNSELING,
]


def pct(values: list[float], p: float) -> float:
    xs = sorted(values)
    if not xs:
        return 0.0
    k = (len(xs) - 1) * p / 100.0
    lo = int(k)
    hi = min(lo + 1, len(xs) - 1)
    return xs[lo] + (xs[hi] - xs[lo]) * (k - lo)


def stats(values: list[float]) -> dict[str, float]:
    return {
        "n": len(values),
        "p50_ms": round(pct(values, 50), 3),
        "p95_ms": round(pct(values, 95), 3),
        "p99_ms": round(pct(values, 99), 3),
        "mean_ms": round(statistics.fmean(values), 3),
        "max_ms": round(max(values), 3),
    }


def load_histories() -> dict[str, "object"]:
    panel = ews_data.load_panel()
    out = {}
    for cid in CUSTOMERS:
        rows = panel[panel[C.ID] == cid]
        if rows.empty:
            continue
        out[cid] = rows.tail(C.SEQ_LEN).reset_index(drop=True).copy()
    return out


def bench_sequential(service, histories, explain_seq: bool, iters: int) -> dict:
    items = list(histories.items())
    times: list[float] = []
    for i in range(iters):
        cid, hist = items[i % len(items)]
        t0 = time.perf_counter()
        service.score_raw(hist, explain_seq=explain_seq, customer_id=cid)
        times.append((time.perf_counter() - t0) * 1000.0)
    return stats(times)


def bench_threads(service, histories, workers: int, total: int) -> dict:
    items = list(histories.items())

    def one(i: int) -> float:
        cid, hist = items[i % len(items)]
        t0 = time.perf_counter()
        service.score_raw(hist, explain_seq=False, customer_id=cid)
        return (time.perf_counter() - t0) * 1000.0

    t0 = time.perf_counter()
    with ThreadPoolExecutor(max_workers=workers) as pool:
        times = list(pool.map(one, range(total)))
    wall = time.perf_counter() - t0
    out = stats(times)
    out["workers"] = workers
    out["throughput_per_s"] = round(total / wall, 2)
    out["wall_s"] = round(wall, 3)
    return out


def bench_simulate(service, histories, iters: int) -> dict:
    single: list[float] = []
    loop: list[float] = []
    items = list(histories.items())
    for i in range(iters):
        cid, hist = items[i % len(items)]
        t0 = time.perf_counter()
        service.simulate_relief(hist, METHODS[0])
        single.append((time.perf_counter() - t0) * 1000.0)
        # Strategist node: one simulate_relief per eligible method.
        t0 = time.perf_counter()
        for method in METHODS:
            service.simulate_relief(hist, method)
        loop.append((time.perf_counter() - t0) * 1000.0)
    return {"single_method": stats(single), "strategist_3_methods": stats(loop)}


def bench_microbatch(service, histories, sizes, iters: int) -> list[dict]:
    """Batched pass throughput at several batch sizes vs sequential per-item."""
    items = list(histories.items())
    jobs = [
        {"hist_df": hist, "overrides": {}, "customer_id": cid,
         "observation_week": None, "explain_seq": False}
        for cid, hist in items
    ]
    out = []
    for size in sizes:
        # Repeat the customer set until the batch is `size` big.
        batch = [dict(j) for j in (jobs * (size // len(jobs) + 1))[:size]]
        times: list[float] = []
        for _ in range(iters):
            t0 = time.perf_counter()
            results = service.score_raw_batch(batch)
            wall = (time.perf_counter() - t0) * 1000.0
            if any(isinstance(r, Exception) for r in results):
                raise SystemExit("batch run returned per-item failure")
            times.append(wall)
        s = stats(times)
        s["batch_size"] = size
        s["throughput_per_s"] = round(size * iters / sum(times) * 1000.0, 1)
        out.append(s)
    return out


def bench_policy(iters: int) -> dict:
    t0 = time.perf_counter()
    for _ in range(iters):
        PolicyEngine.eligible_methods(
            risk_tier=RiskTier.HIGH,
            product_type=ProductType.PERSONAL_LOAN,
            account_vintage_months=17,
            missed_emi_count_rolling=2,
        )
    wall = time.perf_counter() - t0
    return {"iters": iters, "wall_s": round(wall, 4),
            "throughput_per_s": round(iters / wall, 1)}


def main() -> None:
    ap = argparse.ArgumentParser()
    ap.add_argument("--iters", type=int, default=60)
    ap.add_argument("--thread-total", type=int, default=48)
    ap.add_argument("--json")
    args = ap.parse_args()

    service = ScorerService()
    histories = load_histories()
    if not histories:
        raise SystemExit("no histories found")

    # Warm-up: artifact load, torch kernel selection, first-score JIT.
    for cid, hist in histories.items():
        service.score_raw(hist, explain_seq=False, customer_id=cid)
        service.score_raw(hist, explain_seq=True, customer_id=cid)

    report = {
        "customers": list(histories),
        "seq_len": len(next(iter(histories.values()))),
        "sequential_explain_off": bench_sequential(service, histories, False, args.iters),
        "sequential_explain_on": bench_sequential(service, histories, True, args.iters),
        "thread_scaling": [bench_threads(service, histories, w, args.thread_total)
                           for w in (1, 2, 4, 8)],
        "microbatch": bench_microbatch(service, histories, (1, 8, 32),
                                       max(20, args.iters // 2)),
        "simulate_relief": bench_simulate(service, histories, max(10, args.iters // 3)),
        "policy_gate": bench_policy(20000),
    }
    print(json.dumps(report, indent=2))
    if args.json:
        with open(args.json, "w", encoding="utf-8") as fh:
            json.dump(report, fh, indent=2)


if __name__ == "__main__":
    main()
