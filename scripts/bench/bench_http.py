"""HTTP load benchmark against a running stack (aiohttp, fixed concurrency).

    docker run --rm --network early-signal_predelinquency_net \
        -e PYTHONPATH=/app -v "$PWD/scripts/bench:/bench:ro" \
        earlysignal-backend:latest python /bench/bench_http.py --base http://api:8000

Measures p50/p95/p99 + RPS at several concurrency levels for:
  health (transport floor), dashboard stats (SQL), customer list (SQL),
  journey (SQL + Cassandra), what-if POST (SQL + 2 EWS scoring passes).
"""
from __future__ import annotations

import argparse
import asyncio
import json
import os
import statistics
import time

import aiohttp

LEVELS = (1, 4, 16, 32, 64, 128)


def pct(values, p):
    xs = sorted(values)
    if not xs:
        return 0.0
    k = (len(xs) - 1) * p / 100.0
    lo = int(k)
    hi = min(lo + 1, len(xs) - 1)
    return xs[lo] + (xs[hi] - xs[lo]) * (k - lo)


def stats(values):
    return {
        "n": len(values),
        "p50_ms": round(pct(values, 50), 2),
        "p95_ms": round(pct(values, 95), 2),
        "p99_ms": round(pct(values, 99), 2),
        "mean_ms": round(statistics.fmean(values), 2),
        "max_ms": round(max(values), 2),
    }


async def login(session: aiohttp.ClientSession, base: str) -> str:
    body = {"email": os.environ.get("BENCH_EMAIL", "analyst@earlysignal.local"),
            "password": os.environ.get("BENCH_PASSWORD", "EarlySignal!123")}
    async with session.post(f"{base}/api/auth/login", json=body) as r:
        r.raise_for_status()
        return (await r.json())["access_token"]


async def pick_customer(session, base, token) -> str:
    async with session.get(f"{base}/api/customers?limit=1",
                           headers={"Authorization": f"Bearer {token}"}) as r:
        r.raise_for_status()
        items = (await r.json()).get("items") or []
    return items[0]["customer_id"] if items else "C00001"


async def one_request(session, url, headers, payload):
    t0 = time.perf_counter()
    if payload is None:
        async with session.get(url, headers=headers) as r:
            await r.read()
            code = r.status
    else:
        async with session.post(url, headers=headers, json=payload) as r:
            await r.read()
            code = r.status
    return code, (time.perf_counter() - t0) * 1000.0


async def run_level(session, url, headers, payload, concurrency, total):
    sem = asyncio.Semaphore(concurrency)
    codes: list[int] = []
    times: list[float] = []

    async def worker():
        async with sem:
            code, ms = await one_request(session, url, headers, payload)
            codes.append(code)
            times.append(ms)

    t0 = time.perf_counter()
    await asyncio.gather(*(worker() for _ in range(total)))
    wall = time.perf_counter() - t0
    out = stats(times)
    out["concurrency"] = concurrency
    out["throughput_per_s"] = round(total / wall, 2)
    out["errors"] = sum(1 for c in codes if c >= 400)
    return out


async def bench_endpoint(session, name, url, headers, payload, total_per_level):
    results = {}
    for level in LEVELS:
        results[str(level)] = await run_level(session, url, headers, payload,
                                              level, total_per_level)
    return {"endpoint": name, "levels": results}


async def main() -> None:
    ap = argparse.ArgumentParser()
    ap.add_argument("--base", default="http://api:8000")
    ap.add_argument("--total", type=int, default=80,
                    help="requests per concurrency level")
    ap.add_argument("--json")
    args = ap.parse_args()

    timeout = aiohttp.ClientTimeout(total=120)
    connector = aiohttp.TCPConnector(limit=0)
    async with aiohttp.ClientSession(timeout=timeout, connector=connector) as session:
        token = await login(session, args.base)
        headers = {"Authorization": f"Bearer {token}"}
        cid = await pick_customer(session, args.base, token)

        endpoints = [
            ("health", f"{args.base}/api/health", None),
            ("dashboard_stats", f"{args.base}/api/dashboard/stats", None),
            ("customers_list", f"{args.base}/api/customers?limit=20", None),
            ("customer_journey", f"{args.base}/api/customers/{cid}/journey", None),
            ("what_if", f"{args.base}/api/customers/{cid}/score/what-if",
             {"overrides": {"emi_amount_inr": 25000.0}, "explain_seq": False}),
        ]

        report = {"base": args.base, "customer": cid, "endpoints": []}
        # Warm-up (connection pool + server-side caches).
        for name, url, payload in endpoints:
            await one_request(session, url, headers, payload)
        for name, url, payload in endpoints:
            report["endpoints"].append(
                await bench_endpoint(session, name, url, headers, payload, args.total))
            print(f"done {name}", flush=True)

    print(json.dumps(report, indent=2))
    if args.json:
        with open(args.json, "w", encoding="utf-8") as fh:
            json.dump(report, fh, indent=2)


if __name__ == "__main__":
    asyncio.run(main())
