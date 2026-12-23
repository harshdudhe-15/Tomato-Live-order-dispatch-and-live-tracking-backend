#!/usr/bin/env python3
"""Run repeatable Tomato Live evaluator stress benchmark (100 riders, 300 orders)."""

from __future__ import annotations

import argparse
import asyncio
import json
from pathlib import Path

from scripts.simulator import run_simulation


def main() -> None:
    parser = argparse.ArgumentParser(description="Benchmark Tomato Live evaluator workload.")
    parser.add_argument("--base-url", default="http://localhost:8000")
    parser.add_argument("--riders", type=int, default=100)
    parser.add_argument("--orders", type=int, default=300)
    parser.add_argument("--duration", type=float, default=120.0)
    parser.add_argument("--drain-seconds", type=float, default=90.0)
    parser.add_argument("--output", default="benchmark_results.json")
    args = parser.parse_args()

    ns = argparse.Namespace(
        base_url=args.base_url,
        riders=args.riders,
        orders=args.orders,
        restaurants=5,
        customers=50,
        rider_capacity=2,
        duration=args.duration,
        drain_seconds=args.drain_seconds,
        ping_interval=5.0,
        sse_subscribers=25,
        webhook_secret="whsec_aiopen_r2_test",
        ignore_offers=False,
        offline_riders=False,
        race_accept=True,
        duplicate_orders=True,
        duplicate_webhooks=True,
        forged_webhooks=True,
    )
    summary = asyncio.run(run_simulation(ns))
    Path(args.output).write_text(json.dumps(summary, indent=2), encoding="utf-8")
    print(json.dumps(summary, indent=2))


if __name__ == "__main__":
    main()
