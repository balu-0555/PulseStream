"""Lightweight throughput & latency benchmark for PulseStream core stages."""

from __future__ import annotations

import argparse
import statistics
import time
from datetime import datetime, timedelta, timezone

from producer.stream_producer import EventGenerator
from scripts.run_local_demo import (
    aggregate_clickstream_gold,
    aggregate_market_gold,
    process_silver_stream,
)


def percentile(values: list[float], pct: float) -> float:
    if not values:
        return 0.0
    ordered = sorted(values)
    idx = min(len(ordered) - 1, max(0, int(round((pct / 100.0) * (len(ordered) - 1)))))
    return ordered[idx]


def run_benchmark(num_events: int = 5000) -> None:
    gen = EventGenerator(duplicate_rate=0.05, late_event_rate=0.05, malformed_rate=0.05, seed=7)
    base = datetime.now(timezone.utc)

    t0 = time.perf_counter()
    raw_click: list[tuple[str, datetime]] = []
    raw_market: list[tuple[str, datetime]] = []
    for i in range(num_events):
        now = base + timedelta(milliseconds=i * 100)
        if i % 2 == 0:
            _, payload, _ = gen.next_clickstream(now=now)
            raw_click.append((payload, now))
        else:
            _, payload, _ = gen.next_market(now=now)
            raw_market.append((payload, now))
    t_gen = time.perf_counter() - t0

    t1 = time.perf_counter()
    silver_click, dlq_click, dup_c, late_c = process_silver_stream(raw_click, "clickstream")
    silver_market, dlq_market, dup_m, late_m = process_silver_stream(raw_market, "market")
    t_silver = time.perf_counter() - t1

    t2 = time.perf_counter()
    gold_click = aggregate_clickstream_gold(silver_click)
    gold_market = aggregate_market_gold(silver_market)
    t_gold = time.perf_counter() - t2

    latencies = [e["latency_ms"] for e in silver_click + silver_market]

    print(f"PulseStream Benchmark ({num_events:,} events)")
    print("-" * 48)
    print(f"Producer generation : {t_gen:.3f}s ({num_events / t_gen:,.0f} events/sec)")
    print(f"Silver clean/dedup  : {t_silver:.3f}s ({num_events / t_silver:,.0f} events/sec)")
    print(f"Gold 5m aggregation : {t_gold:.3f}s ({len(gold_click) + len(gold_market):,} rows)")
    print(f"Valid Silver events : {len(silver_click) + len(silver_market):,}")
    print(f"DLQ quarantined     : {len(dlq_click) + len(dlq_market):,}")
    print(f"Duplicates dropped  : {dup_c + dup_m:,}")
    print(f"Late drops (>10m)   : {late_c + late_m:,}")
    if latencies:
        print(
            f"Simulated event lag : mean={statistics.mean(latencies):.1f}ms | "
            f"p50={percentile(latencies, 50):.1f}ms | "
            f"p95={percentile(latencies, 95):.1f}ms | "
            f"p99={percentile(latencies, 99):.1f}ms"
        )


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description="Benchmark PulseStream processing throughput")
    parser.add_argument("--events", type=int, default=5000)
    args = parser.parse_args()
    run_benchmark(num_events=args.events)
