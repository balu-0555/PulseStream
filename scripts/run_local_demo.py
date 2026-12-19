"""Pure-Python Medallion pipeline simulator for local testing without Docker.

Exercises the exact same schema validators, watermark late-data filter,
event_id deduplication, DLQ quarantine, and 5-minute tumbling window math
(clickstream funnel + market OHLCV + VWAP) as the PySpark jobs.
"""

from __future__ import annotations

import argparse
import json
from collections import defaultdict
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Any

from producer.schemas import validate_clickstream_payload, validate_market_payload
from producer.stream_producer import EventGenerator


def floor_window(dt: datetime, window_minutes: int = 5) -> tuple[datetime, datetime]:
    """Return ``(window_start, window_end)`` UTC tumbling window boundaries."""
    utc = dt.astimezone(timezone.utc)
    minute = (utc.minute // window_minutes) * window_minutes
    start = utc.replace(minute=minute, second=0, microsecond=0)
    end = start + timedelta(minutes=window_minutes)
    return start, end


def process_silver_stream(
    raw_records: list[tuple[str, datetime]],
    stream_name: str,
    watermark_minutes: int = 10,
) -> tuple[list[dict[str, Any]], list[dict[str, Any]], int, int]:
    """Validate, route corrupt records to DLQ, watermark-filter, and deduplicate.

    Returns ``(silver_events, dlq_records, duplicate_drops, late_drops)``.
    """
    validator = validate_clickstream_payload if stream_name == "clickstream" else validate_market_payload
    seen_ids: set[str] = set()
    max_event_ts: datetime | None = None

    silver: list[dict[str, Any]] = []
    dlq: list[dict[str, Any]] = []
    duplicate_drops = 0
    late_drops = 0

    for raw_payload, ingested_at in raw_records:
        event, error_reason = validator(raw_payload)
        if error_reason is not None or event is None:
            dlq.append(
                {
                    "stream_name": stream_name,
                    "error_reason": error_reason or "unknown_error",
                    "raw_payload": raw_payload,
                    "quarantined_at": ingested_at.isoformat(),
                }
            )
            continue

        event_ts: datetime = event["event_ts"]
        if max_event_ts is not None:
            watermark_cutoff = max_event_ts - timedelta(minutes=watermark_minutes)
            if event_ts < watermark_cutoff:
                late_drops += 1
                continue

        if max_event_ts is None or event_ts > max_event_ts:
            max_event_ts = event_ts

        if event["event_id"] in seen_ids:
            duplicate_drops += 1
            continue

        seen_ids.add(event["event_id"])
        event["ingested_at"] = ingested_at.isoformat()
        event["latency_ms"] = round(max(0.0, (ingested_at - event_ts).total_seconds() * 1000.0), 2)
        silver.append(event)

    return silver, dlq, duplicate_drops, late_drops


def aggregate_clickstream_gold(
    silver_events: list[dict[str, Any]],
    window_minutes: int = 5,
) -> list[dict[str, Any]]:
    """Compute 5-minute tumbling window clickstream metrics per product & category."""
    groups: dict[tuple[datetime, datetime, str, str], list[dict[str, Any]]] = defaultdict(list)
    for ev in silver_events:
        w_start, w_end = floor_window(ev["event_ts"], window_minutes)
        groups[(w_start, w_end, ev["product_id"], ev["category"])].append(ev)

    results: list[dict[str, Any]] = []
    for (w_start, w_end, product_id, category), items in sorted(groups.items()):
        views = sum(1 for e in items if e["action"] == "view")
        carts = sum(1 for e in items if e["action"] == "add_to_cart")
        purchases = sum(1 for e in items if e["action"] == "purchase")
        revenue = sum(e["price"] * e["quantity"] for e in items if e["action"] == "purchase")
        avg_price = sum(e["price"] for e in items) / len(items)
        avg_latency = sum(e.get("latency_ms", 0.0) for e in items) / len(items)
        unique_users = len({e["user_id"] for e in items})
        results.append(
            {
                "window_start": w_start.isoformat(),
                "window_end": w_end.isoformat(),
                "product_id": product_id,
                "category": category,
                "total_events": len(items),
                "view_count": views,
                "add_to_cart_count": carts,
                "purchase_count": purchases,
                "unique_users": unique_users,
                "gross_revenue": round(revenue, 2),
                "avg_price": round(avg_price, 2),
                "conversion_rate": round(purchases / views, 4) if views > 0 else 0.0,
                "avg_latency_ms": round(avg_latency, 2),
            }
        )
    return results


def aggregate_market_gold(
    silver_events: list[dict[str, Any]],
    window_minutes: int = 5,
) -> list[dict[str, Any]]:
    """Compute 5-minute OHLCV candles, VWAP, and average spread per symbol."""
    groups: dict[tuple[datetime, datetime, str, str], list[dict[str, Any]]] = defaultdict(list)
    for ev in silver_events:
        w_start, w_end = floor_window(ev["event_ts"], window_minutes)
        groups[(w_start, w_end, ev["symbol"], ev["exchange"])].append(ev)

    results: list[dict[str, Any]] = []
    for (w_start, w_end, symbol, exchange), items in sorted(groups.items()):
        ordered = sorted(items, key=lambda e: e["event_ts"])
        total_vol = sum(e["volume"] for e in ordered)
        vwap = sum(e["price"] * e["volume"] for e in ordered) / total_vol if total_vol > 0 else 0.0
        avg_spread = sum(e["ask"] - e["bid"] for e in ordered) / len(ordered)
        avg_latency = sum(e.get("latency_ms", 0.0) for e in ordered) / len(ordered)
        results.append(
            {
                "window_start": w_start.isoformat(),
                "window_end": w_end.isoformat(),
                "symbol": symbol,
                "exchange": exchange,
                "open_price": round(ordered[0]["price"], 4),
                "high_price": round(max(e["price"] for e in ordered), 4),
                "low_price": round(min(e["price"] for e in ordered), 4),
                "close_price": round(ordered[-1]["price"], 4),
                "vwap": round(vwap, 4),
                "total_volume": round(total_vol, 4),
                "trade_count": len(ordered),
                "avg_spread": round(avg_spread, 4),
                "avg_latency_ms": round(avg_latency, 2),
            }
        )
    return results


def aggregate_dlq_summary(
    dlq_records: list[dict[str, Any]],
    window_minutes: int = 5,
) -> list[dict[str, Any]]:
    counts: dict[tuple[datetime, datetime, str, str], int] = defaultdict(int)
    for rec in dlq_records:
        dt = datetime.fromisoformat(rec["quarantined_at"])
        w_start, w_end = floor_window(dt, window_minutes)
        counts[(w_start, w_end, rec["stream_name"], rec["error_reason"])] += 1

    return [
        {
            "window_start": w_start.isoformat(),
            "window_end": w_end.isoformat(),
            "stream_name": stream_name,
            "error_reason": error_reason,
            "error_count": count,
        }
        for (w_start, w_end, stream_name, error_reason), count in sorted(counts.items())
    ]


def run_demo(num_events: int = 400, output_dir: Path = Path("data/local_demo")) -> dict[str, Any]:
    gen = EventGenerator(duplicate_rate=0.08, late_event_rate=0.10, malformed_rate=0.06, seed=42)
    base_time = datetime.now(timezone.utc)

    raw_click: list[tuple[str, datetime]] = []
    raw_market: list[tuple[str, datetime]] = []

    for i in range(num_events):
        tick_time = base_time + timedelta(seconds=i * 2)
        if i % 2 == 0:
            _, payload, _ = gen.next_clickstream(now=tick_time)
            raw_click.append((payload, tick_time))
        else:
            _, payload, _ = gen.next_market(now=tick_time)
            raw_market.append((payload, tick_time))

    silver_click, dlq_click, dup_click, late_click = process_silver_stream(raw_click, "clickstream")
    silver_market, dlq_market, dup_market, late_market = process_silver_stream(raw_market, "market")

    gold_click = aggregate_clickstream_gold(silver_click)
    gold_market = aggregate_market_gold(silver_market)
    gold_dlq = aggregate_dlq_summary(dlq_click + dlq_market)

    output_dir.mkdir(parents=True, exist_ok=True)
    (output_dir / "gold_clickstream_5m.json").write_text(json.dumps(gold_click, indent=2), encoding="utf-8")
    (output_dir / "gold_market_ohlcv_5m.json").write_text(json.dumps(gold_market, indent=2), encoding="utf-8")
    (output_dir / "gold_dlq_summary_5m.json").write_text(json.dumps(gold_dlq, indent=2), encoding="utf-8")

    summary = {
        "bronze_events": len(raw_click) + len(raw_market),
        "silver_clickstream": len(silver_click),
        "silver_market": len(silver_market),
        "dlq_quarantined": len(dlq_click) + len(dlq_market),
        "duplicate_drops": dup_click + dup_market,
        "late_watermark_drops": late_click + late_market,
        "gold_clickstream_rows": len(gold_click),
        "gold_market_rows": len(gold_market),
        "gold_dlq_rows": len(gold_dlq),
        "output_dir": str(output_dir),
    }
    print(json.dumps(summary, indent=2))
    return summary


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description="Run local PulseStream Medallion demo")
    parser.add_argument("--events", type=int, default=400, help="Total events to simulate")
    parser.add_argument("--output-dir", type=Path, default=Path("data/local_demo"))
    args = parser.parse_args()
    run_demo(num_events=args.events, output_dir=args.output_dir)
