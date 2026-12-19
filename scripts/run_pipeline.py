"""One-command, zero-Docker streaming Medallion pipeline runner.

Runs the complete PulseStream architecture locally using pure Python + SQLite:
  1. Event Producer (clickstream + market ticks + chaos injection)
  2. LocalTopicBroker (append-only, offset-addressable SQLite WAL broker)
  3. Bronze layer (raw JSONL audit files partitioned by ingestion date)
  4. Silver layer (strict schema enforcement, 10m watermark, dedup, DLQ)
  5. Gold layer (5-minute tumbling windows: KPIs, OHLCV/VWAP, DLQ summary)
  6. SQLiteWarehouse (idempotent ON CONFLICT DO UPDATE upserts + checkpoints)
"""

from __future__ import annotations

import argparse
import json
import logging
import signal
import time
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

from broker.local_broker import LocalTopicBroker
from config.settings import load_settings
from producer.stream_producer import EventGenerator
from scripts.run_local_demo import (
    aggregate_clickstream_gold,
    aggregate_dlq_summary,
    aggregate_market_gold,
    process_silver_stream,
)
from warehouse.sqlite_store import SQLiteWarehouse

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s | %(levelname)-7s | %(name)s | %(message)s",
)
logger = logging.getLogger("pulsestream.pipeline")


def _append_jsonl(path: Path, rows: list[dict[str, Any]]) -> None:
    if not rows:
        return
    path.parent.mkdir(parents=True, exist_ok=True)
    with path.open("a", encoding="utf-8") as fh:
        for row in rows:
            serializable = {
                k: (v.isoformat() if isinstance(v, datetime) else v)
                for k, v in row.items()
            }
            fh.write(json.dumps(serializable) + "\n")


def _run_micro_batch(
    broker: LocalTopicBroker,
    warehouse: SQLiteWarehouse,
    generator: EventGenerator,
    data_dir: Path,
    clickstream_topic: str,
    market_topic: str,
    events_per_batch: int,
    silver_click_state: list[dict[str, Any]],
    silver_market_state: list[dict[str, Any]],
    dlq_state: list[dict[str, Any]],
) -> dict[str, int]:
    now = datetime.now(timezone.utc)
    date_part = now.strftime("%Y-%m-%d")

    # 1. Produce into local durable topic broker
    to_publish: list[tuple[str, str, str, datetime | None]] = []
    for i in range(events_per_batch):
        if i % 2 == 0:
            key, payload, _ = generator.next_clickstream(now=now)
            to_publish.append((clickstream_topic, key, payload, now))
        else:
            key, payload, _ = generator.next_market(now=now)
            to_publish.append((market_topic, key, payload, now))
    broker.publish_batch(to_publish)

    # 2. Consume from checkpointed offsets -> Bronze layer
    click_offset = warehouse.get_checkpoint(f"bronze:{clickstream_topic}")
    market_offset = warehouse.get_checkpoint(f"bronze:{market_topic}")

    click_msgs = broker.poll(clickstream_topic, after_offset=click_offset, limit=events_per_batch * 2)
    market_msgs = broker.poll(market_topic, after_offset=market_offset, limit=events_per_batch * 2)

    bronze_click_rows = [
        {
            "topic": m.topic,
            "offset": m.offset,
            "key": m.key,
            "raw_payload": m.payload,
            "published_at": m.published_at,
        }
        for m in click_msgs
    ]
    bronze_market_rows = [
        {
            "topic": m.topic,
            "offset": m.offset,
            "key": m.key,
            "raw_payload": m.payload,
            "published_at": m.published_at,
        }
        for m in market_msgs
    ]
    _append_jsonl(data_dir / "bronze" / "clickstream" / f"date={date_part}" / "events.jsonl", bronze_click_rows)
    _append_jsonl(data_dir / "bronze" / "market" / f"date={date_part}" / "events.jsonl", bronze_market_rows)

    # 3. Silver cleaning (strict schema + watermark + dedup + DLQ quarantine)
    raw_click = [(m.payload, datetime.fromisoformat(m.published_at)) for m in click_msgs]
    raw_market = [(m.payload, datetime.fromisoformat(m.published_at)) for m in market_msgs]

    new_silver_click, new_dlq_click, dup_c, late_c = process_silver_stream(raw_click, "clickstream")
    new_silver_market, new_dlq_market, dup_m, late_m = process_silver_stream(raw_market, "market")
    new_dlq = new_dlq_click + new_dlq_market

    _append_jsonl(data_dir / "silver" / "clickstream" / f"date={date_part}" / "events.jsonl", new_silver_click)
    _append_jsonl(data_dir / "silver" / "market" / f"date={date_part}" / "events.jsonl", new_silver_market)
    _append_jsonl(data_dir / "dlq" / f"date={date_part}" / "dlq.jsonl", new_dlq)

    # 4. Gold 5-minute tumbling window aggregations -> idempotent SQLite warehouse upsert
    silver_click_state.extend(new_silver_click)
    silver_market_state.extend(new_silver_market)
    dlq_state.extend(new_dlq)

    gold_click = aggregate_clickstream_gold(silver_click_state, window_minutes=5)
    gold_market = aggregate_market_gold(silver_market_state, window_minutes=5)
    gold_dlq = aggregate_dlq_summary(dlq_state, window_minutes=5)

    warehouse.upsert_clickstream_gold(gold_click)
    warehouse.upsert_market_gold(gold_market)
    warehouse.upsert_dlq_summary_gold(gold_dlq)

    # 5. Commit consumer offsets ONLY after Silver + Gold succeed
    if click_msgs:
        warehouse.set_checkpoint(f"bronze:{clickstream_topic}", click_msgs[-1].offset)
    if market_msgs:
        warehouse.set_checkpoint(f"bronze:{market_topic}", market_msgs[-1].offset)

    return {
        "bronze_ingested": len(click_msgs) + len(market_msgs),
        "silver_valid": len(new_silver_click) + len(new_silver_market),
        "dlq_quarantined": len(new_dlq),
        "duplicate_drops": dup_c + dup_m,
        "late_drops": late_c + late_m,
        "gold_click_rows": len(gold_click),
        "gold_market_rows": len(gold_market),
    }


def run_pipeline(
    events_per_batch: int = 50,
    interval_seconds: float = 2.0,
    max_batches: int | None = None,
    data_dir: Path | None = None,
    reset: bool = False,
) -> dict[str, int]:
    settings = load_settings()
    base_dir = data_dir or settings.data_dir
    warehouse_dir = base_dir / "warehouse"
    broker_db = warehouse_dir / "broker.db"
    warehouse_db = warehouse_dir / "pulsestream.db"

    if reset:
        for db in (broker_db, warehouse_db):
            for suffix in ("", "-wal", "-shm"):
                p = Path(str(db) + suffix)
                if p.exists():
                    p.unlink()

    broker = LocalTopicBroker(broker_db)
    warehouse = SQLiteWarehouse(warehouse_db)
    generator = EventGenerator(
        duplicate_rate=settings.duplicate_rate,
        late_event_rate=settings.late_event_rate,
        malformed_rate=settings.malformed_rate,
    )

    stop = False

    def _stop(_sig, _frame) -> None:
        nonlocal stop
        stop = True

    signal.signal(signal.SIGINT, _stop)
    signal.signal(signal.SIGTERM, _stop)

    silver_click_state: list[dict[str, Any]] = []
    silver_market_state: list[dict[str, Any]] = []
    dlq_state: list[dict[str, Any]] = []

    totals = {
        "batches": 0,
        "bronze_ingested": 0,
        "silver_valid": 0,
        "dlq_quarantined": 0,
        "duplicate_drops": 0,
        "late_drops": 0,
        "gold_click_rows": 0,
        "gold_market_rows": 0,
    }

    logger.info(
        "Starting local Docker-free pipeline (broker=%s, warehouse=%s)",
        broker_db,
        warehouse_db,
    )

    while not stop and (max_batches is None or totals["batches"] < max_batches):
        batch_stats = _run_micro_batch(
            broker=broker,
            warehouse=warehouse,
            generator=generator,
            data_dir=base_dir,
            clickstream_topic=settings.clickstream_topic,
            market_topic=settings.market_topic,
            events_per_batch=events_per_batch,
            silver_click_state=silver_click_state,
            silver_market_state=silver_market_state,
            dlq_state=dlq_state,
        )
        totals["batches"] += 1
        for k in ("bronze_ingested", "silver_valid", "dlq_quarantined", "duplicate_drops", "late_drops"):
            totals[k] += batch_stats[k]
        totals["gold_click_rows"] = batch_stats["gold_click_rows"]
        totals["gold_market_rows"] = batch_stats["gold_market_rows"]

        logger.info(
            "Batch %d | bronze=%d silver=%d dlq=%d dup=%d late=%d | gold_click=%d gold_market=%d",
            totals["batches"],
            batch_stats["bronze_ingested"],
            batch_stats["silver_valid"],
            batch_stats["dlq_quarantined"],
            batch_stats["duplicate_drops"],
            batch_stats["late_drops"],
            batch_stats["gold_click_rows"],
            batch_stats["gold_market_rows"],
        )

        if max_batches is None or totals["batches"] < max_batches:
            time.sleep(interval_seconds)

    logger.info("Pipeline stopped cleanly. Totals: %s", totals)
    return totals


def main() -> None:
    parser = argparse.ArgumentParser(description="Run PulseStream locally without Docker")
    parser.add_argument("--batch-size", type=int, default=50, help="Events generated per micro-batch")
    parser.add_argument("--interval", type=float, default=2.0, help="Seconds between micro-batches")
    parser.add_argument("--batches", type=int, default=None, help="Stop after N batches (default: continuous)")
    parser.add_argument("--data-dir", type=Path, default=None, help="Override data directory")
    parser.add_argument("--reset", action="store_true", help="Reset local broker and warehouse databases")
    args = parser.parse_args()
    run_pipeline(
        events_per_batch=args.batch_size,
        interval_seconds=args.interval,
        max_batches=args.batches,
        data_dir=args.data_dir,
        reset=args.reset,
    )


if __name__ == "__main__":
    main()
