"""Unit and smoke tests for PulseStream schemas, dedup, DLQ, and Gold windows."""

from __future__ import annotations

import json
from datetime import datetime, timedelta, timezone
from pathlib import Path

from producer.schemas import validate_clickstream_payload, validate_market_payload
from producer.stream_producer import EventGenerator
from scripts.run_local_demo import (
    aggregate_clickstream_gold,
    aggregate_market_gold,
    process_silver_stream,
    run_demo,
)


def _make_clickstream(
    event_id: str = "evt-1",
    ts: datetime | None = None,
    action: str = "purchase",
    price: float = 100.0,
    quantity: int = 2,
    user_id: str = "user-1",
    product_id: str = "PROD-101",
    category: str = "electronics",
) -> str:
    event_time = ts or datetime(2026, 1, 1, 12, 1, 0, tzinfo=timezone.utc)
    return json.dumps(
        {
            "event_id": event_id,
            "event_type": "clickstream",
            "timestamp": event_time.isoformat(),
            "user_id": user_id,
            "session_id": "sess-1",
            "product_id": product_id,
            "category": category,
            "action": action,
            "price": price,
            "quantity": quantity,
            "device": "desktop",
            "country": "US",
            "referrer": "organic",
            "schema_version": 1,
        }
    )


def _make_market(
    event_id: str = "mkt-1",
    ts: datetime | None = None,
    symbol: str = "AAPL",
    price: float = 190.0,
    volume: float = 10.0,
    bid: float = 189.9,
    ask: float = 190.1,
) -> str:
    event_time = ts or datetime(2026, 1, 1, 12, 1, 0, tzinfo=timezone.utc)
    return json.dumps(
        {
            "event_id": event_id,
            "event_type": "market",
            "timestamp": event_time.isoformat(),
            "symbol": symbol,
            "exchange": "NASDAQ",
            "price": price,
            "volume": volume,
            "bid": bid,
            "ask": ask,
            "side": "buy",
            "schema_version": 1,
        }
    )


def test_validate_clickstream_valid():
    event, err = validate_clickstream_payload(_make_clickstream())
    assert err is None
    assert event is not None
    assert event["event_id"] == "evt-1"
    assert event["action"] == "purchase"
    assert event["price"] == 100.0
    assert event["quantity"] == 2


def test_validate_clickstream_rejects_corrupt_and_invalid():
    assert validate_clickstream_payload("{broken")[1] == "malformed_json"
    assert validate_clickstream_payload(_make_clickstream(price=-5.0))[1] == "invalid_price"
    assert validate_clickstream_payload(_make_clickstream(action="teleport"))[1] == "invalid_action"

    missing = json.loads(_make_clickstream())
    del missing["user_id"]
    assert validate_clickstream_payload(json.dumps(missing))[1] == "missing_or_invalid_user_id"


def test_validate_market_valid_and_rejects_bad_spread():
    event, err = validate_market_payload(_make_market())
    assert err is None
    assert event is not None
    assert event["symbol"] == "AAPL"

    _, err_spread = validate_market_payload(_make_market(bid=191.0, ask=190.0))
    assert err_spread == "invalid_ask_spread"

    _, err_vol = validate_market_payload(_make_market(volume=0.0))
    assert err_vol == "invalid_volume"


def test_silver_dedup_dlq_and_watermark():
    base = datetime(2026, 1, 1, 12, 20, 0, tzinfo=timezone.utc)
    records = [
        (_make_clickstream(event_id="e-1", ts=base), base),
        (_make_clickstream(event_id="e-1", ts=base), base),  # duplicate
        ("{not-json", base),  # DLQ
        (_make_clickstream(event_id="e-late-ok", ts=base - timedelta(minutes=8)), base),  # within 10m watermark
        (_make_clickstream(event_id="e-too-late", ts=base - timedelta(minutes=15)), base),  # dropped by watermark
    ]

    silver, dlq, dup_drops, late_drops = process_silver_stream(records, "clickstream", watermark_minutes=10)
    assert len(silver) == 2
    assert {e["event_id"] for e in silver} == {"e-1", "e-late-ok"}
    assert len(dlq) == 1
    assert dlq[0]["error_reason"] == "malformed_json"
    assert dup_drops == 1
    assert late_drops == 1


def test_gold_clickstream_5m_aggregation():
    t0 = datetime(2026, 1, 1, 12, 0, 10, tzinfo=timezone.utc)
    raw = [
        (_make_clickstream(event_id="e-1", ts=t0, action="view", price=50.0, quantity=1, user_id="u1"), t0),
        (_make_clickstream(event_id="e-2", ts=t0, action="view", price=50.0, quantity=1, user_id="u2"), t0),
        (_make_clickstream(event_id="e-3", ts=t0, action="purchase", price=50.0, quantity=2, user_id="u1"), t0),
    ]
    silver, dlq, _, _ = process_silver_stream(raw, "clickstream")
    assert not dlq
    gold = aggregate_clickstream_gold(silver, window_minutes=5)
    assert len(gold) == 1
    row = gold[0]
    assert row["window_start"] == "2026-01-01T12:00:00+00:00"
    assert row["window_end"] == "2026-01-01T12:05:00+00:00"
    assert row["total_events"] == 3
    assert row["view_count"] == 2
    assert row["purchase_count"] == 1
    assert row["unique_users"] == 2
    assert row["gross_revenue"] == 100.0
    assert row["conversion_rate"] == 0.5


def test_gold_market_ohlcv_and_vwap():
    t0 = datetime(2026, 1, 1, 12, 0, 5, tzinfo=timezone.utc)
    raw = [
        (_make_market(event_id="m-1", ts=t0, price=100.0, volume=10.0), t0),
        (_make_market(event_id="m-2", ts=t0 + timedelta(seconds=30), price=110.0, volume=10.0), t0),
        (_make_market(event_id="m-3", ts=t0 + timedelta(seconds=60), price=95.0, volume=20.0), t0),
    ]
    silver, dlq, _, _ = process_silver_stream(raw, "market")
    assert not dlq
    gold = aggregate_market_gold(silver, window_minutes=5)
    assert len(gold) == 1
    row = gold[0]
    assert row["open_price"] == 100.0
    assert row["high_price"] == 110.0
    assert row["low_price"] == 95.0
    assert row["close_price"] == 95.0
    assert row["total_volume"] == 40.0
    # VWAP = (100*10 + 110*10 + 95*20) / 40 = 4000 / 40 = 100.0
    assert row["vwap"] == 100.0


def test_event_generator_emits_mixed_tags():
    gen = EventGenerator(duplicate_rate=0.2, late_event_rate=0.2, malformed_rate=0.2, seed=123)
    tags = {gen.next_clickstream()[2] for _ in range(100)}
    assert "valid" in tags
    assert "malformed" in tags


def test_end_to_end_local_demo_smoke(tmp_path: Path):
    summary = run_demo(num_events=120, output_dir=tmp_path)
    assert summary["bronze_events"] == 120
    assert summary["silver_clickstream"] > 0
    assert summary["silver_market"] > 0
    assert (tmp_path / "gold_clickstream_5m.json").exists()
    assert (tmp_path / "gold_market_ohlcv_5m.json").exists()
    assert (tmp_path / "gold_dlq_summary_5m.json").exists()


def test_local_topic_broker_offsets_and_replay(tmp_path: Path):
    from broker.local_broker import LocalTopicBroker

    broker = LocalTopicBroker(tmp_path / "broker.db")
    off1 = broker.publish("clickstream.raw", "PROD-101", '{"id": 1}')
    off2 = broker.publish("clickstream.raw", "PROD-102", '{"id": 2}')
    broker.publish("market.raw", "AAPL", '{"id": 3}')

    assert off2 > off1
    assert broker.count("clickstream.raw") == 2
    assert broker.count("market.raw") == 1

    # Replay from offset 0 returns all messages for topic
    all_click = broker.poll("clickstream.raw", after_offset=0)
    assert len(all_click) == 2

    # Polling after off1 returns only off2
    after_first = broker.poll("clickstream.raw", after_offset=off1)
    assert len(after_first) == 1
    assert after_first[0].offset == off2


def test_sqlite_warehouse_idempotent_upsert_and_checkpoint(tmp_path: Path):
    from warehouse.sqlite_store import SQLiteWarehouse

    store = SQLiteWarehouse(tmp_path / "pulsestream.db")
    store.set_checkpoint("bronze:clickstream.raw", 42)
    assert store.get_checkpoint("bronze:clickstream.raw") == 42
    assert store.get_checkpoint("bronze:missing") == 0

    row = {
        "window_start": "2026-01-01T12:00:00+00:00",
        "window_end": "2026-01-01T12:05:00+00:00",
        "product_id": "PROD-101",
        "category": "electronics",
        "total_events": 3,
        "view_count": 2,
        "add_to_cart_count": 0,
        "purchase_count": 1,
        "unique_users": 2,
        "gross_revenue": 100.0,
        "avg_price": 50.0,
        "conversion_rate": 0.5,
        "avg_latency_ms": 12.0,
    }
    store.upsert_clickstream_gold([row])
    updated = dict(row, total_events=5, gross_revenue=250.0)
    store.upsert_clickstream_gold([updated])

    rows = store.query_table("gold_clickstream_5m", "window_end DESC")
    assert len(rows) == 1
    assert rows[0]["total_events"] == 5
    assert rows[0]["gross_revenue"] == 250.0


def test_zero_docker_streaming_pipeline_end_to_end(tmp_path: Path):
    from scripts.run_pipeline import run_pipeline
    from warehouse.sqlite_store import SQLiteWarehouse

    totals = run_pipeline(
        events_per_batch=40,
        interval_seconds=0.0,
        max_batches=3,
        data_dir=tmp_path,
        reset=True,
    )
    assert totals["batches"] == 3
    assert totals["bronze_ingested"] == 120
    assert totals["silver_valid"] > 0

    store = SQLiteWarehouse(tmp_path / "warehouse" / "pulsestream.db")
    assert store.get_checkpoint("bronze:clickstream.raw") > 0
    assert store.get_checkpoint("bronze:market.raw") > 0
    assert len(store.query_table("gold_clickstream_5m", "window_end DESC")) > 0
    assert len(store.query_table("gold_market_ohlcv_5m", "window_end DESC")) > 0
