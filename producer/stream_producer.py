"""Real-time event producer for PulseStream (Clickstream + Market Data).

Supports streaming into Apache Kafka or emitting to a local JSONL file / stdout
for testing without a running broker. Intentionally injects configurable edge
cases (duplicate event IDs, late-arriving timestamps, malformed JSON, and
schema violations) to validate pipeline resilience.
"""

from __future__ import annotations

import argparse
import collections
import json
import logging
import random
import signal
import sys
import time
import uuid
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Any

from config.settings import load_settings

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s | %(levelname)-7s | %(name)s | %(message)s",
)
logger = logging.getLogger("pulsestream.producer")

PRODUCT_CATALOG: list[tuple[str, str, float]] = [
    ("PROD-101", "electronics", 199.99),
    ("PROD-102", "electronics", 899.00),
    ("PROD-103", "apparel", 49.50),
    ("PROD-104", "apparel", 129.00),
    ("PROD-105", "home", 79.95),
    ("PROD-106", "books", 24.99),
    ("PROD-107", "fitness", 149.00),
    ("PROD-108", "beauty", 39.00),
]

ACTION_WEIGHTS = [
    ("view", 0.55),
    ("click", 0.22),
    ("add_to_cart", 0.13),
    ("remove_from_cart", 0.03),
    ("purchase", 0.07),
]

DEVICES = ["desktop", "mobile", "tablet"]
COUNTRIES = ["US", "IN", "GB", "DE", "CA", "SG", "AU"]
REFERRERS = ["organic", "paid_search", "social", "email", "direct"]

MARKET_SYMBOLS: dict[str, tuple[str, float]] = {
    "AAPL": ("NASDAQ", 189.50),
    "MSFT": ("NASDAQ", 418.20),
    "NVDA": ("NASDAQ", 132.40),
    "GOOGL": ("NASDAQ", 174.80),
    "BTC-USD": ("COINBASE", 68250.00),
    "ETH-USD": ("COINBASE", 3420.00),
}


def _weighted_choice(choices: list[tuple[str, float]], rng: random.Random) -> str:
    items, weights = zip(*choices)
    return rng.choices(items, weights=weights, k=1)[0]


class EventGenerator:
    """Stateful generator producing realistic clickstream & market events with chaos."""

    def __init__(
        self,
        duplicate_rate: float = 0.05,
        late_event_rate: float = 0.08,
        malformed_rate: float = 0.05,
        seed: int | None = None,
    ) -> None:
        self.duplicate_rate = duplicate_rate
        self.late_event_rate = late_event_rate
        self.malformed_rate = malformed_rate
        self._rng = random.Random(seed)
        self._prices = {sym: base for sym, (_, base) in MARKET_SYMBOLS.items()}
        self._recent_clickstream: collections.deque[str] = collections.deque(maxlen=200)
        self._recent_market: collections.deque[str] = collections.deque(maxlen=200)

    def _event_timestamp(self, now: datetime | None = None) -> tuple[str, bool]:
        base = now or datetime.now(timezone.utc)
        if self._rng.random() < self.late_event_rate:
            # 60% inside a 10-minute watermark, 40% beyond it to exercise watermark drops
            if self._rng.random() < 0.6:
                delay_seconds = self._rng.randint(30, 540)
            else:
                delay_seconds = self._rng.randint(660, 1500)
            return (base - timedelta(seconds=delay_seconds)).isoformat(), True
        return base.isoformat(), False

    def _malformed_clickstream(self, now: datetime) -> str:
        variant = self._rng.choice(
            [
                "{broken-json",
                json.dumps({"event_id": str(uuid.uuid4()), "price": -15.0, "action": "view"}),
                json.dumps(
                    {
                        "event_id": str(uuid.uuid4()),
                        "event_type": "clickstream",
                        "timestamp": now.isoformat(),
                        "user_id": "u-bad",
                        "session_id": "s-bad",
                        "product_id": "PROD-999",
                        "category": "electronics",
                        "action": "teleport",
                        "price": 19.99,
                        "quantity": 1,
                        "device": "desktop",
                        "schema_version": 1,
                    }
                ),
            ]
        )
        return variant

    def _malformed_market(self, now: datetime) -> str:
        variant = self._rng.choice(
            [
                '{"symbol":"BTC-USD","price":',
                json.dumps(
                    {
                        "event_id": str(uuid.uuid4()),
                        "event_type": "market",
                        "timestamp": now.isoformat(),
                        "symbol": "AAPL",
                        "exchange": "NASDAQ",
                        "price": -100.0,
                        "volume": 5.0,
                        "bid": 99.0,
                        "ask": 100.0,
                        "side": "buy",
                        "schema_version": 1,
                    }
                ),
                json.dumps(
                    {
                        "event_id": str(uuid.uuid4()),
                        "event_type": "market",
                        "timestamp": "not-a-timestamp",
                        "symbol": "ETH-USD",
                        "exchange": "COINBASE",
                        "price": 3400.0,
                        "volume": 2.0,
                        "bid": 3405.0,
                        "ask": 3399.0,
                        "side": "sell",
                        "schema_version": 1,
                    }
                ),
            ]
        )
        return variant

    def next_clickstream(self, now: datetime | None = None) -> tuple[str, str, str]:
        """Return ``(key, raw_json_payload, tag)`` for a clickstream event."""
        ts_now = now or datetime.now(timezone.utc)

        if self._recent_clickstream and self._rng.random() < self.duplicate_rate:
            dup_payload = self._rng.choice(list(self._recent_clickstream))
            return "dup-key", dup_payload, "duplicate"

        if self._rng.random() < self.malformed_rate:
            return "bad-key", self._malformed_clickstream(ts_now), "malformed"

        product_id, category, base_price = self._rng.choice(PRODUCT_CATALOG)
        action = _weighted_choice(ACTION_WEIGHTS, self._rng)
        event_ts, is_late = self._event_timestamp(ts_now)
        price = round(base_price * self._rng.uniform(0.92, 1.08), 2)
        user_id = f"user-{self._rng.randint(1000, 1250)}"
        event: dict[str, Any] = {
            "event_id": str(uuid.uuid4()),
            "event_type": "clickstream",
            "timestamp": event_ts,
            "user_id": user_id,
            "session_id": f"sess-{self._rng.randint(1, 5000):05d}",
            "product_id": product_id,
            "category": category,
            "action": action,
            "price": price,
            "quantity": self._rng.randint(1, 3) if action == "purchase" else 1,
            "device": self._rng.choice(DEVICES),
            "country": self._rng.choice(COUNTRIES),
            "referrer": self._rng.choice(REFERRERS),
            "schema_version": 1,
        }
        payload = json.dumps(event)
        self._recent_clickstream.append(payload)
        return product_id, payload, ("late" if is_late else "valid")

    def next_market(self, now: datetime | None = None) -> tuple[str, str, str]:
        """Return ``(key, raw_json_payload, tag)`` for a market tick event."""
        ts_now = now or datetime.now(timezone.utc)

        if self._recent_market and self._rng.random() < self.duplicate_rate:
            dup_payload = self._rng.choice(list(self._recent_market))
            return "dup-key", dup_payload, "duplicate"

        if self._rng.random() < self.malformed_rate:
            return "bad-key", self._malformed_market(ts_now), "malformed"

        symbol = self._rng.choice(list(MARKET_SYMBOLS.keys()))
        exchange, _ = MARKET_SYMBOLS[symbol]
        # Random-walk price tick
        pct_move = self._rng.gauss(0, 0.0025)
        new_price = max(0.01, self._prices[symbol] * (1.0 + pct_move))
        self._prices[symbol] = new_price

        spread = new_price * self._rng.uniform(0.0002, 0.0012)
        bid = round(new_price - spread / 2.0, 4)
        ask = round(new_price + spread / 2.0, 4)
        event_ts, is_late = self._event_timestamp(ts_now)

        event: dict[str, Any] = {
            "event_id": str(uuid.uuid4()),
            "event_type": "market",
            "timestamp": event_ts,
            "symbol": symbol,
            "exchange": exchange,
            "price": round(new_price, 4),
            "volume": round(self._rng.uniform(0.5, 150.0), 4),
            "bid": bid,
            "ask": ask,
            "side": self._rng.choice(["buy", "sell"]),
            "schema_version": 1,
        }
        payload = json.dumps(event)
        self._recent_market.append(payload)
        return symbol, payload, ("late" if is_late else "valid")


def _create_kafka_producer(bootstrap_servers: str):
    from kafka import KafkaProducer

    for attempt in range(1, 16):
        try:
            producer = KafkaProducer(
                bootstrap_servers=bootstrap_servers.split(","),
                key_serializer=lambda k: k.encode("utf-8"),
                value_serializer=lambda v: v.encode("utf-8"),
                acks="all",
                retries=5,
                linger_ms=10,
            )
            logger.info("Connected to Kafka at %s", bootstrap_servers)
            return producer
        except Exception as exc:
            wait = min(2 * attempt, 10)
            logger.warning("Kafka not ready (attempt %d/15): %s — retrying in %ds", attempt, exc, wait)
            time.sleep(wait)
    raise RuntimeError(f"Could not connect to Kafka at {bootstrap_servers}")


def run_producer(
    mode: str,
    rate: float,
    sink: str,
    max_events: int | None,
    output_dir: Path | None,
) -> dict[str, int]:
    settings = load_settings()
    generator = EventGenerator(
        duplicate_rate=settings.duplicate_rate,
        late_event_rate=settings.late_event_rate,
        malformed_rate=settings.malformed_rate,
    )

    stop = False

    def _handle_signal(_sig, _frame) -> None:
        nonlocal stop
        stop = True

    signal.signal(signal.SIGINT, _handle_signal)
    signal.signal(signal.SIGTERM, _handle_signal)

    kafka_producer = _create_kafka_producer(settings.kafka_bootstrap_servers) if sink == "kafka" else None
    file_handles: dict[str, Any] = {}
    if sink == "file":
        target_dir = output_dir or (settings.data_dir / "raw_spool")
        target_dir.mkdir(parents=True, exist_ok=True)
        file_handles["clickstream"] = (target_dir / "clickstream.jsonl").open("a", encoding="utf-8")
        file_handles["market"] = (target_dir / "market.jsonl").open("a", encoding="utf-8")

    stats = {"clickstream": 0, "market": 0, "valid": 0, "duplicate": 0, "late": 0, "malformed": 0}
    interval = 1.0 / max(rate, 0.1)
    sent = 0

    try:
        while not stop and (max_events is None or sent < max_events):
            start = time.monotonic()

            if mode == "both":
                stream = "clickstream" if sent % 2 == 0 else "market"
            else:
                stream = mode

            if stream == "clickstream":
                key, payload, tag = generator.next_clickstream()
                topic = settings.clickstream_topic
            else:
                key, payload, tag = generator.next_market()
                topic = settings.market_topic

            if sink == "kafka" and kafka_producer is not None:
                kafka_producer.send(topic, key=key, value=payload)
            elif sink == "file":
                file_handles[stream].write(payload + "\n")
                file_handles[stream].flush()
            else:
                print(json.dumps({"topic": topic, "key": key, "tag": tag, "payload": payload}))

            stats[stream] += 1
            stats[tag] += 1
            sent += 1

            if sent % 100 == 0:
                logger.info(
                    "Sent %d events (clickstream=%d, market=%d, dup=%d, late=%d, malformed=%d)",
                    sent,
                    stats["clickstream"],
                    stats["market"],
                    stats["duplicate"],
                    stats["late"],
                    stats["malformed"],
                )

            elapsed = time.monotonic() - start
            sleep_for = interval - elapsed
            if sleep_for > 0:
                time.sleep(sleep_for)
    finally:
        if kafka_producer is not None:
            kafka_producer.flush(timeout=10)
            kafka_producer.close()
        for fh in file_handles.values():
            fh.close()
        logger.info("Producer stopped. Final stats: %s", stats)

    return stats


def parse_args(argv: list[str] | None = None) -> argparse.Namespace:
    settings = load_settings()
    parser = argparse.ArgumentParser(description="PulseStream real-time event producer")
    parser.add_argument("--mode", choices=["both", "clickstream", "market"], default=settings.producer_mode)
    parser.add_argument("--rate", type=float, default=settings.producer_rate_per_sec, help="Events per second")
    parser.add_argument("--sink", choices=["kafka", "file", "stdout"], default="kafka")
    parser.add_argument("--max-events", type=int, default=None, help="Stop after N events (default: run forever)")
    parser.add_argument("--output-dir", type=Path, default=None, help="Output directory when --sink=file")
    return parser.parse_args(argv)


if __name__ == "__main__":
    args = parse_args()
    run_producer(
        mode=args.mode,
        rate=args.rate,
        sink=args.sink,
        max_events=args.max_events,
        output_dir=args.output_dir,
    )
    sys.exit(0)
