"""SQLite Gold warehouse with idempotent upserts and offset checkpoints.

Mirrors the PostgreSQL schema in ``sql/init.sql`` so PulseStream runs locally
with zero external database servers or Docker containers while keeping the
exact same table contracts and ``ON CONFLICT DO UPDATE`` idempotency.
"""

from __future__ import annotations

import sqlite3
from datetime import datetime, timezone
from pathlib import Path
from typing import Any


class SQLiteWarehouse:
    """Analytical warehouse storing Gold 5m tables and streaming checkpoints."""

    def __init__(self, db_path: str | Path) -> None:
        self.db_path = Path(db_path)
        self.db_path.parent.mkdir(parents=True, exist_ok=True)
        self._init_schema()

    def _connect(self) -> sqlite3.Connection:
        conn = sqlite3.connect(self.db_path, timeout=30.0)
        conn.execute("PRAGMA journal_mode=WAL;")
        conn.execute("PRAGMA synchronous=NORMAL;")
        conn.row_factory = sqlite3.Row
        return conn

    def _init_schema(self) -> None:
        with self._connect() as conn:
            conn.executescript(
                """
                CREATE TABLE IF NOT EXISTS gold_clickstream_5m (
                    window_start       TEXT    NOT NULL,
                    window_end         TEXT    NOT NULL,
                    product_id         TEXT    NOT NULL,
                    category           TEXT    NOT NULL,
                    total_events       INTEGER NOT NULL DEFAULT 0,
                    view_count         INTEGER NOT NULL DEFAULT 0,
                    add_to_cart_count  INTEGER NOT NULL DEFAULT 0,
                    purchase_count     INTEGER NOT NULL DEFAULT 0,
                    unique_users       INTEGER NOT NULL DEFAULT 0,
                    gross_revenue      REAL    NOT NULL DEFAULT 0.0,
                    avg_price          REAL    NOT NULL DEFAULT 0.0,
                    conversion_rate    REAL    NOT NULL DEFAULT 0.0,
                    avg_latency_ms     REAL    NOT NULL DEFAULT 0.0,
                    updated_at         TEXT    NOT NULL,
                    PRIMARY KEY (window_start, window_end, product_id)
                );

                CREATE INDEX IF NOT EXISTS idx_clickstream_5m_window_end
                    ON gold_clickstream_5m (window_end DESC);

                CREATE TABLE IF NOT EXISTS gold_market_ohlcv_5m (
                    window_start       TEXT    NOT NULL,
                    window_end         TEXT    NOT NULL,
                    symbol             TEXT    NOT NULL,
                    exchange           TEXT    NOT NULL,
                    open_price         REAL    NOT NULL,
                    high_price         REAL    NOT NULL,
                    low_price          REAL    NOT NULL,
                    close_price        REAL    NOT NULL,
                    vwap               REAL    NOT NULL,
                    total_volume       REAL    NOT NULL,
                    trade_count        INTEGER NOT NULL DEFAULT 0,
                    avg_spread         REAL    NOT NULL DEFAULT 0.0,
                    avg_latency_ms     REAL    NOT NULL DEFAULT 0.0,
                    updated_at         TEXT    NOT NULL,
                    PRIMARY KEY (window_start, window_end, symbol)
                );

                CREATE INDEX IF NOT EXISTS idx_market_ohlcv_5m_symbol_window
                    ON gold_market_ohlcv_5m (symbol, window_end DESC);

                CREATE TABLE IF NOT EXISTS gold_dlq_summary_5m (
                    window_start       TEXT    NOT NULL,
                    window_end         TEXT    NOT NULL,
                    stream_name        TEXT    NOT NULL,
                    error_reason       TEXT    NOT NULL,
                    error_count        INTEGER NOT NULL DEFAULT 0,
                    updated_at         TEXT    NOT NULL,
                    PRIMARY KEY (window_start, window_end, stream_name, error_reason)
                );

                CREATE TABLE IF NOT EXISTS pipeline_checkpoints (
                    consumer_name      TEXT    PRIMARY KEY,
                    last_offset        INTEGER NOT NULL DEFAULT 0,
                    updated_at         TEXT    NOT NULL
                );
                """
            )
            conn.commit()

    def get_checkpoint(self, consumer_name: str) -> int:
        with self._connect() as conn:
            row = conn.execute(
                "SELECT last_offset FROM pipeline_checkpoints WHERE consumer_name = ?",
                (consumer_name,),
            ).fetchone()
        return int(row["last_offset"]) if row else 0

    def set_checkpoint(self, consumer_name: str, last_offset: int) -> None:
        now_iso = datetime.now(timezone.utc).isoformat()
        with self._connect() as conn:
            conn.execute(
                """
                INSERT INTO pipeline_checkpoints (consumer_name, last_offset, updated_at)
                VALUES (?, ?, ?)
                ON CONFLICT (consumer_name) DO UPDATE SET
                    last_offset = excluded.last_offset,
                    updated_at = excluded.updated_at
                """,
                (consumer_name, last_offset, now_iso),
            )
            conn.commit()

    def upsert_clickstream_gold(self, rows: list[dict[str, Any]]) -> int:
        if not rows:
            return 0
        now_iso = datetime.now(timezone.utc).isoformat()
        params = [
            (
                r["window_start"],
                r["window_end"],
                r["product_id"],
                r["category"],
                int(r["total_events"]),
                int(r["view_count"]),
                int(r["add_to_cart_count"]),
                int(r["purchase_count"]),
                int(r["unique_users"]),
                float(r["gross_revenue"]),
                float(r["avg_price"]),
                float(r["conversion_rate"]),
                float(r["avg_latency_ms"]),
                now_iso,
            )
            for r in rows
        ]
        with self._connect() as conn:
            conn.executemany(
                """
                INSERT INTO gold_clickstream_5m (
                    window_start, window_end, product_id, category,
                    total_events, view_count, add_to_cart_count, purchase_count,
                    unique_users, gross_revenue, avg_price, conversion_rate,
                    avg_latency_ms, updated_at
                ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                ON CONFLICT (window_start, window_end, product_id) DO UPDATE SET
                    category = excluded.category,
                    total_events = excluded.total_events,
                    view_count = excluded.view_count,
                    add_to_cart_count = excluded.add_to_cart_count,
                    purchase_count = excluded.purchase_count,
                    unique_users = excluded.unique_users,
                    gross_revenue = excluded.gross_revenue,
                    avg_price = excluded.avg_price,
                    conversion_rate = excluded.conversion_rate,
                    avg_latency_ms = excluded.avg_latency_ms,
                    updated_at = excluded.updated_at
                """,
                params,
            )
            conn.commit()
        return len(params)

    def upsert_market_gold(self, rows: list[dict[str, Any]]) -> int:
        if not rows:
            return 0
        now_iso = datetime.now(timezone.utc).isoformat()
        params = [
            (
                r["window_start"],
                r["window_end"],
                r["symbol"],
                r["exchange"],
                float(r["open_price"]),
                float(r["high_price"]),
                float(r["low_price"]),
                float(r["close_price"]),
                float(r["vwap"]),
                float(r["total_volume"]),
                int(r["trade_count"]),
                float(r["avg_spread"]),
                float(r["avg_latency_ms"]),
                now_iso,
            )
            for r in rows
        ]
        with self._connect() as conn:
            conn.executemany(
                """
                INSERT INTO gold_market_ohlcv_5m (
                    window_start, window_end, symbol, exchange,
                    open_price, high_price, low_price, close_price,
                    vwap, total_volume, trade_count, avg_spread,
                    avg_latency_ms, updated_at
                ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                ON CONFLICT (window_start, window_end, symbol) DO UPDATE SET
                    exchange = excluded.exchange,
                    open_price = excluded.open_price,
                    high_price = excluded.high_price,
                    low_price = excluded.low_price,
                    close_price = excluded.close_price,
                    vwap = excluded.vwap,
                    total_volume = excluded.total_volume,
                    trade_count = excluded.trade_count,
                    avg_spread = excluded.avg_spread,
                    avg_latency_ms = excluded.avg_latency_ms,
                    updated_at = excluded.updated_at
                """,
                params,
            )
            conn.commit()
        return len(params)

    def upsert_dlq_summary_gold(self, rows: list[dict[str, Any]]) -> int:
        if not rows:
            return 0
        now_iso = datetime.now(timezone.utc).isoformat()
        params = [
            (
                r["window_start"],
                r["window_end"],
                r["stream_name"],
                r["error_reason"],
                int(r["error_count"]),
                now_iso,
            )
            for r in rows
        ]
        with self._connect() as conn:
            conn.executemany(
                """
                INSERT INTO gold_dlq_summary_5m (
                    window_start, window_end, stream_name, error_reason,
                    error_count, updated_at
                ) VALUES (?, ?, ?, ?, ?, ?)
                ON CONFLICT (window_start, window_end, stream_name, error_reason) DO UPDATE SET
                    error_count = excluded.error_count,
                    updated_at = excluded.updated_at
                """,
                params,
            )
            conn.commit()
        return len(params)

    def query_table(self, table_name: str, order_by: str, limit: int = 500) -> list[dict[str, Any]]:
        allowed = {"gold_clickstream_5m", "gold_market_ohlcv_5m", "gold_dlq_summary_5m"}
        if table_name not in allowed:
            raise ValueError(f"Unsupported table: {table_name}")
        with self._connect() as conn:
            rows = conn.execute(
                f"SELECT * FROM {table_name} ORDER BY {order_by} LIMIT ?", (limit,)
            ).fetchall()
        return [dict(r) for r in rows]
