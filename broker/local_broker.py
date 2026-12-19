"""Durable, zero-Docker local topic broker powered by SQLite (WAL mode).

Provides append-only, offset-addressable topic semantics similar to Apache
Kafka so PulseStream runs locally on Windows/macOS/Linux without Docker or a
JVM broker. Consumers track offsets and can replay from offset 0 at any time.
"""

from __future__ import annotations

import sqlite3
from dataclasses import dataclass
from datetime import datetime, timezone
from pathlib import Path


@dataclass(frozen=True)
class BrokerRecord:
    topic: str
    offset: int
    key: str
    payload: str
    published_at: str


class LocalTopicBroker:
    """Append-only topic log with monotonic per-topic offsets."""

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
            conn.execute(
                """
                CREATE TABLE IF NOT EXISTS topic_messages (
                    id           INTEGER PRIMARY KEY AUTOINCREMENT,
                    topic        TEXT NOT NULL,
                    msg_key      TEXT NOT NULL,
                    payload      TEXT NOT NULL,
                    published_at TEXT NOT NULL
                )
                """
            )
            conn.execute(
                """
                CREATE INDEX IF NOT EXISTS idx_topic_messages_topic_id
                ON topic_messages (topic, id)
                """
            )
            conn.commit()

    def publish(self, topic: str, key: str, payload: str, published_at: datetime | None = None) -> int:
        ts = (published_at or datetime.now(timezone.utc)).astimezone(timezone.utc).isoformat()
        with self._connect() as conn:
            cur = conn.execute(
                "INSERT INTO topic_messages (topic, msg_key, payload, published_at) VALUES (?, ?, ?, ?)",
                (topic, key, payload, ts),
            )
            conn.commit()
            return int(cur.lastrowid)

    def publish_batch(self, records: list[tuple[str, str, str, datetime | None]]) -> int:
        """Atomically append a batch of ``(topic, key, payload, published_at)`` records."""
        if not records:
            return 0
        now_iso = datetime.now(timezone.utc).isoformat()
        rows = [
            (
                topic,
                key,
                payload,
                ts.astimezone(timezone.utc).isoformat() if ts is not None else now_iso,
            )
            for topic, key, payload, ts in records
        ]
        with self._connect() as conn:
            conn.executemany(
                "INSERT INTO topic_messages (topic, msg_key, payload, published_at) VALUES (?, ?, ?, ?)",
                rows,
            )
            conn.commit()
        return len(rows)

    def poll(self, topic: str, after_offset: int = 0, limit: int = 500) -> list[BrokerRecord]:
        """Read up to ``limit`` messages strictly after ``after_offset``."""
        with self._connect() as conn:
            rows = conn.execute(
                """
                SELECT topic, id AS offset, msg_key, payload, published_at
                FROM topic_messages
                WHERE topic = ? AND id > ?
                ORDER BY id ASC
                LIMIT ?
                """,
                (topic, after_offset, limit),
            ).fetchall()
        return [
            BrokerRecord(
                topic=row["topic"],
                offset=int(row["offset"]),
                key=row["msg_key"],
                payload=row["payload"],
                published_at=row["published_at"],
            )
            for row in rows
        ]

    def count(self, topic: str | None = None) -> int:
        with self._connect() as conn:
            if topic is None:
                row = conn.execute("SELECT COUNT(*) AS cnt FROM topic_messages").fetchone()
            else:
                row = conn.execute(
                    "SELECT COUNT(*) AS cnt FROM topic_messages WHERE topic = ?", (topic,)
                ).fetchone()
        return int(row["cnt"]) if row else 0
