"""Centralized, environment-driven configuration for PulseStream."""

from __future__ import annotations

import os
from dataclasses import dataclass
from pathlib import Path


@dataclass(frozen=True)
class Settings:
    # Kafka
    kafka_bootstrap_servers: str = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092")
    clickstream_topic: str = os.getenv("KAFKA_CLICKSTREAM_TOPIC", "clickstream.raw")
    market_topic: str = os.getenv("KAFKA_MARKET_TOPIC", "market.raw")
    clickstream_dlq_topic: str = os.getenv("KAFKA_DLQ_CLICKSTREAM_TOPIC", "clickstream.dlq")
    market_dlq_topic: str = os.getenv("KAFKA_DLQ_MARKET_TOPIC", "market.dlq")

    # Storage & checkpoints
    storage_format: str = os.getenv("STORAGE_FORMAT", "parquet").lower()
    data_dir: Path = Path(os.getenv("DATA_DIR", "./data"))
    checkpoint_dir: Path = Path(os.getenv("CHECKPOINT_DIR", "./checkpoints"))

    # Streaming windowing
    watermark_delay: str = os.getenv("WATERMARK_DELAY", "10 minutes")
    window_duration: str = os.getenv("WINDOW_DURATION", "5 minutes")
    trigger_interval: str = os.getenv("TRIGGER_INTERVAL", "10 seconds")

    # Producer settings
    producer_mode: str = os.getenv("PRODUCER_MODE", "both").lower()
    producer_rate_per_sec: float = float(os.getenv("PRODUCER_RATE_PER_SEC", "20"))
    duplicate_rate: float = float(os.getenv("DUPLICATE_RATE", "0.05"))
    late_event_rate: float = float(os.getenv("LATE_EVENT_RATE", "0.08"))
    malformed_rate: float = float(os.getenv("MALFORMED_RATE", "0.05"))

    # Analytical warehouse backend ("sqlite" default, or "postgres")
    warehouse_backend: str = os.getenv("WAREHOUSE_BACKEND", "sqlite").lower()

    # PostgreSQL warehouse (optional scale-out backend)
    postgres_host: str = os.getenv("POSTGRES_HOST", "localhost")
    postgres_port: int = int(os.getenv("POSTGRES_PORT", "5432"))
    postgres_db: str = os.getenv("POSTGRES_DB", "pulsestream")
    postgres_user: str = os.getenv("POSTGRES_USER", "pulsestream")
    postgres_password: str = os.getenv("POSTGRES_PASSWORD", "pulsestream_dev")

    @property
    def broker_db_path(self) -> Path:
        return self.data_dir / "warehouse" / "broker.db"

    @property
    def sqlite_db_path(self) -> Path:
        return self.data_dir / "warehouse" / "pulsestream.db"

    @property
    def bronze_clickstream_path(self) -> str:
        return str(self.data_dir / "bronze" / "clickstream")

    @property
    def bronze_market_path(self) -> str:
        return str(self.data_dir / "bronze" / "market")

    @property
    def silver_clickstream_path(self) -> str:
        return str(self.data_dir / "silver" / "clickstream")

    @property
    def silver_market_path(self) -> str:
        return str(self.data_dir / "silver" / "market")

    @property
    def dlq_path(self) -> str:
        return str(self.data_dir / "dlq")

    @property
    def gold_clickstream_path(self) -> str:
        return str(self.data_dir / "gold" / "clickstream_5m")

    @property
    def gold_market_path(self) -> str:
        return str(self.data_dir / "gold" / "market_ohlcv_5m")

    @property
    def gold_dlq_summary_path(self) -> str:
        return str(self.data_dir / "gold" / "dlq_summary_5m")

    @property
    def postgres_jdbc_url(self) -> str:
        return f"jdbc:postgresql://{self.postgres_host}:{self.postgres_port}/{self.postgres_db}"

    @property
    def postgres_dsn(self) -> str:
        return (
            f"host={self.postgres_host} port={self.postgres_port} "
            f"dbname={self.postgres_db} user={self.postgres_user} "
            f"password={self.postgres_password}"
        )


def load_settings() -> Settings:
    """Return a fresh Settings instance reading current environment variables."""
    return Settings()
