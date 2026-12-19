# Architecture Deep Dive

PulseStream implements the **Medallion Architecture** (**Bronze → Silver → Gold**) to turn noisy, continuous event streams into reliable, query-ready 5-minute analytics.

## End-to-End Flow

```mermaid
flowchart LR
    subgraph Source["Data Sources"]
        GEN["Built-in Simulator\n(producer/stream_producer.py)"]
        CUSTOM["Your Own Source\n(CSV / JSONL / API / WebSocket)"]
    end

    subgraph Ingestion["Ingestion Buffer"]
        BRK["LocalTopicBroker\nSQLite WAL Append-Only Log\n(data/warehouse/broker.db)"]
    end

    subgraph Medallion["Medallion Lakehouse"]
        BRZ["Bronze Layer\nRaw Payloads + Metadata\n(data/bronze/)"]
        SLV["Silver Layer\nStrict Schema | 10m Watermark | Dedup\n(data/silver/)"]
        DLQ["Dead-Letter Queue\nQuarantined Invalid Events\n(data/dlq/)"]
        GLD["Gold Layer\n5-Minute Tumbling Windows\n(KPIs | OHLCV | VWAP)"]
    end

    subgraph Serving["Serving & BI"]
        DB["SQLite WAL Warehouse\n(data/warehouse/pulsestream.db)"]
        UI["Streamlit + Plotly\n(dashboard/app.py)"]
    end

    GEN --> BRK
    CUSTOM --> BRK
    BRK --> BRZ --> SLV
    SLV -->|failed validation| DLQ
    SLV --> GLD
    DLQ --> GLD
    GLD --> DB --> UI
```

## Layer Responsibilities

### 1. Ingestion Buffer (`broker/local_broker.py`)
- Append-only, offset-addressable message log backed by SQLite in **WAL (Write-Ahead Logging)** mode.
- Decouples producers from processors so bursts of incoming events are buffered safely.
- Supports replaying any topic from offset `0` (just like Apache Kafka).

### 2. Bronze Layer — Raw Audit Trail (`data/bronze/`)
- Writes the exact JSON string received from the broker alongside `topic`, `offset`, `key`, and `published_at`.
- Partitioned by UTC date (`date=YYYY-MM-DD/events.jsonl`).
- Never drops or mutates payloads, so downstream layers can always be recomputed if business logic changes.

### 3. Silver Layer — Validation, Deduplication & Watermarking (`producer/schemas.py`)
- **Strict Schema Enforcement**: Parses JSON and validates required fields, types, allowed enums (`action`, `device`, `side`), positive `price`/`volume`/`quantity`, valid ISO-8601 timestamps, `ask >= bid`, and `schema_version == 1`.
- **Dead-Letter Queue (DLQ)**: Any corrupt or rule-violating record is written to `data/dlq/` with an explicit `error_reason` instead of crashing the stream.
- **Watermarking (10-minute default)**: Tracks the newest `event_ts` seen so far (`max_event_ts`). Events arriving up to 10 minutes late are still accepted; older events are dropped so state does not grow unboundedly.
- **Deduplication**: Tracks seen `event_id` values and drops duplicates so purchases, clicks, or trades are never double-counted.

### 4. Gold Layer — Business Aggregates (`warehouse/sqlite_store.py`)
- Groups clean Silver events into **5-minute tumbling windows** (`[12:00, 12:05)`, `[12:05, 12:10)`, ...).
- Persists results to SQLite using **idempotent upserts** (`INSERT ... ON CONFLICT (...) DO UPDATE`), so re-processing a window updates it safely without duplicate rows.

### 5. Checkpointing & Fault Tolerance
- Consumer offsets are stored in the `pipeline_checkpoints` table inside `pulsestream.db`.
- Offsets are committed **only after** Bronze, Silver, DLQ, and Gold writes succeed — ensuring restart safety without silently losing data.

## Local (Zero-Docker) vs. Optional Scale-Out Mapping

| Concern | Default Local (Zero-Docker) | Optional Scale-Out (`spark_jobs/` + `sql/`) |
| :--- | :--- | :--- |
| Message Broker | `LocalTopicBroker` (SQLite WAL) | Apache Kafka 3.8 |
| Stream Engine | `scripts/run_pipeline.py` (Python) | PySpark Structured Streaming 3.5 |
| Lakehouse Files | Date-partitioned JSONL | Parquet or Delta Lake |
| Warehouse | SQLite WAL (`pulsestream.db`) | PostgreSQL 16 (`sql/init.sql`) |
| Checkpoints | `pipeline_checkpoints` table | Spark checkpoint directories |
| Dashboard | Streamlit + Plotly (`dashboard/app.py`) | Streamlit + Plotly / BI tools |
