# ⚡ PulseStream — Real-Time Clickstream & Market Data Pipeline

PulseStream is an end-to-end **real-time streaming & lakehouse data engineering pipeline** built on the **Medallion Architecture (Bronze → Silver → Gold)**. It continuously ingests simulated e-commerce clickstream events and live-style stock/crypto market ticks, enforces strict schemas, quarantines corrupt records into a **Dead-Letter Queue (DLQ)**, handles late-arriving data with **watermarks**, deduplicates events, computes **5-minute tumbling window aggregations** (funnel KPIs, revenue, OHLCV candles, VWAP), and serves clean analytics through **PostgreSQL** and a live **Streamlit** dashboard.

---

## 🏗️ Architecture

```mermaid
flowchart LR
    P["Python Event Producer\n(Clickstream + Market Ticks\n+ Chaos Injection)"]
    K["Apache Kafka (KRaft)\nclickstream.raw | market.raw"]
    B["Bronze Layer (Parquet/Delta)\nRaw Payload + Kafka Audit Metadata"]
    S["Silver Layer (PySpark)\nStrict Schema | 10m Watermark | Dedup"]
    DLQ["Dead-Letter Queue (DLQ)\nQuarantined Corrupt/Invalid Events"]
    G["Gold Layer (5m Tumbling Windows)\nFunnel KPIs | OHLCV & VWAP | DLQ Stats"]
    PG["PostgreSQL 16 Warehouse\nIdempotent foreachBatch Upserts"]
    UI["Streamlit + Plotly\nLive Dashboard (:8501)"]

    P --> K --> B --> S
    S -->|invalid / corrupt| DLQ
    S --> G
    DLQ --> G
    G --> PG --> UI
```

---

## 🎯 Business Problems Solved

- **Latency**: Replaces slow daily batch jobs with continuous micro-batch streaming so spikes, anomalies, and conversions surface in seconds.
- **Messy Live Data**: Real-time streams contain malformed JSON, duplicate `event_id`s, and late-arriving packets. PulseStream isolates bad payloads to a DLQ, deduplicates within watermark bounds, and keeps pipelines running without crashing.
- **Query Cost & Speed**: Pre-aggregated 5-minute Gold tables in Parquet/Delta and PostgreSQL keep BI dashboards fast and inexpensive compared to scanning raw JSON logs.

---

## 🧰 Tech Stack

| Layer | Technology | Purpose |
| :--- | :--- | :--- |
| Ingestion & Streaming | Apache Kafka 3.8 (KRaft) | Buffers high-throughput real-time event streams reliably |
| Stream Processing | PySpark Structured Streaming 3.5 | Cleaning, watermarking, deduplication, and 5-minute windowed aggregations |
| Storage Format | Parquet (optional Delta Lake) | Columnar lakehouse storage with partitioning and replayability |
| Analytical Warehouse | PostgreSQL 16 | Stores Gold-layer metrics with composite PKs for idempotent upserts |
| Infrastructure | Docker & Docker Compose | One-command local orchestration of Kafka, Spark, Postgres, Producer, and UI |
| Visualization | Streamlit + Plotly | Live KPI strip, product funnel, OHLCV candlesticks, and DLQ monitor |

---

## 🛡️ Engineering Best Practices

- **Watermarking & Late Data Handling**: 10-minute watermark threshold (`WATERMARK_DELAY`) accepts delayed events while bounding Spark state store memory.
- **Fault Tolerance & Checkpointing**: Every streaming query writes offsets and state to a dedicated checkpoint directory so restarts resume cleanly without data loss.
- **Dead-Letter Queue (DLQ)**: Corrupt JSON, missing required fields, negative prices/volumes, invalid bid/ask spreads, and unsupported schema versions are quarantined with an explicit `error_reason`.
- **Schema Enforcement**: Shared schema contracts in `producer/schemas.py` keep the producer, unit tests, and PySpark `StructType` definitions single-sourced.
- **Idempotent Warehouse Sync**: Gold micro-batches upsert into PostgreSQL via `INSERT ... ON CONFLICT (...) DO UPDATE` inside `foreachBatch`.

---

## 📁 Repository Structure

```text
PulseStream/
├── docker-compose.yml            # One-command full stack (Kafka, Spark, Postgres, UI)
├── Dockerfile.python             # Producer & Streamlit dashboard image
├── Dockerfile.spark              # PySpark Structured Streaming image
├── requirements.txt              # Runtime dependencies
├── requirements-dev.txt          # Test/development dependencies
├── .env.example                  # Configurable environment variables
├── config/
│   └── settings.py               # Centralized env-driven Settings
├── producer/
│   ├── schemas.py                # Strict validators & PySpark StructType builders
│   └── stream_producer.py        # Kafka/file/stdout producer with chaos injection
├── spark_jobs/
│   ├── spark_session.py          # Shared SparkSession factory (Kafka + Postgres + Delta)
│   ├── bronze_ingestion.py       # Raw Kafka -> Bronze Parquet/Delta
│   ├── silver_cleaning.py        # Schema parsing, DLQ routing, watermark & dedup
│   └── gold_aggregations.py      # 5-min tumbling windows + Postgres upsert
├── sql/
│   └── init.sql                  # Gold warehouse DDL & indexes
├── dashboard/
│   └── app.py                    # Live Streamlit + Plotly dashboard
├── scripts/
│   ├── run_local_demo.py         # Pure-Python local Medallion simulator (no Docker)
│   └── benchmark.py              # Throughput & simulated lag benchmark
└── tests/
    └── test_transformations.py   # Pytest suite (schemas, DLQ, dedup, watermark, Gold)
```

---

## 🚀 Quickstart

### Option 1: Full Streaming Stack (Docker Compose)

```bash
cp .env.example .env
docker compose up --build
```

Services started:
- **Kafka (KRaft)**: `localhost:9092` (topics `clickstream.raw`, `market.raw`, `clickstream.dlq`, `market.dlq`)
- **PostgreSQL 16**: `localhost:5432` (database `pulsestream`)
- **PySpark Streaming**: `spark-bronze`, `spark-silver`, `spark-gold`
- **Producer**: continuously emits clickstream + market events with configurable chaos
- **Streamlit Dashboard**: [http://localhost:8501](http://localhost:8501)

To enable **Delta Lake** storage instead of Parquet, set `STORAGE_FORMAT=delta` in `.env`.

### Option 2: Run Local Demo & Tests (No Docker Required)

```bash
pip install -r requirements-dev.txt
python -m scripts.run_local_demo --events 400
python -m scripts.benchmark --events 5000
pytest -v
```

You can also view the generated demo output directly in Streamlit:

```bash
streamlit run dashboard/app.py
```

---

## ⚙️ Key Configuration

| Variable | Default | Description |
| :--- | :--- | :--- |
| `STORAGE_FORMAT` | `parquet` | Lakehouse format (`parquet` or `delta`) |
| `WATERMARK_DELAY` | `10 minutes` | Allowed lateness before state eviction |
| `WINDOW_DURATION` | `5 minutes` | Tumbling window size for Gold aggregates |
| `TRIGGER_INTERVAL` | `10 seconds` | Spark Structured Streaming micro-batch trigger |
| `PRODUCER_MODE` | `both` | `both`, `clickstream`, or `market` |
| `PRODUCER_RATE_PER_SEC` | `20` | Events emitted per second |
| `DUPLICATE_RATE` | `0.05` | Probability of injecting duplicate `event_id` |
| `LATE_EVENT_RATE` | `0.08` | Probability of injecting late-arriving timestamps |
| `MALFORMED_RATE` | `0.05` | Probability of injecting corrupt/invalid payloads |

---

## 📊 Gold Warehouse Tables

- `gold_clickstream_5m`: `total_events`, `view_count`, `add_to_cart_count`, `purchase_count`, `unique_users`, `gross_revenue`, `avg_price`, `conversion_rate`, `avg_latency_ms` per `(window_start, window_end, product_id)`.
- `gold_market_ohlcv_5m`: `open_price`, `high_price`, `low_price`, `close_price`, `vwap`, `total_volume`, `trade_count`, `avg_spread`, `avg_latency_ms` per `(window_start, window_end, symbol)`.
- `gold_dlq_summary_5m`: quarantined `error_count` per `(window_start, window_end, stream_name, error_reason)`.
