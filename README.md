# ⚡ PulseStream — Real-Time Clickstream & Market Data Pipeline (Zero-Docker)

PulseStream is an end-to-end **real-time streaming & lakehouse data engineering pipeline** built on the **Medallion Architecture (Bronze → Silver → Gold)** that runs **100% locally with Python + SQLite — no Docker required**.

It continuously ingests simulated e-commerce clickstream events and stock/crypto market ticks into an offset-addressable append-only topic broker, enforces strict schemas, quarantines corrupt records into a **Dead-Letter Queue (DLQ)**, handles late-arriving data with **watermarks**, deduplicates events, computes **5-minute tumbling window aggregations** (funnel KPIs, revenue, OHLCV candles, VWAP), and upserts clean analytics idempotently into a **SQLite WAL** warehouse ready for a live **Streamlit** dashboard.

Optional **Apache Kafka**, **PySpark Structured Streaming**, and **PostgreSQL** modules are also included for scale-out deployment (native or cloud-hosted, without Docker).

---

## 🏗️ Architecture

```mermaid
flowchart LR
    P["Python Event Producer\n(Clickstream + Market Ticks\n+ Chaos Injection)"]
    B0["LocalTopicBroker\n(SQLite WAL Append-Only Log\nOffset Replayable)"]
    B["Bronze Layer\n(Raw JSONL Audit Files\nPartitioned by Date)"]
    S["Silver Layer\n(Strict Schema | 10m Watermark | Dedup)"]
    DLQ["Dead-Letter Queue (DLQ)\nQuarantined Corrupt/Invalid Events"]
    G["Gold Layer (5m Tumbling Windows)\nFunnel KPIs | OHLCV & VWAP | DLQ Stats"]
    WH["SQLite WAL Warehouse\n(Idempotent ON CONFLICT Upserts\n+ Consumer Checkpoints)"]
    UI["Streamlit + Plotly\nLive Dashboard (:8501)"]

    P --> B0 --> B --> S
    S -->|invalid / corrupt| DLQ
    S --> G
    DLQ --> G
    G --> WH --> UI
```

---

## 🎯 Business Problems Solved

- **Latency**: Replaces slow daily batch jobs with continuous micro-batch streaming so spikes, anomalies, and conversions surface in seconds.
- **Messy Live Data**: Real-time streams contain malformed JSON, duplicate `event_id`s, and late-arriving packets. PulseStream isolates bad payloads to a DLQ, deduplicates within watermark bounds, and keeps pipelines running without crashing.
- **Query Cost & Speed**: Pre-aggregated 5-minute Gold tables keep analytics queries fast and inexpensive compared to scanning raw JSON logs.

---

## 🧰 Tech Stack

| Layer | Local (Zero-Docker Default) | Optional Scale-Out (Native / Cloud) |
| :--- | :--- | :--- |
| Ingestion & Streaming | `LocalTopicBroker` (SQLite WAL append-only log) | Apache Kafka 3.8 (`kafka-python-ng`) |
| Stream Processing | Python micro-batch engine (`scripts/run_pipeline.py`) | PySpark Structured Streaming 3.5 (`spark_jobs/`) |
| Lakehouse Layers | Date-partitioned JSONL (Bronze / Silver / DLQ / Gold) | Parquet / Delta Lake |
| Analytical Warehouse | **SQLite WAL** (`data/warehouse/pulsestream.db`) | PostgreSQL 16 (`sql/init.sql`) |
| Visualization | Streamlit + Plotly (`dashboard/app.py`) | Streamlit + Plotly / BI tools |
| Testing | `pytest` | `pytest` |

---

## 🛡️ Engineering Best Practices

- **Watermarking & Late Data Handling**: 10-minute watermark threshold (`WATERMARK_DELAY`) accepts delayed events while dropping overly stale records.
- **Fault Tolerance & Checkpointing**: Consumer offsets are persisted in `pipeline_checkpoints` **only after** Silver and Gold writes commit, preventing data loss on restart.
- **Dead-Letter Queue (DLQ)**: Corrupt JSON, missing required fields, negative prices/volumes, invalid bid/ask spreads, and unsupported schema versions are quarantined with an explicit `error_reason`.
- **Schema Enforcement**: Shared schema contracts in `producer/schemas.py` keep the producer, local engine, unit tests, and PySpark `StructType` definitions single-sourced.
- **Idempotent Warehouse Sync**: Gold micro-batches upsert into SQLite (and PostgreSQL) via `INSERT ... ON CONFLICT (...) DO UPDATE`.

---

## 📁 Repository Structure

```text
PulseStream/
├── broker/
│   └── local_broker.py           # Zero-Docker offset-addressable topic broker (SQLite WAL)
├── warehouse/
│   └── sqlite_store.py           # SQLite Gold warehouse + idempotent upserts + checkpoints
├── config/
│   └── settings.py               # Centralized env-driven Settings
├── producer/
│   ├── schemas.py                # Strict validators & PySpark StructType builders
│   └── stream_producer.py        # Clickstream/market event producer with chaos injection
├── scripts/
│   ├── run_pipeline.py           # One-command zero-Docker streaming Medallion pipeline
│   ├── run_local_demo.py         # Pure-Python transformation & aggregation simulator
│   └── benchmark.py              # Throughput & simulated lag benchmark
├── dashboard/
│   └── app.py                    # Live Streamlit + Plotly dashboard (SQLite/Postgres/JSON)
├── spark_jobs/                   # Optional scale-out PySpark Structured Streaming jobs
│   ├── spark_session.py
│   ├── bronze_ingestion.py
│   ├── silver_cleaning.py
│   └── gold_aggregations.py
├── sql/
│   └── init.sql                  # Optional PostgreSQL Gold warehouse DDL
├── tests/
│   └── test_transformations.py   # Pytest suite (broker, warehouse, pipeline, schemas, Gold)
├── requirements.txt
├── requirements-dev.txt
└── .env.example
```

---

## 🚀 Quickstart (No Docker Needed)

### 1. Run the Streaming Pipeline Locally (Built-in Python stdlib only)

```bash
# Run 5 micro-batches (50 events/batch) and populate data/warehouse/pulsestream.db
python -m scripts.run_pipeline --batches 5 --batch-size 50 --interval 0.5 --reset

# Or run continuously (Ctrl+C to stop cleanly)
python -m scripts.run_pipeline --batch-size 50 --interval 2
```

### 2. Run Tests & Benchmark

```bash
python -m pytest -v
python -m scripts.benchmark --events 5000
```

### 3. Launch the Live Dashboard (Optional UI deps)

```bash
pip install streamlit plotly pandas
streamlit run dashboard/app.py
```

The dashboard automatically reads from `data/warehouse/pulsestream.db` (or falls back to PostgreSQL when `WAREHOUSE_BACKEND=postgres`, or local demo JSON files).

---

## 📊 Gold Warehouse Tables

- `gold_clickstream_5m`: `total_events`, `view_count`, `add_to_cart_count`, `purchase_count`, `unique_users`, `gross_revenue`, `avg_price`, `conversion_rate`, `avg_latency_ms` per `(window_start, window_end, product_id)`.
- `gold_market_ohlcv_5m`: `open_price`, `high_price`, `low_price`, `close_price`, `vwap`, `total_volume`, `trade_count`, `avg_spread`, `avg_latency_ms` per `(window_start, window_end, symbol)`.
- `gold_dlq_summary_5m`: quarantined `error_count` per `(window_start, window_end, stream_name, error_reason)`.
- `pipeline_checkpoints`: durable per-consumer broker offsets committed after successful Gold upserts.
