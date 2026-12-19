# ⚡ PulseStream — Real-Time Clickstream & Market Data Pipeline

PulseStream is an end-to-end **real-time streaming & lakehouse data engineering pipeline** built on the **Medallion Architecture (Bronze → Silver → Gold)** that runs **100% locally with Python + SQLite — no Docker required**.

It continuously ingests clickstream events and stock/crypto market ticks into an offset-addressable append-only topic broker, enforces strict schemas, quarantines bad records into a **Dead-Letter Queue (DLQ)**, handles late-arriving data with **watermarks**, deduplicates events, computes **5-minute tumbling window aggregations** (funnel KPIs, revenue, OHLCV candles, VWAP), and upserts clean analytics idempotently into a **SQLite WAL** warehouse ready for a live **Streamlit** dashboard.

> **Bring your own data?** Yes! You can feed CSV/JSONL files, REST APIs, or live WebSockets into the broker and add custom filter rules. See [docs/data-sources-and-filtering.md](docs/data-sources-and-filtering.md).

---

## 🏗️ Architecture

```mermaid
flowchart LR
    P["Data Source\n(Built-in Simulator or\nYour CSV / API / WebSocket)"]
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

## 📚 Documentation

| Guide | What You'll Learn |
| :--- | :--- |
| [Architecture Deep Dive](docs/architecture.md) | Bronze → Silver → Gold layers, checkpoints, watermarking, dedup, DLQ, and scale-out mapping |
| [Data Sources & Filtering](docs/data-sources-and-filtering.md) | How to plug in your own CSV/JSONL/API/WebSocket data and customize filtering rules |
| [Data Dictionary & SQL](docs/data-dictionary.md) | Field-by-field input schemas, Gold tables, and ready-to-run SQL queries |
| [Troubleshooting & FAQ](docs/troubleshooting-and-faq.md) | Common fixes, reset commands, and interview talking points |

---

## 🚀 Quickstart (No Docker Needed)

### 1. Run the streaming pipeline locally
Uses only Python stdlib (`sqlite3`, `json`, `datetime`, etc.):

```bash
# Run 5 micro-batches (50 events/batch) and populate data/warehouse/pulsestream.db
python -m scripts.run_pipeline --batches 5 --batch-size 50 --interval 0.5 --reset

# Or run continuously (Ctrl+C to stop cleanly)
python -m scripts.run_pipeline --batch-size 50 --interval 2
```

### 2. Launch the live dashboard
```bash
pip install streamlit plotly pandas
streamlit run dashboard/app.py
```

### 3. Run automated tests & benchmark
```bash
python -m pytest -v
python -m scripts.benchmark --events 5000
```

---

## 🧰 Tech Stack

| Layer | Local (Zero-Docker Default) | Optional Scale-Out (Native / Cloud) |
| :--- | :--- | :--- |
| Ingestion & Streaming | `LocalTopicBroker` (SQLite WAL append-only log) | Apache Kafka 3.8 (`kafka-python-ng`) |
| Stream Processing | Python micro-batch engine (`scripts/run_pipeline.py`) | PySpark Structured Streaming 3.5 (`spark_jobs/`) |
| Lakehouse Layers | Date-partitioned JSONL (Bronze / Silver / DLQ / Gold) | Parquet / Delta Lake |
| Analytical Warehouse | **SQLite WAL** (`data/warehouse/pulsestream.db`) | PostgreSQL 16 (`sql/init.sql`) |
| Visualization | Streamlit + Plotly (`dashboard/app.py`) | Streamlit + Plotly / BI tools |
| Testing | `pytest` (11 unit & integration tests) | `pytest` |

---

## 🛡️ Engineering Best Practices

- **Watermarking & Late Data Handling**: 10-minute watermark threshold (`WATERMARK_DELAY`) accepts delayed events while dropping overly stale records.
- **Fault Tolerance & Checkpointing**: Consumer offsets are committed to `pipeline_checkpoints` **only after** Silver and Gold writes succeed.
- **Dead-Letter Queue (DLQ)**: Corrupt JSON, missing fields, negative prices/volumes, invalid bid/ask spreads, and unsupported schema versions are quarantined with an explicit `error_reason`.
- **Schema Enforcement**: Shared contracts in `producer/schemas.py` keep the producer, local engine, unit tests, and PySpark `StructType` definitions single-sourced.
- **Idempotent Warehouse Sync**: Gold micro-batches upsert via `INSERT ... ON CONFLICT (...) DO UPDATE` so re-runs never create duplicate rows.

---

## 📁 Repository Structure

```text
PulseStream/
├── docs/
│   ├── architecture.md               # Medallion architecture & fault-tolerance deep dive
│   ├── data-sources-and-filtering.md # Custom sources & filtering guide
│   ├── data-dictionary.md            # Schemas, Gold tables & SQL queries
│   └── troubleshooting-and-faq.md    # Fixes & interview talking points
├── broker/
│   └── local_broker.py               # Zero-Docker offset-addressable topic broker (SQLite WAL)
├── warehouse/
│   └── sqlite_store.py               # SQLite Gold warehouse + idempotent upserts + checkpoints
├── config/
│   └── settings.py                   # Centralized env-driven Settings
├── producer/
│   ├── schemas.py                    # Strict validators & PySpark StructType builders
│   └── stream_producer.py            # Clickstream/market event producer with chaos injection
├── scripts/
│   ├── run_pipeline.py               # One-command zero-Docker streaming Medallion pipeline
│   ├── run_local_demo.py             # Pure-Python transformation & aggregation simulator
│   └── benchmark.py                  # Throughput & simulated lag benchmark
├── dashboard/
│   └── app.py                        # Live Streamlit + Plotly dashboard (SQLite/Postgres/JSON)
├── spark_jobs/                       # Optional scale-out PySpark Structured Streaming jobs
│   ├── spark_session.py
│   ├── bronze_ingestion.py
│   ├── silver_cleaning.py
│   └── gold_aggregations.py
├── sql/
│   └── init.sql                      # Optional PostgreSQL Gold warehouse DDL
├── tests/
│   └── test_transformations.py       # Pytest suite (broker, warehouse, pipeline, schemas, Gold)
├── requirements.txt
├── requirements-dev.txt
└── .env.example
```

---

## ⚙️ Key Configuration (`.env`)

| Variable | Default | Description |
| :--- | :--- | :--- |
| `WAREHOUSE_BACKEND` | `sqlite` | Warehouse backend (`sqlite` or `postgres`) |
| `DATA_DIR` | `./data` | Root directory for Bronze/Silver/DLQ/warehouse files |
| `WATERMARK_DELAY` | `10 minutes` | Allowed lateness before dropping stale events |
| `WINDOW_DURATION` | `5 minutes` | Tumbling window size for Gold aggregates |
| `DUPLICATE_RATE` | `0.05` | Chaos probability of duplicate `event_id` (set `0.0` for real data) |
| `LATE_EVENT_RATE` | `0.08` | Chaos probability of late timestamps (set `0.0` for real data) |
| `MALFORMED_RATE` | `0.05` | Chaos probability of malformed payloads (set `0.0` for real data) |
