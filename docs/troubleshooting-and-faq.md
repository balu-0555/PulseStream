# Troubleshooting & Interview FAQ

## Common Issues

### 1. `ModuleNotFoundError: No module named 'config'` when running Streamlit
Streamlit adds `dashboard/` instead of the repo root to `sys.path`. This is already fixed in `dashboard/app.py`. Always launch from the repository root:
```bash
streamlit run dashboard/app.py
```

### 2. Dashboard says "No Gold-layer metrics found yet"
Generate data first:
```bash
python -m scripts.run_pipeline --batches 5 --batch-size 50 --interval 0.5 --reset
```
Then refresh the browser tab.

### 3. `No module named 'streamlit'` or `'plotly'`
Install the optional dashboard packages:
```bash
pip install streamlit plotly pandas
```

### 4. Want a clean slate?
Pass `--reset` to `run_pipeline` to wipe and recreate `data/warehouse/broker.db` and `data/warehouse/pulsestream.db`:
```bash
python -m scripts.run_pipeline --batches 5 --batch-size 50 --interval 0.5 --reset
```

### 5. Can I use my own real data instead of simulated data?
Yes — see [Using Your Own Data Source & Custom Filtering](data-sources-and-filtering.md).

---

## Interview Talking Points

- **Batch vs. Streaming**: Batch runs on a schedule (hourly/daily) for historical reporting and lower operational complexity; streaming processes events continuously for low-latency alerts, fraud detection, and live dashboards.
- **Why Medallion Architecture (Bronze → Silver → Gold)?**
  - **Bronze** keeps raw untouched data for auditability and replay.
  - **Silver** enforces schemas, deduplicates, handles late data, and quarantines bad payloads to a DLQ.
  - **Gold** pre-aggregates business metrics (5-minute windows) so dashboards stay fast and cheap.
- **How do offsets & checkpoints prevent data loss?** Offsets are committed **after** Silver and Gold writes succeed. If the process crashes mid-batch, restarting replays from the last committed offset, and idempotent upserts prevent duplicate Gold rows.
- **What is a watermark?** A moving time boundary (10 minutes here) telling the streaming engine how long to wait for late-arriving events before finalizing/evicting state so memory doesn't grow forever.
- **Why SQLite WAL locally & Kafka/Spark/Postgres for scale?** SQLite WAL gives real durability, offset tracking, and SQL querying with zero infrastructure overhead on a laptop; the same architecture maps cleanly to Kafka, PySpark Structured Streaming, and PostgreSQL (`spark_jobs/` and `sql/init.sql`) when event volume outgrows a single machine.
