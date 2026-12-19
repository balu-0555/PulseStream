# Using Your Own Data Source & Custom Filtering

**Short answer: Yes.** PulseStream separates **data ingestion**, **schema validation/filtering**, and **Gold aggregation**, so you can plug in your own data source and filter events however you like.

---

## 1. Plugging In Your Own Data Source

Right now, `scripts/run_pipeline.py` uses `EventGenerator` from `producer/stream_producer.py` to generate simulated clickstream and market events. You can feed **any** source into `LocalTopicBroker` as long as each event is published as a JSON string matching the schema in `producer/schemas.py`.

### Supported Source Ideas
- **Your own CSV / JSONL file** (e.g., Kaggle e-commerce clicks or historical stock data)
- **Public REST APIs** (e.g., CoinGecko, Alpha Vantage, Finnhub, DummyJSON)
- **Live WebSockets** (e.g., Binance or Coinbase public market ticker streams)
- **Your own website / app logs**

### Example A: Feed Your Own JSONL File into the Broker

```python
from datetime import datetime, timezone
from pathlib import Path
from broker.local_broker import LocalTopicBroker

broker = LocalTopicBroker("data/warehouse/broker.db")

for line in Path("my_events.jsonl").read_text(encoding="utf-8").splitlines():
    if line.strip():
        broker.publish(
            topic="clickstream.raw",  # or "market.raw"
            key="custom",
            payload=line,
            published_at=datetime.now(timezone.utc),
        )
```

### Example B: Feed a Live Public API (e.g., Crypto Price) into `market.raw`

```python
import json
import uuid
from datetime import datetime, timezone
from broker.local_broker import LocalTopicBroker

broker = LocalTopicBroker("data/warehouse/broker.db")

# Replace this dict with values returned from any REST API or WebSocket
price = 68500.0
event = {
    "event_id": str(uuid.uuid4()),
    "event_type": "market",
    "timestamp": datetime.now(timezone.utc).isoformat(),
    "symbol": "BTC-USD",
    "exchange": "COINBASE",
    "price": price,
    "volume": 1.25,
    "bid": price - 5.0,
    "ask": price + 5.0,
    "side": "buy",
    "schema_version": 1,
}
broker.publish("market.raw", key="BTC-USD", payload=json.dumps(event))
```

### Example C: Bring a Completely Custom Schema

If your data has different columns (for example, weather sensors or IoT logs):
1. Add a new validator function in `producer/schemas.py` (following the `(normalized_event, error_reason)` return pattern).
2. Add a matching aggregation function in `scripts/run_local_demo.py` (or a new SQLite table in `warehouse/sqlite_store.py`).
3. Add a new tab in `dashboard/app.py` to visualize it.

---

## 2. How to Filter Your Data

You can filter data at **three** different places depending on what you want:

### Option 1: Validation Rules (Reject Bad Data → DLQ)
Edit `producer/schemas.py` to enforce business rules. Any record that fails is automatically sent to the **Dead-Letter Queue** (`data/dlq/`) with a reason:

- **Only allow specific symbols** (in `validate_market_payload`):
  ```python
  ALLOWED_SYMBOLS = {"AAPL", "MSFT", "BTC-USD"}
  symbol = data["symbol"].strip().upper()
  if symbol not in ALLOWED_SYMBOLS:
      return None, "filtered_symbol"
  ```
- **Only allow specific actions or countries** (in `validate_clickstream_payload`):
  ```python
  if data.get("country", "").upper() not in {"US", "IN", "GB"}:
      return None, "filtered_country"
  ```
- **Drop events below a minimum price or volume**:
  ```python
  if float(price) < 10.0:
      return None, "price_below_threshold"
  ```

### Option 2: Filter Inside the Silver Stream (Keep in Broker, Exclude from Gold)
In `scripts/run_pipeline.py` (or `scripts/run_local_demo.py`), filter the `new_silver_click` / `new_silver_market` list before passing it to Gold aggregations:

```python
# Keep only purchases and add_to_cart events
new_silver_click = [e for e in new_silver_click if e["action"] in {"add_to_cart", "purchase"}]

# Keep only high-volume market ticks
new_silver_market = [e for e in new_silver_market if e["volume"] >= 10.0]
```

### Option 3: Filter Live in SQL / Dashboard
Because all Gold windows are stored in SQLite (`data/warehouse/pulsestream.db`), you can query any slice without changing the pipeline:

```sql
-- Only electronics purchases with revenue > $500
SELECT window_start, product_id, purchase_count, gross_revenue
FROM gold_clickstream_5m
WHERE category = 'electronics' AND gross_revenue > 500
ORDER BY window_end DESC;
```

Or add Streamlit sidebar filters (`st.multiselect`, `st.slider`) inside `dashboard/app.py` to let users slice by category, symbol, or date interactively.

---

## 3. Adjusting Time Windows & Watermarks

- **Watermark lateness** (default `10` minutes): change `watermark_minutes` in `process_silver_stream(...)`.
- **Tumbling window size** (default `5` minutes): change `window_minutes` in `aggregate_clickstream_gold(...)` and `aggregate_market_gold(...)`.
- **Chaos rates** (duplicates, late events, malformed JSON): set `DUPLICATE_RATE`, `LATE_EVENT_RATE`, and `MALFORMED_RATE` in `.env` (or set them to `0.0` when ingesting real production data).
