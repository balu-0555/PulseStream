# Data Dictionary & SQL Examples

All Gold tables live in `data/warehouse/pulsestream.db` (SQLite WAL) by default, and mirror the PostgreSQL schema in `sql/init.sql`.

---

## 1. Input Event Schemas (Bronze → Silver Contract)

### Clickstream Event (`clickstream.raw`)
| Field | Type | Required | Rules |
| :--- | :--- | :--- | :--- |
| `event_id` | string | Yes | Non-empty unique ID (used for deduplication) |
| `event_type` | string | No | Defaults to `"clickstream"` |
| `timestamp` | ISO-8601 string | Yes | Converted to UTC `event_ts` |
| `user_id` | string | Yes | Non-empty string |
| `session_id` | string | Yes | Non-empty string |
| `product_id` | string | Yes | Non-empty string |
| `category` | string | Yes | Non-empty string |
| `action` | string | Yes | One of: `view`, `click`, `add_to_cart`, `remove_from_cart`, `purchase` |
| `price` | float | Yes | Must be `> 0` |
| `quantity` | int | No | Positive integer (default `1`) |
| `device` | string | No | One of: `desktop`, `mobile`, `tablet` |
| `country` | string | No | Uppercased country code (default `"UNKNOWN"`) |
| `referrer` | string | No | Lowercased source (default `"direct"`) |
| `schema_version` | int | No | Must equal `1` |

### Market Tick Event (`market.raw`)
| Field | Type | Required | Rules |
| :--- | :--- | :--- | :--- |
| `event_id` | string | Yes | Non-empty unique ID (used for deduplication) |
| `event_type` | string | No | Defaults to `"market"` |
| `timestamp` | ISO-8601 string | Yes | Converted to UTC `event_ts` |
| `symbol` | string | Yes | Uppercased ticker (e.g., `AAPL`, `BTC-USD`) |
| `exchange` | string | Yes | Uppercased exchange name |
| `price` | float | Yes | Must be `> 0` |
| `volume` | float | Yes | Must be `> 0` |
| `bid` | float | Yes | Must be `> 0` |
| `ask` | float | Yes | Must be `>= bid` |
| `side` | string | Yes | `buy` or `sell` |
| `schema_version` | int | No | Must equal `1` |

---

## 2. Gold Warehouse Tables

### `gold_clickstream_5m`
Primary key: `(window_start, window_end, product_id)`

| Column | Type | Description |
| :--- | :--- | :--- |
| `window_start` | TEXT / TIMESTAMPTZ | Start of 5-minute UTC tumbling window |
| `window_end` | TEXT / TIMESTAMPTZ | End of 5-minute UTC tumbling window |
| `product_id` | TEXT | Product identifier |
| `category` | TEXT | Product category |
| `total_events` | INTEGER | Total valid deduplicated events in window |
| `view_count` | INTEGER | Count of `view` events |
| `add_to_cart_count` | INTEGER | Count of `add_to_cart` events |
| `purchase_count` | INTEGER | Count of `purchase` events |
| `unique_users` | INTEGER | Distinct `user_id` count |
| `gross_revenue` | REAL | Sum of `price * quantity` for purchases |
| `avg_price` | REAL | Average unit price across events |
| `conversion_rate` | REAL | `purchase_count / view_count` (0 if no views) |
| `avg_latency_ms` | REAL | Average ingestion lag in milliseconds |
| `updated_at` | TEXT / TIMESTAMPTZ | Last upsert timestamp |

### `gold_market_ohlcv_5m`
Primary key: `(window_start, window_end, symbol)`

| Column | Type | Description |
| :--- | :--- | :--- |
| `window_start` | TEXT / TIMESTAMPTZ | Start of 5-minute UTC tumbling window |
| `window_end` | TEXT / TIMESTAMPTZ | End of 5-minute UTC tumbling window |
| `symbol` | TEXT | Ticker symbol |
| `exchange` | TEXT | Exchange name |
| `open_price` | REAL | First trade price in window |
| `high_price` | REAL | Highest trade price in window |
| `low_price` | REAL | Lowest trade price in window |
| `close_price` | REAL | Last trade price in window |
| `vwap` | REAL | Volume-Weighted Average Price: `sum(price * volume) / sum(volume)` |
| `total_volume` | REAL | Total traded volume |
| `trade_count` | INTEGER | Number of valid ticks in window |
| `avg_spread` | REAL | Average `ask - bid` spread |
| `avg_latency_ms` | REAL | Average ingestion lag in milliseconds |
| `updated_at` | TEXT / TIMESTAMPTZ | Last upsert timestamp |

### `gold_dlq_summary_5m`
Primary key: `(window_start, window_end, stream_name, error_reason)`

| Column | Type | Description |
| :--- | :--- | :--- |
| `window_start` | TEXT / TIMESTAMPTZ | Start of 5-minute UTC window |
| `window_end` | TEXT / TIMESTAMPTZ | End of 5-minute UTC window |
| `stream_name` | TEXT | `clickstream` or `market` |
| `error_reason` | TEXT | Validation failure code (e.g., `malformed_json`, `invalid_price`) |
| `error_count` | INTEGER | Number of quarantined events |
| `updated_at` | TEXT / TIMESTAMPTZ | Last upsert timestamp |

### `pipeline_checkpoints`
Primary key: `(consumer_name)`

| Column | Type | Description |
| :--- | :--- | :--- |
| `consumer_name` | TEXT | Logical consumer ID (e.g., `bronze:clickstream.raw`) |
| `last_offset` | INTEGER | Last successfully processed broker offset |
| `updated_at` | TEXT | Timestamp of last checkpoint commit |

---

## 3. Useful SQL Queries (SQLite)

Run with Python:
```bash
python -c "import sqlite3; c=sqlite3.connect('data/warehouse/pulsestream.db'); print(c.execute('SELECT product_id, SUM(gross_revenue) FROM gold_clickstream_5m GROUP BY product_id ORDER BY 2 DESC').fetchall())"
```

Top products by revenue:
```sql
SELECT product_id, category, SUM(purchase_count) AS orders, ROUND(SUM(gross_revenue), 2) AS revenue
FROM gold_clickstream_5m
GROUP BY product_id, category
ORDER BY revenue DESC;
```

Latest 5-minute market summary:
```sql
SELECT symbol, open_price, high_price, low_price, close_price, vwap, total_volume
FROM gold_market_ohlcv_5m
ORDER BY window_end DESC, symbol ASC
LIMIT 20;
```

DLQ breakdown by error type:
```sql
SELECT stream_name, error_reason, SUM(error_count) AS total_errors
FROM gold_dlq_summary_5m
GROUP BY stream_name, error_reason
ORDER BY total_errors DESC;
```
