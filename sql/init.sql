-- PulseStream Gold Warehouse Schema (PostgreSQL 16)
-- Composite primary keys enable idempotent foreachBatch upserts from Spark.

CREATE TABLE IF NOT EXISTS gold_clickstream_5m (
    window_start       TIMESTAMPTZ      NOT NULL,
    window_end         TIMESTAMPTZ      NOT NULL,
    product_id         VARCHAR(64)      NOT NULL,
    category           VARCHAR(64)      NOT NULL,
    total_events       BIGINT           NOT NULL DEFAULT 0,
    view_count         BIGINT           NOT NULL DEFAULT 0,
    add_to_cart_count  BIGINT           NOT NULL DEFAULT 0,
    purchase_count     BIGINT           NOT NULL DEFAULT 0,
    unique_users       BIGINT           NOT NULL DEFAULT 0,
    gross_revenue      NUMERIC(14, 2)   NOT NULL DEFAULT 0.00,
    avg_price          NUMERIC(12, 2)   NOT NULL DEFAULT 0.00,
    conversion_rate    NUMERIC(8, 4)    NOT NULL DEFAULT 0.0000,
    avg_latency_ms     NUMERIC(12, 2)   NOT NULL DEFAULT 0.00,
    updated_at         TIMESTAMPTZ      NOT NULL DEFAULT NOW(),
    PRIMARY KEY (window_start, window_end, product_id)
);

CREATE INDEX IF NOT EXISTS idx_clickstream_5m_window_end
    ON gold_clickstream_5m (window_end DESC);

CREATE INDEX IF NOT EXISTS idx_clickstream_5m_category
    ON gold_clickstream_5m (category, window_end DESC);


CREATE TABLE IF NOT EXISTS gold_market_ohlcv_5m (
    window_start       TIMESTAMPTZ      NOT NULL,
    window_end         TIMESTAMPTZ      NOT NULL,
    symbol             VARCHAR(32)      NOT NULL,
    exchange           VARCHAR(32)      NOT NULL,
    open_price         NUMERIC(16, 4)   NOT NULL,
    high_price         NUMERIC(16, 4)   NOT NULL,
    low_price          NUMERIC(16, 4)   NOT NULL,
    close_price        NUMERIC(16, 4)   NOT NULL,
    vwap               NUMERIC(16, 4)   NOT NULL,
    total_volume       NUMERIC(18, 4)   NOT NULL,
    trade_count        BIGINT           NOT NULL DEFAULT 0,
    avg_spread         NUMERIC(14, 4)   NOT NULL DEFAULT 0.0000,
    avg_latency_ms     NUMERIC(12, 2)   NOT NULL DEFAULT 0.00,
    updated_at         TIMESTAMPTZ      NOT NULL DEFAULT NOW(),
    PRIMARY KEY (window_start, window_end, symbol)
);

CREATE INDEX IF NOT EXISTS idx_market_ohlcv_5m_symbol_window
    ON gold_market_ohlcv_5m (symbol, window_end DESC);


CREATE TABLE IF NOT EXISTS gold_dlq_summary_5m (
    window_start       TIMESTAMPTZ      NOT NULL,
    window_end         TIMESTAMPTZ      NOT NULL,
    stream_name        VARCHAR(32)      NOT NULL,
    error_reason       VARCHAR(128)     NOT NULL,
    error_count        BIGINT           NOT NULL DEFAULT 0,
    updated_at         TIMESTAMPTZ      NOT NULL DEFAULT NOW(),
    PRIMARY KEY (window_start, window_end, stream_name, error_reason)
);

CREATE INDEX IF NOT EXISTS idx_dlq_summary_5m_window_end
    ON gold_dlq_summary_5m (window_end DESC);
