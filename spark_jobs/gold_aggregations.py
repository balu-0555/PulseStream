"""Gold layer: 5-minute tumbling window aggregations + idempotent Postgres sync.

Reads cleaned Silver Parquet/Delta streams and the DLQ stream, computes
business-ready 5-minute window metrics (clickstream funnel & revenue per product,
market OHLCV candles & VWAP per symbol, DLQ error summaries), persists them to
the Gold lakehouse layer, and upserts batches into PostgreSQL for live BI.
"""

from __future__ import annotations

import logging

from pyspark.sql import DataFrame
from pyspark.sql import functions as F
from pyspark.sql.streaming import StreamingQuery

from config.settings import Settings, load_settings
from spark_jobs.spark_session import build_spark_session

logger = logging.getLogger("pulsestream.gold")


def compute_clickstream_gold(silver_df: DataFrame, watermark: str, window_duration: str) -> DataFrame:
    """Compute 5-minute tumbling window e-commerce KPIs per product & category."""
    return (
        silver_df.withWatermark("event_ts", watermark)
        .groupBy(
            F.window(F.col("event_ts"), window_duration).alias("w"),
            F.col("product_id"),
            F.col("category"),
        )
        .agg(
            F.count("*").alias("total_events"),
            F.sum(F.when(F.col("action") == "view", 1).otherwise(0)).alias("view_count"),
            F.sum(F.when(F.col("action") == "add_to_cart", 1).otherwise(0)).alias("add_to_cart_count"),
            F.sum(F.when(F.col("action") == "purchase", 1).otherwise(0)).alias("purchase_count"),
            F.approx_count_distinct("user_id").alias("unique_users"),
            F.round(
                F.sum(
                    F.when(F.col("action") == "purchase", F.col("price") * F.col("quantity")).otherwise(0.0)
                ),
                2,
            ).alias("gross_revenue"),
            F.round(F.avg("price"), 2).alias("avg_price"),
            F.round(F.avg("latency_ms"), 2).alias("avg_latency_ms"),
        )
        .select(
            F.col("w.start").alias("window_start"),
            F.col("w.end").alias("window_end"),
            "product_id",
            "category",
            "total_events",
            "view_count",
            "add_to_cart_count",
            "purchase_count",
            "unique_users",
            "gross_revenue",
            "avg_price",
            F.round(
                F.when(F.col("view_count") > 0, F.col("purchase_count") / F.col("view_count")).otherwise(0.0),
                4,
            ).alias("conversion_rate"),
            "avg_latency_ms",
        )
    )


def compute_market_gold(silver_df: DataFrame, watermark: str, window_duration: str) -> DataFrame:
    """Compute 5-minute OHLCV candles, VWAP, and average spread per symbol."""
    return (
        silver_df.withWatermark("event_ts", watermark)
        .groupBy(
            F.window(F.col("event_ts"), window_duration).alias("w"),
            F.col("symbol"),
            F.col("exchange"),
        )
        .agg(
            F.round(F.min_by("price", "event_ts"), 4).alias("open_price"),
            F.round(F.max("price"), 4).alias("high_price"),
            F.round(F.min("price"), 4).alias("low_price"),
            F.round(F.max_by("price", "event_ts"), 4).alias("close_price"),
            F.round(
                F.sum(F.col("price") * F.col("volume")) / F.sum(F.col("volume")), 4
            ).alias("vwap"),
            F.round(F.sum("volume"), 4).alias("total_volume"),
            F.count("*").alias("trade_count"),
            F.round(F.avg(F.col("ask") - F.col("bid")), 4).alias("avg_spread"),
            F.round(F.avg("latency_ms"), 2).alias("avg_latency_ms"),
        )
        .select(
            F.col("w.start").alias("window_start"),
            F.col("w.end").alias("window_end"),
            "symbol",
            "exchange",
            "open_price",
            "high_price",
            "low_price",
            "close_price",
            "vwap",
            "total_volume",
            "trade_count",
            "avg_spread",
            "avg_latency_ms",
        )
    )


def compute_dlq_summary_gold(dlq_df: DataFrame, watermark: str, window_duration: str) -> DataFrame:
    """Aggregate quarantined DLQ event counts per 5-minute window and error reason."""
    return (
        dlq_df.withWatermark("quarantined_at", watermark)
        .groupBy(
            F.window(F.col("quarantined_at"), window_duration).alias("w"),
            F.col("stream_name"),
            F.col("error_reason"),
        )
        .agg(F.count("*").alias("error_count"))
        .select(
            F.col("w.start").alias("window_start"),
            F.col("w.end").alias("window_end"),
            "stream_name",
            "error_reason",
            "error_count",
        )
    )


def _upsert_postgres_batch(
    batch_df: DataFrame,
    settings: Settings,
    table_name: str,
    columns: list[str],
    conflict_cols: list[str],
) -> None:
    """Idempotently upsert a micro-batch into PostgreSQL via psycopg2."""
    rows = batch_df.collect()
    if not rows:
        return

    import psycopg2
    from psycopg2.extras import execute_values

    values = [tuple(row[col] for col in columns) for row in rows]
    update_cols = [c for c in columns if c not in conflict_cols]
    set_clause = ", ".join(f"{c} = EXCLUDED.{c}" for c in update_cols)
    sql = (
        f"INSERT INTO {table_name} ({', '.join(columns)}) VALUES %s "
        f"ON CONFLICT ({', '.join(conflict_cols)}) DO UPDATE SET {set_clause}, updated_at = NOW()"
    )

    with psycopg2.connect(settings.postgres_dsn) as conn:
        with conn.cursor() as cur:
            execute_values(cur, sql, values)
        conn.commit()


def _make_gold_writer(
    settings: Settings,
    gold_path: str,
    table_name: str,
    columns: list[str],
    conflict_cols: list[str],
):
    def write_batch(batch_df: DataFrame, batch_id: int) -> None:
        if batch_df.isEmpty():
            return
        batch_df.persist()
        try:
            # Persist to lakehouse Gold layer
            batch_df.write.format(settings.storage_format).mode("append").save(gold_path)
            # Sync idempotently to PostgreSQL warehouse
            _upsert_postgres_batch(batch_df, settings, table_name, columns, conflict_cols)
            logger.info("Committed batch %d to %s and %s", batch_id, gold_path, table_name)
        finally:
            batch_df.unpersist()

    return write_batch


def main() -> None:
    settings = load_settings()
    spark = build_spark_session("PulseStream-Gold-Aggregations", settings)

    silver_click = spark.readStream.format(settings.storage_format).load(settings.silver_clickstream_path)
    silver_market = spark.readStream.format(settings.storage_format).load(settings.silver_market_path)
    dlq_stream = spark.readStream.format(settings.storage_format).load(settings.dlq_path)

    click_gold = compute_clickstream_gold(silver_click, settings.watermark_delay, settings.window_duration)
    market_gold = compute_market_gold(silver_market, settings.watermark_delay, settings.window_duration)
    dlq_gold = compute_dlq_summary_gold(dlq_stream, settings.watermark_delay, settings.window_duration)

    click_cols = [
        "window_start",
        "window_end",
        "product_id",
        "category",
        "total_events",
        "view_count",
        "add_to_cart_count",
        "purchase_count",
        "unique_users",
        "gross_revenue",
        "avg_price",
        "conversion_rate",
        "avg_latency_ms",
    ]
    market_cols = [
        "window_start",
        "window_end",
        "symbol",
        "exchange",
        "open_price",
        "high_price",
        "low_price",
        "close_price",
        "vwap",
        "total_volume",
        "trade_count",
        "avg_spread",
        "avg_latency_ms",
    ]
    dlq_cols = ["window_start", "window_end", "stream_name", "error_reason", "error_count"]

    queries: list[StreamingQuery] = [
        click_gold.writeStream.queryName("gold_clickstream_5m")
        .outputMode("update")
        .option("checkpointLocation", str(settings.checkpoint_dir / "gold" / "clickstream_5m"))
        .trigger(processingTime=settings.trigger_interval)
        .foreachBatch(
            _make_gold_writer(
                settings,
                settings.gold_clickstream_path,
                "gold_clickstream_5m",
                click_cols,
                ["window_start", "window_end", "product_id"],
            )
        )
        .start(),
        market_gold.writeStream.queryName("gold_market_ohlcv_5m")
        .outputMode("update")
        .option("checkpointLocation", str(settings.checkpoint_dir / "gold" / "market_ohlcv_5m"))
        .trigger(processingTime=settings.trigger_interval)
        .foreachBatch(
            _make_gold_writer(
                settings,
                settings.gold_market_path,
                "gold_market_ohlcv_5m",
                market_cols,
                ["window_start", "window_end", "symbol"],
            )
        )
        .start(),
        dlq_gold.writeStream.queryName("gold_dlq_summary_5m")
        .outputMode("update")
        .option("checkpointLocation", str(settings.checkpoint_dir / "gold" / "dlq_summary_5m"))
        .trigger(processingTime=settings.trigger_interval)
        .foreachBatch(
            _make_gold_writer(
                settings,
                settings.gold_dlq_summary_path,
                "gold_dlq_summary_5m",
                dlq_cols,
                ["window_start", "window_end", "stream_name", "error_reason"],
            )
        )
        .start(),
    ]

    try:
        spark.streams.awaitAnyTermination()
    finally:
        for query in queries:
            if query.isActive:
                query.stop()
        spark.stop()


if __name__ == "__main__":
    main()
