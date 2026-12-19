"""Silver layer: strict schema parsing, DLQ quarantine, watermarking & dedup.

Reads raw Bronze Parquet/Delta streams, parses JSON against strict StructType
contracts, routes corrupt or rule-violating events to a Dead-Letter Queue (DLQ)
table, applies a 10-minute watermark for late-arriving data, and deduplicates
by ``event_id`` within the watermark window.
"""

from __future__ import annotations

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F
from pyspark.sql.streaming import StreamingQuery

from config.settings import Settings, load_settings
from producer.schemas import (
    SUPPORTED_SCHEMA_VERSION,
    VALID_CLICKSTREAM_ACTIONS,
    VALID_DEVICES,
    VALID_MARKET_SIDES,
    get_clickstream_spark_schema,
    get_market_spark_schema,
)
from spark_jobs.spark_session import build_spark_session


def _split_clickstream(bronze_df: DataFrame) -> tuple[DataFrame, DataFrame]:
    parsed = bronze_df.withColumn(
        "parsed", F.from_json(F.col("raw_payload"), get_clickstream_spark_schema())
    ).withColumn(
        "event_ts", F.to_timestamp(F.col("parsed.timestamp"))
    )

    is_valid_action = F.lower(F.col("parsed.action")).isin(list(VALID_CLICKSTREAM_ACTIONS))
    is_valid_device = F.lower(F.coalesce(F.col("parsed.device"), F.lit("unknown"))).isin(
        list(VALID_DEVICES)
    )

    error_reason = (
        F.when(F.col("parsed").isNull(), F.lit("malformed_json"))
        .when(F.col("parsed.event_id").isNull(), F.lit("missing_or_invalid_event_id"))
        .when(F.col("parsed.user_id").isNull(), F.lit("missing_or_invalid_user_id"))
        .when(F.col("parsed.product_id").isNull(), F.lit("missing_or_invalid_product_id"))
        .when(F.col("event_ts").isNull(), F.lit("invalid_timestamp_format"))
        .when(~is_valid_action, F.lit("invalid_action"))
        .when(F.col("parsed.price").isNull() | (F.col("parsed.price") <= 0), F.lit("invalid_price"))
        .when(
            F.col("parsed.quantity").isNull() | (F.col("parsed.quantity") <= 0),
            F.lit("invalid_quantity"),
        )
        .when(~is_valid_device, F.lit("invalid_device"))
        .when(
            F.col("parsed.schema_version") != SUPPORTED_SCHEMA_VERSION,
            F.lit("unsupported_schema_version"),
        )
    )

    annotated = parsed.withColumn("error_reason", error_reason)

    valid_df = (
        annotated.filter(F.col("error_reason").isNull())
        .select(
            F.col("parsed.event_id").alias("event_id"),
            F.lit("clickstream").alias("event_type"),
            F.col("event_ts"),
            F.to_date(F.col("event_ts")).alias("event_date"),
            F.col("parsed.user_id").alias("user_id"),
            F.col("parsed.session_id").alias("session_id"),
            F.col("parsed.product_id").alias("product_id"),
            F.col("parsed.category").alias("category"),
            F.lower(F.col("parsed.action")).alias("action"),
            F.round(F.col("parsed.price"), 2).alias("price"),
            F.col("parsed.quantity").alias("quantity"),
            F.lower(F.col("parsed.device")).alias("device"),
            F.upper(F.coalesce(F.col("parsed.country"), F.lit("UNKNOWN"))).alias("country"),
            F.lower(F.coalesce(F.col("parsed.referrer"), F.lit("direct"))).alias("referrer"),
            F.col("parsed.schema_version").alias("schema_version"),
            F.col("kafka_topic"),
            F.col("kafka_partition"),
            F.col("kafka_offset"),
            F.col("ingested_at"),
            (
                (F.unix_timestamp(F.col("ingested_at")) - F.unix_timestamp(F.col("event_ts"))) * 1000
            ).alias("latency_ms"),
        )
    )

    dlq_df = (
        annotated.filter(F.col("error_reason").isNotNull())
        .select(
            F.lit("clickstream").alias("stream_name"),
            F.col("error_reason"),
            F.col("raw_payload"),
            F.col("kafka_topic"),
            F.col("kafka_partition"),
            F.col("kafka_offset"),
            F.current_timestamp().alias("quarantined_at"),
            F.to_date(F.current_timestamp()).alias("quarantine_date"),
        )
    )

    return valid_df, dlq_df


def _split_market(bronze_df: DataFrame) -> tuple[DataFrame, DataFrame]:
    parsed = bronze_df.withColumn(
        "parsed", F.from_json(F.col("raw_payload"), get_market_spark_schema())
    ).withColumn(
        "event_ts", F.to_timestamp(F.col("parsed.timestamp"))
    )

    is_valid_side = F.lower(F.col("parsed.side")).isin(list(VALID_MARKET_SIDES))

    error_reason = (
        F.when(F.col("parsed").isNull(), F.lit("malformed_json"))
        .when(F.col("parsed.event_id").isNull(), F.lit("missing_or_invalid_event_id"))
        .when(F.col("parsed.symbol").isNull(), F.lit("missing_or_invalid_symbol"))
        .when(F.col("parsed.exchange").isNull(), F.lit("missing_or_invalid_exchange"))
        .when(F.col("event_ts").isNull(), F.lit("invalid_timestamp_format"))
        .when(~is_valid_side, F.lit("invalid_side"))
        .when(F.col("parsed.price").isNull() | (F.col("parsed.price") <= 0), F.lit("invalid_price"))
        .when(F.col("parsed.volume").isNull() | (F.col("parsed.volume") <= 0), F.lit("invalid_volume"))
        .when(F.col("parsed.bid").isNull() | (F.col("parsed.bid") <= 0), F.lit("invalid_bid"))
        .when(
            F.col("parsed.ask").isNull() | (F.col("parsed.ask") < F.col("parsed.bid")),
            F.lit("invalid_ask_spread"),
        )
        .when(
            F.col("parsed.schema_version") != SUPPORTED_SCHEMA_VERSION,
            F.lit("unsupported_schema_version"),
        )
    )

    annotated = parsed.withColumn("error_reason", error_reason)

    valid_df = (
        annotated.filter(F.col("error_reason").isNull())
        .select(
            F.col("parsed.event_id").alias("event_id"),
            F.lit("market").alias("event_type"),
            F.col("event_ts"),
            F.to_date(F.col("event_ts")).alias("event_date"),
            F.upper(F.col("parsed.symbol")).alias("symbol"),
            F.upper(F.col("parsed.exchange")).alias("exchange"),
            F.round(F.col("parsed.price"), 4).alias("price"),
            F.round(F.col("parsed.volume"), 4).alias("volume"),
            F.round(F.col("parsed.bid"), 4).alias("bid"),
            F.round(F.col("parsed.ask"), 4).alias("ask"),
            F.lower(F.col("parsed.side")).alias("side"),
            F.col("parsed.schema_version").alias("schema_version"),
            F.col("kafka_topic"),
            F.col("kafka_partition"),
            F.col("kafka_offset"),
            F.col("ingested_at"),
            (
                (F.unix_timestamp(F.col("ingested_at")) - F.unix_timestamp(F.col("event_ts"))) * 1000
            ).alias("latency_ms"),
        )
    )

    dlq_df = (
        annotated.filter(F.col("error_reason").isNotNull())
        .select(
            F.lit("market").alias("stream_name"),
            F.col("error_reason"),
            F.col("raw_payload"),
            F.col("kafka_topic"),
            F.col("kafka_partition"),
            F.col("kafka_offset"),
            F.current_timestamp().alias("quarantined_at"),
            F.to_date(F.current_timestamp()).alias("quarantine_date"),
        )
    )

    return valid_df, dlq_df


def _write_stream(
    df: DataFrame,
    output_path: str,
    checkpoint_path: str,
    partition_col: str,
    settings: Settings,
    query_name: str,
) -> StreamingQuery:
    return (
        df.writeStream.queryName(query_name)
        .format(settings.storage_format)
        .outputMode("append")
        .option("path", output_path)
        .option("checkpointLocation", checkpoint_path)
        .partitionBy(partition_col)
        .trigger(processingTime=settings.trigger_interval)
        .start()
    )


def main() -> None:
    settings = load_settings()
    spark = build_spark_session("PulseStream-Silver-Cleaning", settings)

    bronze_click = spark.readStream.format(settings.storage_format).load(settings.bronze_clickstream_path)
    bronze_market = spark.readStream.format(settings.storage_format).load(settings.bronze_market_path)

    valid_click, dlq_click = _split_clickstream(bronze_click)
    valid_market, dlq_market = _split_market(bronze_market)

    # Apply watermarking + deduplication within watermark window
    dedup_click = valid_click.withWatermark("event_ts", settings.watermark_delay).dropDuplicatesWithinWatermark(
        ["event_id"]
    )
    dedup_market = valid_market.withWatermark("event_ts", settings.watermark_delay).dropDuplicatesWithinWatermark(
        ["event_id"]
    )

    dlq_union = dlq_click.unionByName(dlq_market)

    queries = [
        _write_stream(
            dedup_click,
            settings.silver_clickstream_path,
            str(settings.checkpoint_dir / "silver" / "clickstream"),
            "event_date",
            settings,
            "silver_clickstream",
        ),
        _write_stream(
            dedup_market,
            settings.silver_market_path,
            str(settings.checkpoint_dir / "silver" / "market"),
            "event_date",
            settings,
            "silver_market",
        ),
        _write_stream(
            dlq_union,
            settings.dlq_path,
            str(settings.checkpoint_dir / "silver" / "dlq"),
            "quarantine_date",
            settings,
            "silver_dlq",
        ),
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
