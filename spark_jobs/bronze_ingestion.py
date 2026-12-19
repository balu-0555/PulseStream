"""Bronze layer: ingest untouched raw events from Apache Kafka into Parquet/Delta.

Stores the raw payload string verbatim alongside Kafka audit metadata
(topic, partition, offset, kafka_timestamp, ingested_at) so downstream layers
can be safely replayed at any time.
"""

from __future__ import annotations

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F
from pyspark.sql.streaming import StreamingQuery

from config.settings import Settings, load_settings
from spark_jobs.spark_session import build_spark_session


def read_kafka_stream(spark: SparkSession, bootstrap_servers: str, topic: str) -> DataFrame:
    """Subscribe to a Kafka topic and attach Bronze ingestion audit columns."""
    raw_df = (
        spark.readStream.format("kafka")
        .option("kafka.bootstrap.servers", bootstrap_servers)
        .option("subscribe", topic)
        .option("startingOffsets", "earliest")
        .option("failOnDataLoss", "false")
        .load()
    )

    return raw_df.select(
        F.col("key").cast("string").alias("kafka_key"),
        F.col("value").cast("string").alias("raw_payload"),
        F.col("topic").alias("kafka_topic"),
        F.col("partition").alias("kafka_partition"),
        F.col("offset").alias("kafka_offset"),
        F.col("timestamp").alias("kafka_timestamp"),
        F.current_timestamp().alias("ingested_at"),
        F.to_date(F.current_timestamp()).alias("ingestion_date"),
    )


def start_bronze_query(
    stream_df: DataFrame,
    output_path: str,
    checkpoint_path: str,
    settings: Settings,
    query_name: str,
) -> StreamingQuery:
    """Write a Bronze streaming DataFrame with checkpointing and date partitioning."""
    return (
        stream_df.writeStream.queryName(query_name)
        .format(settings.storage_format)
        .outputMode("append")
        .option("path", output_path)
        .option("checkpointLocation", checkpoint_path)
        .partitionBy("ingestion_date")
        .trigger(processingTime=settings.trigger_interval)
        .start()
    )


def main() -> None:
    settings = load_settings()
    spark = build_spark_session("PulseStream-Bronze-Ingestion", settings)

    clickstream_bronze = read_kafka_stream(
        spark, settings.kafka_bootstrap_servers, settings.clickstream_topic
    )
    market_bronze = read_kafka_stream(
        spark, settings.kafka_bootstrap_servers, settings.market_topic
    )

    q_click = start_bronze_query(
        clickstream_bronze,
        output_path=settings.bronze_clickstream_path,
        checkpoint_path=str(settings.checkpoint_dir / "bronze" / "clickstream"),
        settings=settings,
        query_name="bronze_clickstream",
    )
    q_market = start_bronze_query(
        market_bronze,
        output_path=settings.bronze_market_path,
        checkpoint_path=str(settings.checkpoint_dir / "bronze" / "market"),
        settings=settings,
        query_name="bronze_market",
    )

    try:
        spark.streams.awaitAnyTermination()
    finally:
        for query in (q_click, q_market):
            if query.isActive:
                query.stop()
        spark.stop()


if __name__ == "__main__":
    main()
