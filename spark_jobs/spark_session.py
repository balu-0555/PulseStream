"""Shared SparkSession factory configured for Kafka, Parquet/Delta, and Postgres."""

from __future__ import annotations

from pyspark.sql import SparkSession

from config.settings import Settings


def build_spark_session(app_name: str, settings: Settings) -> SparkSession:
    """Create a configured SparkSession for Structured Streaming jobs."""
    packages = [
        "org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.3",
        "org.postgresql:postgresql:42.7.4",
    ]
    if settings.storage_format == "delta":
        packages.append("io.delta:delta-spark_2.12:3.2.1")

    builder = (
        SparkSession.builder.appName(app_name)
        .config("spark.jars.packages", ",".join(packages))
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.sql.shuffle.partitions", "4")
        .config("spark.sql.streaming.forceDeleteTempCheckpointLocation", "true")
    )

    if settings.storage_format == "delta":
        builder = builder.config(
            "spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension"
        ).config(
            "spark.sql.catalog.spark_catalog",
            "org.apache.spark.sql.delta.catalog.DeltaCatalog",
        )

    spark = builder.getOrCreate()
    spark.sparkContext.setLogLevel("WARN")
    return spark
