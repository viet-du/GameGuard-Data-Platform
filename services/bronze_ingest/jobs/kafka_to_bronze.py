"""
Bronze ingest: Kafka → Object Storage (Bronze Layer)

Reads events from Kafka, applies minimal validation, and writes to S3/MinIO
in Parquet format with ingestion_date and hour partitioning.

Key principles:
    - Raw payload is preserved verbatim
    - No silent overwrites (write to new partitions)
    - event_time and ingestion_time are stored separately
    - Schema version is preserved for downstream compatibility
    - Invalid events are written to a quarantine path

Usage:
    python jobs/kafka_to_bronze.py --start-offset 0 --batch-size 10000
"""

from __future__ import annotations

import os
import sys
from datetime import datetime
from typing import Optional

from pyspark.sql import SparkSession, DataFrame
from pyspark.sql.functions import (
    col, to_timestamp, from_unixtime, get_json_object,
    lit, current_timestamp, concat, lpad, substring
)
from pyspark.sql.types import StructType, StructField, StringType, TimestampType, MapType

# Add parent dir to path for shared imports
sys.path.insert(0, os.path.join(os.path.dirname(__file__), "..", "..", "shared"))

from gameguard_common.config import get_settings
from gameguard_common.logging import get_logger, configure_logging

logger = get_logger(__name__)


# ── Bronze Schema ───────────────────────────────────────────────────────────────

BRONZE_SCHEMA = StructType([
    StructField("event_id", StringType(), nullable=False),
    StructField("event_type", StringType(), nullable=False),
    StructField("schema_version", StringType(), nullable=False),
    StructField("player_id", StringType(), nullable=True),
    StructField("match_id", StringType(), nullable=True),
    StructField("event_time", TimestampType(), nullable=True),
    StructField("ingestion_time", TimestampType(), nullable=True),
    StructField("game_version", StringType(), nullable=True),
    StructField("server_id", StringType(), nullable=True),
    StructField("payload", MapType(StringType(), StringType()), nullable=True),
    StructField("raw_json", StringType(), nullable=True),
    StructField("ingested_at", TimestampType(), nullable=False),
])


# ── Kafka → Bronze ──────────────────────────────────────────────────────────────

def create_spark_session(app_name: str = "bronze-ingest") -> SparkSession:
    """Create a Spark session configured for Kafka and S3."""
    settings = get_settings()
    storage = settings.storage

    builder = SparkSession.builder.appName(app_name)

    # MinIO / S3 configuration
    builder = builder.config(
        "spark.hadoop.fs.s3a.endpoint",
        f"http://{storage.endpoint}",
    )
    builder = builder.config("spark.hadoop.fs.s3a.access.key", storage.access_key)
    builder = builder.config("spark.hadoop.fs.s3a.secret.key", storage.secret_key)
    builder = builder.config("spark.hadoop.fs.s3a.path.style.access", "true")
    builder = builder.config("spark.hadoop.fs.s3a.connection.ssl.enabled", "false")

    # General Spark config
    builder = builder.config("spark.sql.shuffle.partitions", "200")
    builder = builder.config("spark.streaming.stopGracefullyOnShutdown", "true")

    # ``spark.driver.memory`` KHÔNG được set ở đây: job chạy qua
    # ``spark-submit --driver-memory ...`` nên heap driver đã được cấp lúc JVM
    # khởi động. Gán lại qua builder ở thời điểm này bị bỏ qua và đè lên giá
    # trị đúng, khiến container vẫn bị OOM-kill dù đã cấp 4g.
    builder = builder.config(
        "spark.driver.maxResultSize",
        os.environ.get("SPARK_DRIVER_MAX_RESULT_SIZE", "512m"),
    )

    return builder.getOrCreate()


def read_from_kafka(
    spark: SparkSession,
    topic: str,
    starting_offsets: str = "earliest",
) -> DataFrame:
    """
    Read events from Kafka as a Spark DataFrame.
    
    Args:
        spark: SparkSession
        topic: Kafka topic name
        starting_offsets: Where to start reading (earliest or latest)
    
    Returns:
        DataFrame with Kafka metadata and raw JSON value
    """
    settings = get_settings()

    df = (
        spark.readStream
        .format("kafka")
        .option("kafka.bootstrap.servers", settings.kafka.bootstrap_servers)
        .option("subscribe", topic)
        .option("startingOffsets", starting_offsets)
        .option("failOnDataLoss", "false")
        .option("kafka.security.protocol", settings.kafka.security_protocol)
        .load()
    )

    return df.select(
        col("key").cast("string").alias("kafka_key"),
        col("timestamp").alias("kafka_timestamp"),
        col("offset").alias("kafka_offset"),
        col("partition").alias("kafka_partition"),
        col("value").cast("string").alias("raw_json"),
    )


def parse_and_validate(df: DataFrame) -> DataFrame:
    """
    Parse JSON and extract bronze schema fields.
    
    Validates required fields are present and casts types correctly.
    Events failing validation are marked with an error column.
    """
    # Extract top-level fields from JSON
    parsed = df.select(
        col("kafka_key"),
        col("kafka_timestamp"),
        col("kafka_offset"),
        col("kafka_partition"),
        col("raw_json"),
        get_json_object(col("raw_json"), "$.event_id").alias("event_id"),
        get_json_object(col("raw_json"), "$.event_type").alias("event_type"),
        get_json_object(col("raw_json"), "$.schema_version").alias("schema_version"),
        get_json_object(col("raw_json"), "$.player_id").alias("player_id"),
        get_json_object(col("raw_json"), "$.match_id").alias("match_id"),
        get_json_object(col("raw_json"), "$.event_time").alias("event_time_str"),
        get_json_object(col("raw_json"), "$.ingestion_time").alias("ingestion_time_str"),
        get_json_object(col("raw_json"), "$.game_version").alias("game_version"),
        get_json_object(col("raw_json"), "$.server_id").alias("server_id"),
        get_json_object(col("raw_json"), "$.payload").alias("payload_json"),
    )

    # Cast timestamps
    bronze = parsed.select(
        "*",
        to_timestamp(col("event_time_str")).alias("event_time"),
        to_timestamp(col("ingestion_time_str")).alias("ingestion_time"),
        current_timestamp().alias("ingested_at"),
    )

    # Add partition columns
    bronze = bronze.withColumn(
        "ingestion_date",
        substring(col("ingestion_time_str"), 1, 10),
    )
    bronze = bronze.withColumn(
        "ingestion_hour",
        lpad(substring(col("ingestion_time_str"), 12, 2), 2, "0"),
    )

    # Mark invalid records
    bronze = bronze.withColumn(
        "is_valid",
        (
            col("event_id").isNotNull()
            & col("event_type").isNotNull()
            & col("event_time").isNotNull()
            & col("player_id").isNotNull()
        ),
    )

    return bronze


def write_bronze(
    df: DataFrame,
    output_path: str,
    checkpoint_path: str,
    valid_only: bool = True,
) -> None:
    """
    Write bronze data to object storage with partitioning.
    
    Layout: bronze/game_events/ingestion_date=YYYY-MM-DD/hour=HH/*.parquet
    
    Args:
        df: Parsed bronze DataFrame
        output_path: S3 base path for bronze layer
        checkpoint_path: Checkpoint directory for streaming
        valid_only: If True, only write valid records; else write all with valid flag
    """
    settings = get_settings()

    if valid_only:
        df = df.filter(col("is_valid") == True)

    query = (
        df.writeStream
        .format("parquet")
        .option("path", output_path)
        .option("checkpointLocation", checkpoint_path)
        .partitionBy("ingestion_date", "ingestion_hour")
        .option("mergeSchema", "false")
        .outputMode("append")
        .trigger(processingTime="30 seconds")
        .start()
    )

    logger.info(
        "bronze_write_started",
        output_path=output_path,
        checkpoint=checkpoint_path,
    )

    query.awaitTermination()


def write_quarantine(
    df: DataFrame,
    quarantine_path: str,
    checkpoint_path: str,
) -> None:
    """
    Write invalid events to quarantine for analysis.
    
    Args:
        df: Parsed bronze DataFrame
        quarantine_path: S3 path for quarantine
        checkpoint_path: Checkpoint directory
    """
    invalid = df.filter(col("is_valid") == False)

    query = (
        invalid.writeStream
        .format("parquet")
        .option("path", quarantine_path)
        .option("checkpointLocation", checkpoint_path)
        .partitionBy("ingestion_date")
        .outputMode("append")
        .trigger(processingTime="60 seconds")
        .start()
    )

    logger.info("quarantine_write_started", path=quarantine_path)
    query.awaitTermination()


def run_batch(
    spark: SparkSession,
    topic: str,
    batch_size: int = 10000,
) -> None:
    """
    Run a batch read from Kafka for backfill / manual runs.
    
    Args:
        spark: SparkSession
        topic: Kafka topic
        batch_size: Max records per batch
    """
    settings = get_settings()
    storage = settings.storage

    # Batch read
    df = (
        spark.read
        .format("kafka")
        .option("kafka.bootstrap.servers", settings.kafka.bootstrap_servers)
        .option("subscribe", topic)
        .option("startingOffsets", "earliest")
        .option("maxOffsetsPerTrigger", str(batch_size))
        .option("failOnDataLoss", "false")
        .load()
    )

    # Parse
    parsed = parse_and_validate(df.select(
        col("key").cast("string").alias("kafka_key"),
        col("timestamp").alias("kafka_timestamp"),
        col("offset").alias("kafka_offset"),
        col("partition").alias("kafka_partition"),
        col("value").cast("string").alias("raw_json"),
    ))

    # Write valid records
    valid = parsed.filter(col("is_valid") == True)
    valid = valid.withColumn(
        "ingestion_date",
        substring(col("ingestion_time_str"), 1, 10),
    )
    valid = valid.withColumn(
        "ingestion_hour",
        lpad(substring(col("ingestion_time_str"), 12, 2), 2, "0"),
    )

    output = f"s3a://{storage.bucket_bronze}/game_events"
    checkpoint = f"s3a://{storage.bucket_bronze}/_checkpoints/bronze_batch"

    logger.info("bronze_batch_write", output=output)

    # Write as batch (overwrite mode for backfill)
    (
        valid.write
        .mode("append")
        .partitionBy("ingestion_date", "ingestion_hour")
        .parquet(output)
    )

    # Write quarantine
    invalid = parsed.filter(col("is_valid") == False)
    if invalid.count() > 0:
        quarantine = f"s3a://{storage.bucket_bronze}/quarantine"
        (
            invalid.write
            .mode("append")
            .partitionBy("ingestion_date")
            .parquet(quarantine)
        )
        logger.warning("bronze_quarantine_records", count=invalid.count())


def main():
    """Main entry point."""
    configure_logging()
    settings = get_settings()
    storage = settings.storage

    logger.info("bronze_ingest_starting")

    spark = create_spark_session()

    topic = settings.kafka.topic_events_raw
    output_path = f"s3a://{storage.bucket_bronze}/game_events"
    checkpoint_path = f"s3a://{storage.bucket_bronze}/_checkpoints/bronze_streaming"
    quarantine_path = f"s3a://{storage.bucket_bronze}/quarantine"

    # Determine mode
    import argparse
    parser = argparse.ArgumentParser()
    parser.add_argument("--batch", action="store_true", help="Run in batch mode")
    parser.add_argument("--batch-size", type=int, default=10000)
    args = parser.parse_args()

    if args.batch:
        run_batch(spark, topic, args.batch_size)
    else:
        # Streaming mode
        kafka_df = read_from_kafka(spark, topic)
        bronze_df = parse_and_validate(kafka_df)

        # Valid stream
        write_bronze(bronze_df, output_path, checkpoint_path)

        # Quarantine stream
        write_quarantine(bronze_df, quarantine_path, checkpoint_path + "_quarantine")

    logger.info("bronze_ingest_stopped")


if __name__ == "__main__":
    main()
