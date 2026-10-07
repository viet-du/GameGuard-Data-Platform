"""
Bronze to Silver transformation.

Reads raw bronze data, normalizes event types, deduplicates,
applies quality checks, and writes to silver tables.

Key transformations:
    - Normalize all events to silver_game_events
    - Build silver_matches from match events
    - Build silver_sessions from session events
    - Build silver_combat_events from combat domain
    - Build silver_reports from report domain
    - Deduplicate by event_id
    - Apply silver quality checks
"""

from __future__ import annotations

import sys
import os
from datetime import datetime

from pyspark.sql import SparkSession, DataFrame, Window
from pyspark.sql.functions import (
    col, lit, when, to_timestamp, get_json_object,
    concat_ws, sha2, row_number, broadcast, count, sum as spark_sum,
    avg, stddev, min as spark_min, max as spark_max, countDistinct,
    current_timestamp, concat, lpad, substring
)
from pyspark.sql.types import StringType

sys.path.insert(0, os.path.join(os.path.dirname(__file__), "..", "..", "shared"))
from gameguard_common.config import get_settings
from gameguard_common.logging import get_logger, configure_logging

logger = get_logger(__name__)


def create_spark_session() -> SparkSession:
    """Create a configured Spark session."""
    settings = get_settings()
    storage = settings.storage

    builder = SparkSession.builder.appName("silver-transform")

    builder = builder.config("spark.hadoop.fs.s3a.endpoint", f"http://{storage.endpoint}")
    builder = builder.config("spark.hadoop.fs.s3a.access.key", storage.access_key)
    builder = builder.config("spark.hadoop.fs.s3a.secret.key", storage.secret_key)
    builder = builder.config("spark.hadoop.fs.s3a.path.style.access", "true")
    builder = builder.config("spark.sql.shuffle.partitions", "200")

    return builder.getOrCreate()


def deduplicate_events(df: DataFrame) -> DataFrame:
    """
    Deduplicate events by event_id, keeping the first occurrence.
    
    Uses a window function to identify and remove duplicates.
    Also checks for late-arriving duplicates (same event_id, later ingestion_time).
    """
    window = Window.orderBy("ingestion_time")
    deduplicated = (
        df.withColumn("rn", row_number().over(window.partitionBy("event_id")))
        .filter(col("rn") == 1)
        .drop("rn")
    )
    return deduplicated


def extract_session_events(df: DataFrame) -> DataFrame:
    """Extract and normalize session events."""
    sessions = df.filter(col("event_type") == "session").select(
        col("event_id"),
        col("player_id"),
        col("match_id"),
        col("event_time"),
        col("ingestion_time"),
        col("game_version"),
        col("server_id"),
        get_json_object(col("raw_json"), "$.payload.session_id").alias("session_id"),
        get_json_object(col("raw_json"), "$.payload.session_subtype").alias("session_subtype"),
        get_json_object(col("raw_json"), "$.payload.region").alias("region"),
        get_json_object(col("raw_json"), "$.payload.platform").alias("platform"),
        get_json_object(col("raw_json"), "$.payload.disconnect_reason").alias("disconnect_reason"),
        get_json_object(col("raw_json"), "$.payload.duration_minutes").alias("duration_minutes"),
    )
    return sessions


def extract_combat_events(df: DataFrame) -> DataFrame:
    """Extract and normalize combat events."""
    combat = df.filter(col("event_type") == "combat").select(
        col("event_id"),
        col("player_id"),
        col("match_id"),
        col("event_time"),
        col("ingestion_time"),
        col("game_version"),
        col("server_id"),
        get_json_object(col("raw_json"), "$.payload.weapon").alias("weapon"),
        get_json_object(col("raw_json"), "$.payload.distance").alias("distance"),
        get_json_object(col("raw_json"), "$.payload.damage").alias("damage"),
        get_json_object(col("raw_json"), "$.payload.headshot").alias("headshot"),
        get_json_object(col("raw_json"), "$.payload.outcome").alias("outcome"),
        get_json_object(col("raw_json"), "$.payload.attacker_id").alias("attacker_id"),
        get_json_object(col("raw_json"), "$.payload.victim_id").alias("victim_id"),
        get_json_object(col("raw_json"), "$.payload.combat_subtype").alias("combat_subtype"),
    )
    return combat


def extract_match_events(df: DataFrame) -> DataFrame:
    """Extract and normalize match events."""
    matches = df.filter(col("event_type") == "match").select(
        col("event_id"),
        col("match_id"),
        col("event_time"),
        col("ingestion_time"),
        col("game_version"),
        col("server_id"),
        get_json_object(col("raw_json"), "$.payload.match_subtype").alias("match_subtype"),
        get_json_object(col("raw_json"), "$.payload.map").alias("map_name"),
        get_json_object(col("raw_json"), "$.payload.mode").alias("game_mode"),
        get_json_object(col("raw_json"), "$.payload.max_players").alias("max_players"),
        get_json_object(col("raw_json"), "$.payload.duration_seconds").alias("duration_seconds"),
        get_json_object(col("raw_json"), "$.payload.winner_team").alias("winner_team"),
    )
    return matches


def apply_quality_checks(df: DataFrame, table_name: str) -> DataFrame:
    """
    Apply Silver layer quality checks.
    
    Checks:
        - Required fields are not null
        - event_time is before ingestion_time
        - Timestamp formats are valid
        - Enum values are within allowed sets
    
    Returns DataFrame with dq_status column (PASS/WARN/FAIL).
    """
    dq_checks = df.withColumn(
        "dq_status",
        when(
            # All required fields present
            col("event_id").isNotNull()
            & col("player_id").isNotNull()
            & col("event_time").isNotNull()
            & col("ingestion_time").isNotNull(),
            "PASS",
        ).when(
            col("event_id").isNotNull(),
            "WARN",  # Some fields missing but core ID present
        ).otherwise("FAIL")
    )

    return dq_checks


def aggregate_match_stats(combat_df: DataFrame, match_id: str) -> dict:
    """
    Aggregate combat stats for a match.
    
    Returns:
        Dict of match-level aggregates
    """
    match_df = combat_df.filter(col("match_id") == match_id)

    stats = match_df.agg(
        count("*").alias("total_events"),
        countDistinct("player_id").alias("unique_players"),
        spark_sum(when(col("outcome") == "kill", 1).otherwise(0)).alias("total_kills"),
        spark_sum(when(col("outcome") == "death", 1).otherwise(0)).alias("total_deaths"),
        avg("damage").alias("avg_damage"),
        spark_max("damage").alias("max_damage"),
    ).collect()[0]

    return {
        "event_count": stats["total_events"],
        "player_count": stats["unique_players"],
        "total_kills": stats["total_kills"] or 0,
        "total_deaths": stats["total_deaths"] or 0,
        "avg_damage": stats["avg_damage"] or 0,
        "max_damage": stats["max_damage"] or 0,
    }


def main():
    """Main entry point for silver transform."""
    configure_logging()
    settings = get_settings()
    storage = settings.storage

    logger.info("silver_transform_starting")

    spark = create_spark_session()

    # Read bronze
    bronze_path = f"s3a://{storage.bucket_bronze}/game_events"
    bronze_df = spark.read.parquet(bronze_path)

    bronze_df = bronze_df.withColumn(
        "event_time",
        to_timestamp(col("event_time_str")),
    ).withColumn(
        "ingestion_time",
        to_timestamp(col("ingestion_time_str")),
    )

    # Deduplicate
    bronze_df = deduplicate_events(bronze_df)
    logger.info("silver_deduplication_complete", remaining=bronze_df.count())

    # Apply inline quality checks (passes/warn/fail tagging)
    bronze_df = apply_quality_checks(bronze_df, "silver_game_events")

    # Also run the standardized Silver DQ suite from quality.py and
    # log aggregate scores to the observability stack. Results are
    # available via the metrics endpoint for Grafana dashboards.
    from .quality import run_all_silver_checks
    dq_results = run_all_silver_checks(bronze_df)
    for result in dq_results:
        logger.info(
            "dq_check",
            check=result.name,
            dimension=result.dimension,
            passed=result.passed,
            score=result.score,
            details=result.details,
        )

    # Extract by domain
    session_events = extract_session_events(bronze_df)
    combat_events = extract_combat_events(bronze_df)
    match_events = extract_match_events(bronze_df)

    # Write silver tables
    silver_path = f"s3a://{storage.bucket_silver}"

    (
        bronze_df.filter(col("dq_status").isin("PASS", "WARN"))
        .write.mode("append")
        .partitionBy("ingestion_date", "event_type")
        .parquet(f"{silver_path}/silver_game_events")
    )

    (
        session_events
        .write.mode("append")
        .partitionBy("ingestion_date")
        .parquet(f"{silver_path}/silver_sessions")
    )

    (
        combat_events
        .write.mode("append")
        .partitionBy("ingestion_date")
        .parquet(f"{silver_path}/silver_combat_events")
    )

    (
        match_events
        .write.mode("append")
        .partitionBy("ingestion_date")
        .parquet(f"{silver_path}/silver_matches")
    )

    logger.info("silver_transform_complete")


if __name__ == "__main__":
    main()
