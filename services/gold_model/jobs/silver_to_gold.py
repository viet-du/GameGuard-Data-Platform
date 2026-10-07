"""
Silver to Gold transformation orchestrator.

Builds the analytical gold layer:
    - fact_match_player: Per-match player stats
    - fact_player_daily: Daily player aggregates
    - fact_player_rolling: Rolling window features (5/10/20 match windows)
    - dim_player: Player dimension
    - dim_match: Match dimension
    - dim_game_version: Version dimension
    - dim_server: Server dimension

Loads results into PostgreSQL warehouse.

Feature-building logic is split into dedicated modules:
    - match_features.build_fact_match_player
    - player_features.build_fact_player_daily
    - rolling_features.build_fact_player_rolling
This module wires them together and handles I/O.
"""

from __future__ import annotations

import os
import sys

sys.path.insert(0, os.path.join(os.path.dirname(__file__), "..", "..", "shared"))

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql.functions import current_timestamp

from gameguard_common.config import get_settings
from gameguard_common.logging import configure_logging, get_logger

# Re-export feature builders from dedicated modules so callers can
# import them from a single namespace.
from .match_features import build_fact_match_player
from .player_features import build_fact_player_daily
from .rolling_features import build_fact_player_rolling
from .warehouse_loader import load_to_postgres

__all__ = [
    "build_fact_match_player",
    "build_fact_player_daily",
    "build_fact_player_rolling",
    "load_to_postgres",
    "create_spark_session",
    "main",
]

logger = get_logger(__name__)


def create_spark_session() -> SparkSession:
    """Create a configured SparkSession for Gold-layer jobs."""
    settings = get_settings()
    storage = settings.storage

    builder = SparkSession.builder.appName("gold-model")

    builder = builder.config("spark.hadoop.fs.s3a.endpoint", f"http://{storage.endpoint}")
    builder = builder.config("spark.hadoop.fs.s3a.access.key", storage.access_key)
    builder = builder.config("spark.hadoop.fs.s3a.secret.key", storage.secret_key)
    builder = builder.config("spark.hadoop.fs.s3a.path.style.access", "true")
    builder = builder.config("spark.sql.shuffle.partitions", "200")

    # PostgreSQL JDBC
    pg = settings.postgres
    builder = builder.config(
        "spark.driver.extraClassPath",
        "/opt/spark/jars/postgresql-42.7.1.jar",
    )

    return builder.getOrCreate()


def main() -> None:
    """Entry point for the Silver → Gold transformation job."""
    configure_logging()
    settings = get_settings()
    storage = settings.storage

    logger.info("gold_transform_starting")

    spark = create_spark_session()

    # Read silver combat events
    silver_combat_path = f"s3a://{storage.bucket_silver}/silver_combat_events"
    combat_df = spark.read.parquet(silver_combat_path)

    # Build fact tables
    logger.info("building_fact_match_player")
    fmp = build_fact_match_player(combat_df).withColumn("updated_at", current_timestamp())

    logger.info("building_fact_player_daily")
    fpd = build_fact_player_daily(combat_df).withColumn("updated_at", current_timestamp())

    logger.info("building_fact_player_rolling")
    fpr = build_fact_player_rolling(combat_df, windows=[5, 10, 20]).withColumn(
        "updated_at", current_timestamp()
    )

    # Load to PostgreSQL
    load_to_postgres(fmp, "fact_match_player", settings)
    load_to_postgres(fpd, "fact_player_daily", settings)
    load_to_postgres(fpr, "fact_player_rolling", settings)

    # Write to gold storage as backup
    gold_path = f"s3a://{storage.bucket_gold}"
    fmp.write.mode("append").partitionBy("match_id").parquet(f"{gold_path}/fact_match_player")
    fpd.write.mode("append").partitionBy("stat_date").parquet(f"{gold_path}/fact_player_daily")
    fpr.write.mode("append").parquet(f"{gold_path}/fact_player_rolling")

    logger.info("gold_transform_complete")


if __name__ == "__main__":
    main()
