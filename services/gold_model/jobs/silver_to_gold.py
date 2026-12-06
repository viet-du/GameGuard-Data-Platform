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
from pyspark.sql.functions import current_timestamp, lit, col, min as spark_min

from gameguard_common.config import get_settings
from gameguard_common.logging import configure_logging, get_logger

# Re-export feature builders from dedicated modules so callers can
# import them from a single namespace.
from match_features import build_fact_match_player
from player_features import build_fact_player_daily
from rolling_features import build_fact_player_rolling
from warehouse_loader import load_to_postgres, truncate_gold_tables

__all__ = [
    "build_fact_match_player",
    "build_fact_player_daily",
    "build_fact_player_rolling",
    "load_to_postgres",
    "truncate_gold_tables",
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
    builder = builder.config("spark.sql.shuffle.partitions", "24")
    builder = builder.config("spark.sql.adaptive.enabled", "true")
    builder = builder.config("spark.sql.adaptive.coalescePartitions.enabled", "true")

    # PostgreSQL JDBC
    pg = settings.postgres
    builder = builder.config(
        "spark.driver.extraClassPath",
        "/opt/spark/jars/postgresql-42.7.1.jar",
    )

    # ``spark.driver.memory`` KHÔNG được set ở đây: job chạy qua
    # ``spark-submit --driver-memory ...`` nên heap driver đã được cấp lúc JVM
    # khởi động. Gán lại qua builder ở thời điểm này bị bỏ qua và đè lên giá
    # trị đúng, khiến container vẫn bị OOM-kill dù đã cấp 4g.
    builder = builder.config(
        "spark.driver.maxResultSize",
        os.environ.get("SPARK_DRIVER_MAX_RESULT_SIZE", "512m"),
    )

    return builder.getOrCreate()


def main() -> None:
    """Entry point for the Silver → Gold transformation job."""
    configure_logging()
    settings = get_settings()
    storage = settings.storage

    logger.info("gold_transform_starting")

    # Clear the Gold tables before rebuilding them — they carry primary
    # keys, so appending to them a second time would fail with a
    # duplicate-key violation.
    truncate_gold_tables(settings)

    spark = create_spark_session()

    import argparse

    parser = argparse.ArgumentParser()
    parser.add_argument(
        "--date",
        default=None,
        help=(
            "Partition ingestion_date (YYYY-MM-DD) của Silver cần xử lý. "
            "Bỏ trống thì đọc toàn bộ partition."
        ),
    )
    args = parser.parse_args()

    # Read silver combat events
    silver_combat_path = f"s3a://{storage.bucket_silver}/silver_combat_events"
    combat_df = spark.read.parquet(silver_combat_path)

    if args.date:
        # Partition pruning: chỉ đọc partition cần xử lý. Ngoài việc nhanh
        # hơn, điều này tránh đọc các partition cũ còn sót lại file hỏng
        # (thư mục ``part-*.snappy.parquet/`` chứa ``xl.meta`` thay vì file
        # parquet) — Spark báo "AWSBadRequestException: Bad Request (400)".
        combat_df = combat_df.where(col("ingestion_date") == args.date)
        logger.info("gold_silver_partition", date=args.date)

    # The synthetic generator injects data-quality faults, including rows
    # with a missing match_id or player_id. Those rows cannot be loaded —
    # the dimension tables have NOT NULL keys and the fact tables carry
    # foreign keys to them — so they are dropped here. The quarantined
    # copies stay in the bronze layer for auditing.
    combat_df = combat_df.filter(
        col("match_id").isNotNull()
        & col("player_id").isNotNull()
        & col("event_id").isNotNull()
        & col("game_version").isNotNull()
        & col("server_id").isNotNull()
    )

    # Build dim tables (parent records referenced by FK in fact tables).
    logger.info("building_dim_player")
    dim_player = (
        combat_df.select("player_id")
        .distinct()
        .withColumn("created_at", current_timestamp())
        .withColumn("region", lit(None).cast("string"))
        .withColumn("platform", lit(None).cast("string"))
        .withColumn("skill_tier", lit(None).cast("string"))
        .withColumn("account_age_days", lit(None).cast("int"))
        .withColumn("is_bot", lit(False))
        .withColumn("archetype", lit(None).cast("string"))
        .withColumn("metadata", lit(None).cast("string"))
    )
    load_to_postgres(dim_player, "dim_player", settings, primary_keys=["player_id"])

    logger.info("building_dim_match")
    dim_match = (
        combat_df.groupBy("match_id")
        .agg(spark_min(col("event_time")).alias("started_at"))
        .withColumn("ended_at", lit(None).cast("timestamp"))
        .withColumn("duration_seconds", lit(None).cast("int"))
        .withColumn("map_name", lit(None).cast("string"))
        .withColumn("game_mode", lit(None).cast("string"))
        .withColumn("server_id", lit(None).cast("string"))
        .withColumn("region", lit(None).cast("string"))
        .withColumn("game_version", lit(None).cast("string"))
        .withColumn("max_players", lit(None).cast("int"))
        .withColumn("player_count", lit(None).cast("int"))
        .withColumn("winner_team", lit(None).cast("string"))
    )
    load_to_postgres(dim_match, "dim_match", settings, primary_keys=["match_id"])

    logger.info("building_dim_game_version")
    dim_game_version = (
        combat_df.select("game_version")
        .distinct()
        .withColumn("release_date", current_timestamp().cast("date"))
        .withColumn("major_version", lit(None).cast("int"))
        .withColumn("minor_version", lit(None).cast("int"))
        .withColumn("patch_version", lit(None).cast("int"))
        .withColumn("release_notes", lit(None).cast("string"))
        .withColumn("metadata", lit(None).cast("string"))
    )
    load_to_postgres(dim_game_version, "dim_game_version", settings, primary_keys=["game_version"])

    logger.info("building_dim_server")
    dim_server = (
        combat_df.select("server_id")
        .distinct()
        .withColumn("region", lit("unknown"))
        .withColumn("datacenter", lit(None).cast("string"))
        .withColumn("ip_address", lit(None).cast("string"))
        .withColumn("capacity", lit(None).cast("int"))
        .withColumn("server_type", lit(None).cast("string"))
        .withColumn("metadata", lit(None).cast("string"))
    )
    load_to_postgres(dim_server, "dim_server", settings, primary_keys=["server_id"])

    # Build fact tables
    logger.info("building_fact_match_player")
    fmp = build_fact_match_player(combat_df).withColumn("updated_at", current_timestamp())

    logger.info("building_fact_player_daily")
    fpd = build_fact_player_daily(combat_df).withColumn("updated_at", current_timestamp())

    logger.info("building_fact_player_rolling")
    fpr = build_fact_player_rolling(combat_df, windows=[5, 10, 20]).withColumn(
        "updated_at", current_timestamp()
    )

    # Load to PostgreSQL — drop the auxiliary "updated_at" timestamp column
    # because the warehouse tables don't have that column. Also drop
    # helper columns that aren't part of the warehouse schema.
    load_to_postgres(fmp.drop("updated_at"), "fact_match_player", settings)
    load_to_postgres(fpd.drop("updated_at"), "fact_player_daily", settings)
    load_to_postgres(
        fpr.drop("updated_at").drop("match_sequence"), "fact_player_rolling", settings
    )

    # Write to gold storage as backup
    gold_path = f"s3a://{storage.bucket_gold}"
    fmp.write.mode("append").partitionBy("match_id").parquet(f"{gold_path}/fact_match_player")
    fpd.write.mode("append").partitionBy("stat_date").parquet(f"{gold_path}/fact_player_daily")
    fpr.drop("match_sequence").write.mode("append").parquet(
        f"{gold_path}/fact_player_rolling"
    )

    logger.info("gold_transform_complete")


if __name__ == "__main__":
    main()
