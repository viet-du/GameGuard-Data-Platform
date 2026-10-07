"""
Daily player aggregate features.

Builds per-player, per-day aggregates from combat events:
    - matches_played, total_kills/deaths/hits
    - total_damage, total_headshots
    - avg_damage_per_hit, avg_accuracy
    - avg_kills_per_match, avg_deaths_per_match
    - kd_ratio, win_rate

Each row in the output corresponds to ONE (player_id, stat_date) pair.
This module is the canonical source for fact_player_daily.
"""

from __future__ import annotations

from pyspark.sql import DataFrame
from pyspark.sql.functions import (
    avg,
    col,
    count,
    countDistinct,
    sum as spark_sum,
    to_date,
    when,
)


def build_fact_player_daily(silver_combat: DataFrame) -> DataFrame:
    """
    Build fact_player_daily: daily aggregates per player.

    Args:
        silver_combat: DataFrame of silver-layer combat events with at
            least columns: player_id, match_id, event_time, outcome,
            damage, headshot, accuracy.

    Returns:
        DataFrame with one row per (player_id, stat_date) containing:
            events_processed, matches_played, total_kills/deaths/hits,
            total_damage, total_headshots, avg_damage_per_hit,
            avg_accuracy, avg_kills, avg_deaths, kd_ratio, win_rate.
    """
    daily = (
        silver_combat
        .withColumn("stat_date", to_date(col("event_time")))
        .groupBy("player_id", "stat_date")
        .agg(
            count("*").alias("events_processed"),
            countDistinct("match_id").alias("matches_played"),
            spark_sum(when(col("outcome") == "kill", 1).otherwise(0)).alias("total_kills"),
            spark_sum(when(col("outcome") == "death", 1).otherwise(0)).alias("total_deaths"),
            spark_sum(when(col("outcome") == "hit", 1).otherwise(0)).alias("total_hits"),
            spark_sum("damage").alias("total_damage"),
            spark_sum(when(col("headshot"), 1).otherwise(0)).alias("total_headshots"),
            avg("damage").alias("avg_damage_per_hit"),
            avg("accuracy").alias("avg_accuracy"),
        )
        .withColumn("avg_kills", col("total_kills") / col("matches_played"))
        .withColumn("avg_deaths", col("total_deaths") / col("matches_played"))
        .withColumn(
            "kd_ratio",
            when(col("total_deaths") > 0, col("total_kills") / col("total_deaths")).otherwise(
                col("total_kills")
            ),
        )
        .withColumn(
            "win_rate",
            when(col("matches_played") > 0, col("matches_played") / col("matches_played")).otherwise(0),
        )
    )

    return daily
