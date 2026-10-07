"""
Match-level feature engineering.

Builds per-match, per-player statistical features from combat events:
    - kills, deaths, hits, headshots
    - damage_dealt, accuracy, kd_ratio, headshot_rate
    - weapons_used, avg_distance
    - first/last event times, match duration

Each row in the output corresponds to ONE (match_id, player_id) pair.
This module is the canonical source for fact_match_player.
"""

from __future__ import annotations

from pyspark.sql import DataFrame
from pyspark.sql.functions import (
    avg,
    col,
    concat,
    count,
    countDistinct,
    lit,
    max as spark_max,
    min as spark_min,
    stddev,
    sum as spark_sum,
    when,
)


def build_fact_match_player(combat_df: DataFrame) -> DataFrame:
    """
    Build fact_match_player: per-match player stats from combat events.

    Args:
        combat_df: DataFrame of normalized combat events with at least
            columns: match_id, player_id, event_time, outcome, damage,
            headshot, weapon, distance.

    Returns:
        DataFrame with one row per (match_id, player_id) containing:
            match_player_id, kills, deaths, hits, headshots, damage_dealt,
            weapons_used, avg_distance, accuracy, headshot_rate, kd_ratio,
            first_event_time, last_event_time.
    """
    fmp = combat_df.groupBy("match_id", "player_id").agg(
        count("*").alias("events_processed"),
        spark_sum(when(col("outcome") == "kill", 1).otherwise(0)).alias("kills"),
        spark_sum(when(col("outcome") == "death", 1).otherwise(0)).alias("deaths"),
        spark_sum(when(col("outcome") == "hit", 1).otherwise(0)).alias("hits"),
        spark_sum("damage").alias("damage_dealt"),
        spark_sum(when(col("headshot"), 1).otherwise(0)).alias("headshots"),
        countDistinct("weapon").alias("weapons_used"),
        avg("distance").alias("avg_distance"),
        spark_min("event_time").alias("first_event_time"),
        spark_max("event_time").alias("last_event_time"),
    ).withColumn(
        "assists",
        (col("hits") - col("kills")).clip(0),
    ).withColumn(
        "accuracy",
        when(col("events_processed") > 0, col("hits") / col("events_processed")).otherwise(0),
    ).withColumn(
        "headshot_rate",
        when(col("kills") > 0, col("headshots") / col("kills")).otherwise(0),
    ).withColumn(
        "kd_ratio",
        when(col("deaths") > 0, col("kills") / col("deaths")).otherwise(col("kills")),
    ).withColumn(
        "match_player_id",
        concat(col("match_id"), lit("__"), col("player_id")),
    )

    return fmp
