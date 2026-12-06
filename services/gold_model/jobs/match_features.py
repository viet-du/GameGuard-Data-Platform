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
    greatest,
    lit,
    max as spark_max,
    min as spark_min,
    stddev,
    sum as spark_sum,
    when,
)


def _debug_log(location: str, hypothesis_id: str, message: str, data: dict) -> None:
    """Ghi log debug NDJSON dùng để chẩn đoán feature engineering."""
    # region agent log
    try:
        import json
        import os
        import time

        path = os.environ.get(
            "DEBUG_LOG_PATH",
            "/debuglogs/debug-b7e056.log",
        )
        payload = {
            "sessionId": "b7e056",
            "runId": os.environ.get("DEBUG_RUN_ID", "pre-fix"),
            "hypothesisId": hypothesis_id,
            "location": location,
            "message": message,
            "data": data,
            "timestamp": int(time.time() * 1000),
        }
        with open(path, "a", encoding="utf-8") as fh:
            fh.write(json.dumps(payload, ensure_ascii=False, default=str) + "\n")
    except Exception:
        pass
    # endregion agent log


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
        spark_sum(when(col("headshot") == lit(True), 1).otherwise(0)).alias("headshots"),
        countDistinct("weapon").alias("weapons_used"),
        avg("distance").alias("avg_distance"),
        spark_min("event_time").alias("first_event_time"),
        spark_max("event_time").alias("last_event_time"),
        # Mỗi trigger pull là một phát bắn. Đây là mẫu số đúng của accuracy.
        spark_sum(when(col("outcome") == "weapon_fire", 1).otherwise(0)).alias("shots_fired"),
        # Số phát bắn trúng đích: cả "hit" lẫn "damage" đều là đạn trúng.
        spark_sum(when(col("outcome").isin("hit", "damage"), 1).otherwise(0)).alias("shots_hit"),
        # Chỉ "kill" event mới mang ý nghĩa headshot gắn với một mạng.
        spark_sum(
            when((col("outcome") == "kill") & (col("headshot") == lit(True)), 1).otherwise(0)
        ).alias("headshot_kills"),
    ).withColumn(
        "assists",
        greatest(lit(0), col("hits") - col("kills")),
    ).withColumn(
        # accuracy = phát bắn trúng / tổng phát bắn (xem features.py)
        "accuracy",
        when(col("shots_fired") > 0, col("shots_hit") / col("shots_fired")).otherwise(0.0),
    ).withColumn(
        # headshot_rate = kill headshot / tổng kill (xem features.py)
        "headshot_rate",
        when(col("kills") > 0, col("headshot_kills") / col("kills")).otherwise(0.0),
    ).withColumn(
        "kd_ratio",
        when(col("deaths") > 0, col("kills") / col("deaths")).otherwise(col("kills")),
    ).withColumn(
        "match_player_id",
        concat(col("match_id"), lit("__"), col("player_id")),
    ).withColumn("team", lit(None).cast("string")) \
     .withColumn("damage_taken", lit(None).cast("decimal(10,2)")) \
     .withColumn("shots_hit", col("shots_hit").cast("int")) \
     .withColumn("survival_time_sec", lit(None).cast("int")) \
     .withColumn("position_finish", lit(None).cast("int")) \
     .withColumn("score", lit(None).cast("decimal(10,2)")) \
     .withColumn("metadata", lit("{}").cast("string")) \
     .drop(
        "hits", "weapons_used", "avg_distance", "kd_ratio",
        "first_event_time", "last_event_time", "headshot_kills",
     )

    # region agent log
    try:
        probe = fmp.select(
            "events_processed", "kills", "deaths", "shots_hit", "headshots",
            "accuracy", "headshot_rate",
        ).agg(
            count("*").alias("rows"),
            spark_sum(when(col("headshot_rate") > 1, 1).otherwise(0)).alias("hs_rate_gt_1"),
            spark_sum(when(col("headshots") > col("kills"), 1).otherwise(0)).alias("headshots_gt_kills"),
            spark_sum(when(col("accuracy") > 1, 1).otherwise(0)).alias("acc_gt_1"),
            spark_sum(when(col("accuracy") == 0, 1).otherwise(0)).alias("acc_eq_0"),
            spark_sum(col("kills")).alias("sum_kills"),
            spark_sum(col("headshots")).alias("sum_headshots"),
            spark_sum(col("shots_hit")).alias("sum_shots_hit"),
            spark_sum(col("events_processed")).alias("sum_events"),
        ).collect()[0].asDict()
        _debug_log(
            "match_features.py:build_fact_match_player",
            "H1+H2+H3",
            "feature ratio diagnostics",
            probe,
        )
    except Exception as exc:
        _debug_log(
            "match_features.py:build_fact_match_player",
            "H1+H2+H3",
            "probe failed",
            {"error": str(exc)},
        )
    # endregion agent log

    return fmp
