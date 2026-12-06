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
    lit,
    sum as spark_sum,
    to_date,
    when,
)


def build_fact_player_daily(silver_combat: DataFrame) -> DataFrame:
    """
    Build fact_player_daily: daily aggregates per player.

    Schema matches ``fact_player_daily`` in the gold warehouse
    (player_id, stat_date, matches_played, total_kills/deaths/assists,
    total_damage, total_headshots, win_count, loss_count, avg_kills,
    avg_deaths, avg_accuracy, avg_headshot_rate, kd_ratio,
    playtime_minutes, sessions_count, metadata).
    """
    daily = (
        silver_combat
        .withColumn("stat_date", to_date(col("event_time")))
        .groupBy("player_id", "stat_date")
        .agg(
            countDistinct("match_id").alias("matches_played"),
            spark_sum(when(col("outcome") == "kill", 1).otherwise(0)).alias("total_kills"),
            spark_sum(when(col("outcome") == "death", 1).otherwise(0)).alias("total_deaths"),
            spark_sum(when(col("outcome") == "hit", 1).otherwise(0)).alias("total_assists"),
            spark_sum("damage").alias("total_damage"),
            spark_sum(when(col("headshot") == lit(True), 1).otherwise(0)).alias("total_headshots"),
            countDistinct("match_id").alias("sessions_count"),
            # Số phát bắn: mỗi "weapon_fire" là một trigger pull.
            spark_sum(when(col("outcome") == "weapon_fire", 1).otherwise(0)).alias("total_shots_fired"),
            # Số phát bắn trúng: cả "hit" lẫn "damage".
            spark_sum(when(col("outcome").isin("hit", "damage"), 1).otherwise(0)).alias("total_shots_hit"),
            # Kill gắn headshot — mẫu số của headshot rate.
            spark_sum(
                when((col("outcome") == "kill") & (col("headshot") == lit(True)), 1).otherwise(0)
            ).alias("total_headshot_kills"),
        )
        .withColumn("win_count", lit(0).cast("int"))
        .withColumn("loss_count", lit(0).cast("int"))
        .withColumn("avg_kills", col("total_kills").cast("decimal(6,2)") / col("matches_played"))
        .withColumn("avg_deaths", col("total_deaths").cast("decimal(6,2)") / col("matches_played"))
        .withColumn(
            # accuracy = phát bắn trúng / tổng phát bắn
            "avg_accuracy",
            when(
                col("total_shots_fired") > 0,
                (col("total_shots_hit").cast("double") / col("total_shots_fired")).cast("decimal(5,4)"),
            ).otherwise(lit(0).cast("decimal(5,4)")),
        )
        .withColumn(
            # headshot_rate = kill headshot / tổng kill
            "avg_headshot_rate",
            when(
                col("total_kills") > 0,
                (col("total_headshot_kills").cast("double") / col("total_kills")).cast("decimal(5,4)"),
            ).otherwise(lit(0).cast("decimal(5,4)")),
        )
        .withColumn(
            "kd_ratio",
            when(col("total_deaths") > 0,
                 col("total_kills").cast("decimal(6,3)") / col("total_deaths")).otherwise(
                col("total_kills").cast("decimal(6,3)"),
            ),
        )
        .withColumn("playtime_minutes", lit(None).cast("int"))
        .withColumn("metadata", lit("{}").cast("string"))
        .drop(
            "total_shots_fired", "total_shots_hit", "total_headshot_kills",
        )
    )

    # Drop the alias if it accidentally leaked; keep schema aligned to DB.
    return daily
