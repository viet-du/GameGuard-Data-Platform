"""
Rolling-window player features.

Computes statistical aggregates over the last N matches for each player
using a sequence-window strategy (match sequence, not event time) to
ensure consistent comparison across players with different play cadences.

For each player and each window in `windows` (default 5/10/20 matches),
produces:
    - kills_mean / kills_std
    - accuracy_mean / accuracy_std
    - headshot_rate_mean
    - matches_in_window
    - consistency_score (1 - std/mean; high = consistent player)

This module is the canonical source for fact_player_rolling.
"""

from __future__ import annotations

from functools import reduce

from pyspark.sql import DataFrame, Window
from pyspark.sql.functions import (
    avg,
    col,
    count,
    lit,
    row_number,
    stddev,
    when,
)


def build_fact_player_rolling(
    silver_combat: DataFrame,
    windows: list[int] | None = None,
) -> DataFrame:
    """
    Build fact_player_rolling: rolling window features.

    Uses match sequence (row_number over player match history) rather than
    event-time windows so players with different play cadences are compared
    fairly.

    Args:
        silver_combat: Silver combat events DataFrame.
        windows: List of window sizes (in matches). Defaults to [5, 10, 20].

    Returns:
        DataFrame with rolling features per (player_id, match_id,
        window_matches). Tagged with feature_version column.
    """
    if windows is None:
        windows = [5, 10, 20]

    from .match_features import build_fact_match_player
    match_stats = build_fact_match_player(silver_combat)

    window_by_time = Window.partitionBy("player_id").orderBy("first_event_time")
    with_seq = match_stats.withColumn(
        "match_sequence", row_number().over(window_by_time)
    )

    results: list[DataFrame] = []
    for window in windows:
        window_def = Window.partitionBy("player_id").orderBy("match_sequence").rowsBetween(
            -window + 1, 0
        )

        rolling = with_seq.withColumn(f"kills_mean_{window}", avg("kills").over(window_def))
        rolling = rolling.withColumn(f"kills_std_{window}", stddev("kills").over(window_def))
        rolling = rolling.withColumn(f"accuracy_mean_{window}", avg("accuracy").over(window_def))
        rolling = rolling.withColumn(f"accuracy_std_{window}", stddev("accuracy").over(window_def))
        rolling = rolling.withColumn(
            f"headshot_rate_mean_{window}", avg("headshot_rate").over(window_def)
        )
        rolling = rolling.withColumn(
            f"matches_in_window_{window}", count("*").over(window_def)
        )

        rolling = rolling.withColumn(
            f"consistency_score_{window}",
            when(
                col(f"kills_mean_{window}") > 0,
                1 - (col(f"kills_std_{window}") / col(f"kills_mean_{window}")),
            ).otherwise(1),
        )

        cols = [
            "player_id",
            "match_id",
            "match_sequence",
            f"kills_mean_{window}",
            f"kills_std_{window}",
            f"accuracy_mean_{window}",
            f"accuracy_std_{window}",
            f"headshot_rate_mean_{window}",
            f"matches_in_window_{window}",
            f"consistency_score_{window}",
        ]
        results.append(rolling.select(cols).withColumn("window_matches", lit(window)))

    result = reduce(DataFrame.unionAll, results)
    return result
