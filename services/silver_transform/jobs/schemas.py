"""
Silver layer schemas and quality checks.
"""

from __future__ import annotations

from pyspark.sql.types import (
    StructType, StructField, StringType, IntegerType,
    TimestampType, DoubleType, BooleanType,
)


def silver_game_events_schema() -> StructType:
    return StructType([
        StructField("event_id", StringType(), nullable=False),
        StructField("event_type", StringType(), nullable=False),
        StructField("schema_version", IntegerType(), nullable=True),
        StructField("player_id", StringType(), nullable=True),
        StructField("match_id", StringType(), nullable=True),
        StructField("session_id", StringType(), nullable=True),
        StructField("event_time", TimestampType(), nullable=True),
        StructField("ingestion_time", TimestampType(), nullable=True),
        StructField("game_version", StringType(), nullable=True),
        StructField("server_id", StringType(), nullable=True),
        StructField("region", StringType(), nullable=True),
        StructField("platform", StringType(), nullable=True),
        StructField("payload", StringType(), nullable=True),
        StructField("dq_status", StringType(), nullable=False),
        StructField("ingestion_date", StringType(), nullable=True),
    ])


class SilverQualityChecks:
    """Quality checks for the Silver layer."""

    REQUIRED_SESSION_FIELDS = ["session_id", "player_id", "started_at"]
    REQUIRED_COMBAT_FIELDS = ["event_id", "player_id", "match_id", "weapon"]
    REQUIRED_MATCH_FIELDS = ["match_id", "started_at"]

    @classmethod
    def check_completeness(cls, df, required_fields: list[str]) -> dict:
        """Check completeness of required fields."""
        total = df.count()
        results = {}
        for field in required_fields:
            non_null = df.filter(col(field).isNotNull()).count()
            results[field] = non_null / total if total > 0 else 0
        return results

    @classmethod
    def check_temporal_consistency(cls, df) -> float:
        """Check that event_time <= ingestion_time."""
        total = df.count()
        bad = df.filter(col("event_time") > col("ingestion_time")).count()
        return 1.0 - (bad / total if total > 0 else 0)
