"""
Spark schemas for the Silver layer.

Defines the canonical schemas for all Silver tables:
    - silver_game_events: Normalized one-event-per-row
    - silver_matches: Match-level facts
    - silver_sessions: Session-level facts
    - silver_combat_events: Combat-domain events
    - silver_reports: Player reports
"""

from __future__ import annotations

from pyspark.sql.types import (
    StructType, StructField, StringType, IntegerType,
    TimestampType, DoubleType, BooleanType, ArrayType,
)


SILVER_GAME_EVENTS_SCHEMA = StructType([
    StructField("event_id", StringType(), nullable=False),
    StructField("event_type", StringType(), nullable=False),
    StructField("event_subtype", StringType(), nullable=True),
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
    # Denormalized payload fields
    StructField("payload_weapon", StringType(), nullable=True),
    StructField("payload_distance", DoubleType(), nullable=True),
    StructField("payload_damage", DoubleType(), nullable=True),
    StructField("payload_headshot", BooleanType(), nullable=True),
    StructField("payload_outcome", StringType(), nullable=True),
    StructField("payload_attacker_id", StringType(), nullable=True),
    StructField("payload_victim_id", StringType(), nullable=True),
    StructField("raw_payload", StringType(), nullable=True),
    StructField("ingestion_date", StringType(), nullable=True),
    StructField("dq_status", StringType(), nullable=False),  # PASS, WARN, FAIL
])


SILVER_MATCHES_SCHEMA = StructType([
    StructField("match_id", StringType(), nullable=False),
    StructField("started_at", TimestampType(), nullable=True),
    StructField("ended_at", TimestampType(), nullable=True),
    StructField("duration_seconds", IntegerType(), nullable=True),
    StructField("map_name", StringType(), nullable=True),
    StructField("game_mode", StringType(), nullable=True),
    StructField("server_id", StringType(), nullable=True),
    StructField("region", StringType(), nullable=True),
    StructField("game_version", StringType(), nullable=True),
    StructField("max_players", IntegerType(), nullable=True),
    StructField("player_count", IntegerType(), nullable=True),
    StructField("winner_team", StringType(), nullable=True),
    StructField("player_ids", ArrayType(StringType()), nullable=True),
    StructField("event_count", IntegerType(), nullable=True),
    StructField("ingestion_date", StringType(), nullable=True),
])


SILVER_SESSIONS_SCHEMA = StructType([
    StructField("session_id", StringType(), nullable=False),
    StructField("player_id", StringType(), nullable=True),
    StructField("started_at", TimestampType(), nullable=True),
    StructField("ended_at", TimestampType(), nullable=True),
    StructField("duration_minutes", IntegerType(), nullable=True),
    StructField("platform", StringType(), nullable=True),
    StructField("region", StringType(), nullable=True),
    StructField("match_count", IntegerType(), nullable=True),
    StructField("events_count", IntegerType(), nullable=True),
    StructField("kills", IntegerType(), nullable=True),
    StructField("deaths", IntegerType(), nullable=True),
    StructField("game_version", StringType(), nullable=True),
    StructField("disconnect_reason", StringType(), nullable=True),
    StructField("ingestion_date", StringType(), nullable=True),
])


SILVER_COMBAT_EVENTS_SCHEMA = StructType([
    StructField("event_id", StringType(), nullable=False),
    StructField("match_id", StringType(), nullable=True),
    StructField("player_id", StringType(), nullable=True),
    StructField("event_time", TimestampType(), nullable=True),
    StructField("ingestion_time", TimestampType(), nullable=True),
    StructField("server_id", StringType(), nullable=True),
    StructField("region", StringType(), nullable=True),
    StructField("game_version", StringType(), nullable=True),
    StructField("weapon", StringType(), nullable=True),
    StructField("distance", DoubleType(), nullable=True),
    StructField("damage", DoubleType(), nullable=True),
    StructField("headshot", BooleanType(), nullable=True),
    StructField("outcome", StringType(), nullable=True),
    StructField("attacker_id", StringType(), nullable=True),
    StructField("victim_id", StringType(), nullable=True),
    StructField("ingestion_date", StringType(), nullable=True),
])


SILVER_REPORTS_SCHEMA = StructType([
    StructField("event_id", StringType(), nullable=False),
    StructField("report_id", StringType(), nullable=True),
    StructField("reporter_id", StringType(), nullable=True),
    StructField("reported_player_id", StringType(), nullable=True),
    StructField("match_id", StringType(), nullable=True),
    StructField("reason", StringType(), nullable=True),
    StructField("event_time", TimestampType(), nullable=True),
    StructField("ingestion_time", TimestampType(), nullable=True),
    StructField("game_version", StringType(), nullable=True),
    StructField("server_id", StringType(), nullable=True),
    StructField("evidence", StringType(), nullable=True),
    StructField("ingestion_date", StringType(), nullable=True),
])
