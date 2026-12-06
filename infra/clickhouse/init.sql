-- GameGuard Data Platform — ClickHouse OLAP Schema
-- Target: ClickHouse 23.8+
-- Purpose: Real-time analytics for detection, cases, and pipeline observability

-- ─────────────────────────────────────────────────────────────────────────────
-- Experimental Object type
-- ─────────────────────────────────────────────────────────────────────────────
--
-- ClickHouse 23.8 marks the Object/JSON data type as experimental and refuses
-- to create columns of that type unless `allow_experimental_object_type = 1`
-- is set in the user's profile. We set it via users.d override file
-- (infra/clickhouse/users.d/00-gameguard-default.xml) which is mounted to
-- /etc/clickhouse-server/users.d/. The `default` profile is inherited by the
-- `gameguard` user (auto-created by the entrypoint from env vars), so the
-- setting applies to every statement in this file.

-- ─────────────────────────────────────────────────────────────────────────────
-- Database
-- ─────────────────────────────────────────────────────────────────────────────
CREATE DATABASE IF NOT EXISTS gameguard_olap ENGINE = Atomic;

-- ─────────────────────────────────────────────────────────────────────────────
-- MergeTree Tables
-- ─────────────────────────────────────────────────────────────────────────────

-- olap_combat_events: Real-time combat event analytics
CREATE TABLE IF NOT EXISTS gameguard_olap.olap_combat_events
(
    event_id           String,
    player_id          String,
    match_id           String,
    event_time         DateTime64(3),
    ingestion_time     DateTime64(3),
    game_version       String,
    server_id          String,
    region             String,
    weapon             String,
    distance           Float32,
    damage             Float32,
    headshot           UInt8,
    outcome            String,  -- hit, kill, miss
    attacker_id        String,
    victim_id          String,
    session_id         String,
    metadata           JSON
)
ENGINE = MergeTree
PARTITION BY toYYYYMM(event_time)
ORDER BY (player_id, event_time)
TTL event_time + INTERVAL 30 DAY
SETTINGS index_granularity = 8192;

-- olap_player_sessions: Session analytics
CREATE TABLE IF NOT EXISTS gameguard_olap.olap_player_sessions
(
    session_id         String,
    player_id          String,
    match_id           String,
    started_at         DateTime64(3),
    ended_at           DateTime64(3),
    duration_seconds   UInt32,
    game_version       String,
    server_id          String,
    region             String,
    disconnect_reason  String,
    events_count       UInt32,
    kills              UInt16,
    deaths             UInt16,
    metadata           JSON
)
ENGINE = MergeTree
PARTITION BY toYYYYMM(started_at)
ORDER BY (player_id, started_at)
TTL started_at + INTERVAL 90 DAY
SETTINGS index_granularity = 8192;

-- olap_anomalies: Real-time anomaly detection results
CREATE TABLE IF NOT EXISTS gameguard_olap.olap_anomalies
(
    anomaly_id         String,
    player_id          String,
    match_id           String,
    detected_at        DateTime64(3),
    detector_version   String,
    feature_version    String,
    anomaly_type       String,
    signal_name        String,
    raw_score          Float32,
    risk_score         Float32,
    risk_level         String,
    top_signals        JSON,
    is_suppressed      UInt8,
    metadata           JSON
)
ENGINE = MergeTree
PARTITION BY toYYYYMMDD(detected_at)
ORDER BY (player_id, detected_at)
TTL detected_at + INTERVAL 180 DAY
SETTINGS index_granularity = 8192;

-- olap_cases: Case analytics
CREATE TABLE IF NOT EXISTS gameguard_olap.olap_cases
(
    case_id            String,
    player_id          String,
    match_id           String,
    created_at         DateTime64(3),
    updated_at         DateTime64(3),
    risk_score         Float32,
    risk_level         String,
    detector_version   String,
    feature_version    String,
    review_status      String,
    time_to_triage_sec UInt32,
    time_to_review_sec UInt32,
    reviewer_id        String,
    reviewer_label     String,
    top_signals        JSON,
    metadata           JSON
)
ENGINE = MergeTree
PARTITION BY toYYYYMM(created_at)
ORDER BY (player_id, created_at)
TTL created_at + INTERVAL 365 DAY
SETTINGS index_granularity = 8192;

-- olap_pipeline_metrics: Real-time pipeline health metrics
CREATE TABLE IF NOT EXISTS gameguard_olap.olap_pipeline_metrics
(
    metric_time        DateTime64(3),
    pipeline_stage     String,
    service_name       String,
    metric_name        String,
    metric_value       Float64,
    tags               JSON
)
ENGINE = MergeTree
PARTITION BY toYYYYMMDD(metric_time)
ORDER BY (pipeline_stage, metric_name, metric_time)
TTL metric_time + INTERVAL 30 DAY
SETTINGS index_granularity = 8192;

-- olap_data_quality: DQ scores over time
CREATE TABLE IF NOT EXISTS gameguard_olap.olap_data_quality
(
    check_time         DateTime64(3),
    layer              String,  -- bronze, silver, gold
    table_name         String,
    partition_date     Date,
    completeness       Float32,
    uniqueness         Float32,
    validity           Float32,
    consistency        Float32,
    freshness          Float32,
    referential_integrity Float32,
    dq_score           Float32,
    passed             UInt8,
    issues             JSON
)
ENGINE = MergeTree
PARTITION BY toYYYYMM(check_time)
ORDER BY (layer, table_name, check_time)
TTL check_time + INTERVAL 90 DAY
SETTINGS index_granularity = 8192;

-- olap_detection_signals: Individual detection signals for analysis
CREATE TABLE IF NOT EXISTS gameguard_olap.olap_detection_signals
(
    signal_time        DateTime64(3),
    player_id          String,
    match_id           String,
    signal_name        String,
    signal_value       Float32,
    threshold          Float32,
    z_score            Float32,
    percentile         Float32,
    is_anomalous       UInt8,
    baseline_population String,
    metadata           JSON
)
ENGINE = MergeTree
PARTITION BY toYYYYMMDD(signal_time)
ORDER BY (player_id, signal_name, signal_time)
TTL signal_time + INTERVAL 90 DAY
SETTINGS index_granularity = 8192;

-- ─────────────────────────────────────────────────────────────────────────────
-- SummingMergeTree for Aggregations
-- ─────────────────────────────────────────────────────────────────────────────

-- Materialized aggregations for fast dashboard queries
CREATE TABLE IF NOT EXISTS gameguard_olap.olap_hourly_stats
(
    hour               DateTime,
    player_id          String,
    region             String,
    server_id          String,
    game_version       String,
    matches_played     UInt32,
    total_kills       UInt32,
    total_deaths       UInt32,
    total_damage       Float64,
    total_headshots    UInt32,
    events_count      UInt32,
    anomalies_detected UInt32,
    high_risk_cases    UInt32
)
ENGINE = SummingMergeTree
PARTITION BY toYYYYMM(hour)
ORDER BY (hour, player_id, region, server_id, game_version)
SETTINGS index_granularity = 8192;
