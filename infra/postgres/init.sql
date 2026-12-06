-- GameGuard Data Platform — PostgreSQL Gold Warehouse Schema
-- Target: PostgreSQL 15+
-- Purpose: Analytical gold tables, case management, and detection results

-- ─────────────────────────────────────────────────────────────────────────────
-- Extension
-- ─────────────────────────────────────────────────────────────────────────────
CREATE EXTENSION IF NOT EXISTS "uuid-ossp";
CREATE EXTENSION IF NOT EXISTS "pg_trgm";  -- for fuzzy matching if needed

-- ─────────────────────────────────────────────────────────────────────────────
-- Dimension Tables
-- ─────────────────────────────────────────────────────────────────────────────

-- dim_player: Synthetic player attributes and metadata
CREATE TABLE IF NOT EXISTS dim_player (
    player_id         VARCHAR(64)  NOT NULL PRIMARY KEY,
    created_at        TIMESTAMP    NOT NULL DEFAULT NOW(),
    region            VARCHAR(32),
    platform          VARCHAR(32),  -- PC, console, mobile
    skill_tier        VARCHAR(32),  -- bronze, silver, gold, diamond, predator
    account_age_days  INTEGER,
    is_bot            BOOLEAN      NOT NULL DEFAULT FALSE,
    archetype         VARCHAR(32),  -- normal, high_skill, casual, dormant, anomalous
    metadata          JSONB        DEFAULT '{}'
);

CREATE INDEX IF NOT EXISTS idx_dim_player_archetype ON dim_player(archetype);
CREATE INDEX IF NOT EXISTS idx_dim_player_region ON dim_player(region);
CREATE INDEX IF NOT EXISTS idx_dim_player_skill_tier ON dim_player(skill_tier);

-- dim_match: Match metadata
CREATE TABLE IF NOT EXISTS dim_match (
    match_id          VARCHAR(64)  NOT NULL PRIMARY KEY,
    started_at        TIMESTAMP    NOT NULL,
    ended_at          TIMESTAMP,
    duration_seconds  INTEGER,
    map_name          VARCHAR(64),
    game_mode         VARCHAR(64),  -- tdm, ffa, rank, custom
    server_id         VARCHAR(64),
    region            VARCHAR(32),
    game_version      VARCHAR(32),
    max_players       INTEGER,
    player_count      INTEGER,
    winner_team       VARCHAR(32),
    metadata          JSONB        DEFAULT '{}'
);

CREATE INDEX IF NOT EXISTS idx_dim_match_started_at ON dim_match(started_at);
CREATE INDEX IF NOT EXISTS idx_dim_match_game_mode ON dim_match(game_mode);
CREATE INDEX IF NOT EXISTS idx_dim_match_server ON dim_match(server_id);
CREATE INDEX IF NOT EXISTS idx_dim_match_game_version ON dim_match(game_version);

-- dim_game_version: Game version release metadata
CREATE TABLE IF NOT EXISTS dim_game_version (
    game_version      VARCHAR(32)  NOT NULL PRIMARY KEY,
    release_date      DATE         NOT NULL,
    major_version     INTEGER,
    minor_version     INTEGER,
    patch_version     INTEGER,
    release_notes     TEXT,
    metadata          JSONB        DEFAULT '{}'
);

CREATE INDEX IF NOT EXISTS idx_dim_game_version_release_date ON dim_game_version(release_date);

-- dim_server: Server/region infrastructure metadata
CREATE TABLE IF NOT EXISTS dim_server (
    server_id         VARCHAR(64)  NOT NULL PRIMARY KEY,
    region            VARCHAR(32)  NOT NULL,
    datacenter        VARCHAR(64),
    ip_address        VARCHAR(45),
    capacity          INTEGER,
    server_type        VARCHAR(32),  -- dedicated, cloud, on-prem
    metadata          JSONB        DEFAULT '{}'
);

CREATE INDEX IF NOT EXISTS idx_dim_server_region ON dim_server(region);

-- ─────────────────────────────────────────────────────────────────────────────
-- Fact Tables
-- ─────────────────────────────────────────────────────────────────────────────

-- fact_match_player: Player-level stats per match
CREATE TABLE IF NOT EXISTS fact_match_player (
    match_player_id   VARCHAR(128) NOT NULL PRIMARY KEY,  -- format: match_id__player_id
    match_id          VARCHAR(64)  NOT NULL,
    player_id         VARCHAR(64)  NOT NULL,
    team              VARCHAR(32),
    kills             INTEGER      NOT NULL DEFAULT 0,
    deaths            INTEGER      NOT NULL DEFAULT 0,
    assists           INTEGER      NOT NULL DEFAULT 0,
    damage_dealt       NUMERIC(10,2),
    damage_taken       NUMERIC(10,2),
    headshots         INTEGER      NOT NULL DEFAULT 0,
    shots_fired       INTEGER,
    shots_hit         INTEGER,
    accuracy          NUMERIC(5,4),  -- shots_hit / shots_fired
    headshot_rate     NUMERIC(5,4),  -- headshots / kills
    survival_time_sec INTEGER,
    position_finish   INTEGER,
    score             NUMERIC(10,2),
    events_processed  INTEGER      NOT NULL DEFAULT 0,
    metadata          JSONB        DEFAULT '{}',
    CONSTRAINT fk_fmp_match FOREIGN KEY (match_id) REFERENCES dim_match(match_id),
    CONSTRAINT fk_fmp_player FOREIGN KEY (player_id) REFERENCES dim_player(player_id)
);

CREATE INDEX IF NOT EXISTS idx_fmp_match_id ON fact_match_player(match_id);
CREATE INDEX IF NOT EXISTS idx_fmp_player_id ON fact_match_player(player_id);
CREATE INDEX IF NOT EXISTS idx_fmp_kills ON fact_match_player(kills DESC);

-- fact_player_daily: Daily player aggregates
CREATE TABLE IF NOT EXISTS fact_player_daily (
    player_id         VARCHAR(64)  NOT NULL,
    stat_date         DATE         NOT NULL,
    matches_played     INTEGER      NOT NULL DEFAULT 0,
    total_kills       INTEGER      NOT NULL DEFAULT 0,
    total_deaths      INTEGER      NOT NULL DEFAULT 0,
    total_assists     INTEGER      NOT NULL DEFAULT 0,
    total_damage      NUMERIC(12,2),
    total_headshots   INTEGER      NOT NULL DEFAULT 0,
    win_count         INTEGER      NOT NULL DEFAULT 0,
    loss_count        INTEGER      NOT NULL DEFAULT 0,
    avg_kills         NUMERIC(6,2),
    avg_deaths        NUMERIC(6,2),
    avg_accuracy      NUMERIC(5,4),
    avg_headshot_rate NUMERIC(5,4),
    kd_ratio          NUMERIC(6,3),  -- kills / deaths
    playtime_minutes  INTEGER,
    sessions_count    INTEGER      NOT NULL DEFAULT 0,
    metadata          JSONB        DEFAULT '{}',
    PRIMARY KEY (player_id, stat_date)
);

CREATE INDEX IF NOT EXISTS idx_fpd_stat_date ON fact_player_daily(stat_date);
CREATE INDEX IF NOT EXISTS idx_fpd_kd_ratio ON fact_player_daily(kd_ratio DESC);

-- fact_player_rolling: Rolling window features (5/10/20 match windows)
CREATE TABLE IF NOT EXISTS fact_player_rolling (
    player_id             VARCHAR(64)  NOT NULL,
    window_matches        INTEGER      NOT NULL,  -- 5, 10, or 20
    match_sequence_end    VARCHAR(64)  NOT NULL,  -- last match_id in window
    stat_date             DATE         NOT NULL,
    mean_kills            NUMERIC(6,2),
    median_kills          NUMERIC(6,2),
    std_kills             NUMERIC(6,2),
    mean_accuracy         NUMERIC(5,4),
    std_accuracy          NUMERIC(5,4),
    mean_headshot_rate    NUMERIC(5,4),
    consistency_score     NUMERIC(5,4),  -- 1 - (std / mean)
    recent_vs_historical  NUMERIC(6,3),  -- recent mean / historical mean
    trend_direction       VARCHAR(16),   -- improving, stable, declining
    window_matches_actual INTEGER,
    metadata              JSONB        DEFAULT '{}',
    PRIMARY KEY (player_id, window_matches, match_sequence_end)
);

CREATE INDEX IF NOT EXISTS idx_fpr_player_id ON fact_player_rolling(player_id);
CREATE INDEX IF NOT EXISTS idx_fpr_stat_date ON fact_player_rolling(stat_date);

-- fact_anomaly: Detection results
CREATE TABLE IF NOT EXISTS fact_anomaly (
    anomaly_id         VARCHAR(128) NOT NULL PRIMARY KEY,
    player_id          VARCHAR(64)  NOT NULL,
    match_id           VARCHAR(64),
    detected_at        TIMESTAMP    NOT NULL DEFAULT NOW(),
    detector_version   VARCHAR(32)  NOT NULL,
    feature_version    VARCHAR(32)  NOT NULL,
    anomaly_type       VARCHAR(64)  NOT NULL,  -- statistical, rule, ml
    signal_name        VARCHAR(64),
    raw_score          NUMERIC(6,4),
    risk_score         NUMERIC(6,4),
    risk_level         VARCHAR(16),  -- NORMAL, REVIEW, HIGH_RISK
    top_signals        JSONB        DEFAULT '[]',
    evidence_payload   JSONB        DEFAULT '{}',
    is_suppressed      BOOLEAN      NOT NULL DEFAULT FALSE,
    suppressed_reason  VARCHAR(256),
    metadata           JSONB        DEFAULT '{}'
);

CREATE INDEX IF NOT EXISTS idx_fa_player_id ON fact_anomaly(player_id);
CREATE INDEX IF NOT EXISTS idx_fa_detected_at ON fact_anomaly(detected_at);
CREATE INDEX IF NOT EXISTS idx_fa_risk_level ON fact_anomaly(risk_level);
CREATE INDEX IF NOT EXISTS idx_fa_risk_score ON fact_anomaly(risk_score DESC);

-- fact_case: Investigation cases
CREATE TABLE IF NOT EXISTS fact_case (
    case_id            VARCHAR(128) NOT NULL PRIMARY KEY,
    player_id          VARCHAR(64)  NOT NULL,
    match_id           VARCHAR(64),
    created_at         TIMESTAMP    NOT NULL DEFAULT NOW(),
    updated_at         TIMESTAMP    NOT NULL DEFAULT NOW(),
    risk_score         NUMERIC(6,4),
    risk_level         VARCHAR(16),  -- NORMAL, REVIEW, HIGH_RISK
    detector_version   VARCHAR(32)  NOT NULL,
    feature_version    VARCHAR(32)  NOT NULL,
    top_signals        JSONB        DEFAULT '[]',
    historical_context JSONB        DEFAULT '{}',
    related_reports    JSONB        DEFAULT '[]',
    review_status      VARCHAR(32)  NOT NULL DEFAULT 'DETECTED',
    reviewer_id        VARCHAR(64),
    reviewer_label     VARCHAR(64),
    reviewed_at        TIMESTAMP,
    review_notes       TEXT,
    evidence_package   JSONB        DEFAULT '{}',
    metadata           JSONB        DEFAULT '{}',
    CONSTRAINT fk_fc_player FOREIGN KEY (player_id) REFERENCES dim_player(player_id)
);

CREATE INDEX IF NOT EXISTS idx_fc_review_status ON fact_case(review_status);
CREATE INDEX IF NOT EXISTS idx_fc_created_at ON fact_case(created_at);
CREATE INDEX IF NOT EXISTS idx_fc_risk_level ON fact_case(risk_level);
CREATE INDEX IF NOT EXISTS idx_fc_player_id ON fact_case(player_id);

-- ─────────────────────────────────────────────────────────────────────────────
-- Alert Table
-- ─────────────────────────────────────────────────────────────────────────────
--
-- Every alert emitted by the detection engine (Isolation Forest + rule +
-- statistical composite) is recorded here. Rows link back to the
-- investigation case created via the case-management API so reviewers can
-- trace alert -> case -> outcome.

CREATE TABLE IF NOT EXISTS fact_alert (
    alert_id          VARCHAR(128) NOT NULL PRIMARY KEY DEFAULT uuid_generate_v4()::text,
    case_id           VARCHAR(128),
    player_id         VARCHAR(64)  NOT NULL,
    match_id          VARCHAR(64),
    alert_type        VARCHAR(32)  NOT NULL,
    severity          VARCHAR(16)  NOT NULL,
    risk_score        NUMERIC(6,4),
    model_name        VARCHAR(64),
    model_version     VARCHAR(32),
    anomaly_score     NUMERIC(6,4),
    is_auto_actioned  BOOLEAN      NOT NULL DEFAULT FALSE,
    action_taken      VARCHAR(64),
    acknowledged_at   TIMESTAMP,
    acknowledged_by   VARCHAR(64),
    created_at        TIMESTAMP    NOT NULL DEFAULT NOW(),
    details           JSONB        DEFAULT '{}',
    CONSTRAINT fk_fa_case FOREIGN KEY (case_id) REFERENCES fact_case(case_id)
);

CREATE INDEX IF NOT EXISTS idx_fal_created_at ON fact_alert(created_at);
CREATE INDEX IF NOT EXISTS idx_fal_player_id ON fact_alert(player_id);
CREATE INDEX IF NOT EXISTS idx_fal_severity ON fact_alert(severity);
CREATE INDEX IF NOT EXISTS idx_fal_ack ON fact_alert(acknowledged_at);

-- ─────────────────────────────────────────────────────────────────────────────
-- ML Feedback Table
-- ─────────────────────────────────────────────────────────────────────────────
--
-- Reviewer decisions from fact_case are distilled into labelled examples
-- here (label = 'positive' for CONFIRMED_ABNORMAL, 'negative' for
-- FALSE_POSITIVE). The feature snapshot captured at alert time lets the
-- Isolation Forest retrain on reviewed cases instead of only on the raw
-- population.

CREATE TABLE IF NOT EXISTS ml_feedback (
    feedback_id       VARCHAR(128) NOT NULL PRIMARY KEY DEFAULT uuid_generate_v4()::text,
    player_id         VARCHAR(64)  NOT NULL,
    match_id          VARCHAR(64),
    label            VARCHAR(16)  NOT NULL,
    review_status    VARCHAR(32)  NOT NULL,
    reviewer_id       VARCHAR(64),
    feature_snapshot  JSONB        DEFAULT '{}',
    created_at       TIMESTAMP    NOT NULL DEFAULT NOW()
);

CREATE INDEX IF NOT EXISTS idx_mlf_label ON ml_feedback(label);
CREATE INDEX IF NOT EXISTS idx_mlf_player_id ON ml_feedback(player_id);

-- ─────────────────────────────────────────────────────────────────────────────
-- DQ Audit Table
-- ─────────────────────────────────────────────────────────────────────────────

CREATE TABLE IF NOT EXISTS dq_audit (
    audit_id           VARCHAR(128) NOT NULL PRIMARY KEY DEFAULT uuid_generate_v4()::text,
    table_name         VARCHAR(128) NOT NULL,
    partition_date     DATE,
    run_at             TIMESTAMP    NOT NULL DEFAULT NOW(),
    completeness       NUMERIC(5,4),
    uniqueness         NUMERIC(5,4),
    validity           NUMERIC(5,4),
    consistency        NUMERIC(5,4),
    freshness          NUMERIC(5,4),
    referential_integrity NUMERIC(5,4),
    dq_score           NUMERIC(5,4),
    passed             BOOLEAN,
    issues_detected    JSONB        DEFAULT '[]',
    metadata           JSONB        DEFAULT '{}'
);

CREATE INDEX IF NOT EXISTS idx_dqa_table_date ON dq_audit(table_name, partition_date);
CREATE INDEX IF NOT EXISTS idx_dqa_passed ON dq_audit(passed);

-- ─────────────────────────────────────────────────────────────────────────────
-- Pipeline Audit Table
-- ─────────────────────────────────────────────────────────────────────────────

CREATE TABLE IF NOT EXISTS pipeline_run (
    run_id             VARCHAR(128) NOT NULL PRIMARY KEY DEFAULT uuid_generate_v4()::text,
    pipeline_name      VARCHAR(128) NOT NULL,
    run_date           DATE         NOT NULL,
    started_at         TIMESTAMP    NOT NULL DEFAULT NOW(),
    completed_at       TIMESTAMP,
    status             VARCHAR(32)  NOT NULL,  -- RUNNING, SUCCESS, FAILED, RETRY
    records_processed  BIGINT,
    records_failed     BIGINT,
    error_message      TEXT,
    duration_seconds   INTEGER,
    metadata           JSONB        DEFAULT '{}'
);

CREATE INDEX IF NOT EXISTS idx_pr_pipeline_date ON pipeline_run(pipeline_name, run_date);
CREATE INDEX IF NOT EXISTS idx_pr_status ON pipeline_run(status);
