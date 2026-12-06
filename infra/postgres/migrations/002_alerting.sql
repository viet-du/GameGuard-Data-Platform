--
-- Idempotent migration for the alerting layer.
--
-- `init.sql` only runs when the Postgres volume is first created. On an
-- existing environment the new objects must be applied explicitly:
--
--     docker compose exec -T postgres psql -U gameguard -d gameguard_gold \
--         < infra/postgres/migrations/002_alerting.sql
--
-- Every statement below is IF NOT EXISTS, so it is safe to re-run.
--

CREATE EXTENSION IF NOT EXISTS "uuid-ossp";

-- ─────────────────────────────────────────────────────────────────────────────
-- fact_alert — alerts emitted by the detection engine
-- ─────────────────────────────────────────────────────────────────────────────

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
-- ml_feedback — reviewer labels used to retrain the ML model
-- ─────────────────────────────────────────────────────────────────────────────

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
