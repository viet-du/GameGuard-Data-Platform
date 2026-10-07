# Changelog

All notable changes to **GameGuard Data Platform** are documented in this file.

The format is based on [Keep a Changelog](https://keepachangelog.com/en/1.1.0/),
and this project adheres to [Semantic Versioning](https://semver.org/spec/v2.0.0.html)
once releases begin.

---

## [Unreleased]

### Added
- **`scripts/live_game_simulator.py`** — interactive 10-player FPS match
  simulator with 1 hidden cheater (aimbot + wallhack + speedhack).
  Generates real GameGuard event contract v2 events (session, match,
  combat, movement, system, report) and ships them to Kafka if available,
  otherwise stdout/file. Prints a live battle log, final scoreboard,
  and detection-signals table comparing cheater vs normal players
  (reaction time, accuracy, headshot %, move speed, instant kills).
  Makefile targets: `make gen-live` and `make gen-live-3`.
- **`README.md` §4** — Live Game Simulator section (new). Renumbered
  all subsequent sections; added **§18 Deployment Workflow** (local /
  VM / managed cloud matrix).
- **`Makefile`** — `gen-live` and `gen-live-3` targets.

### Changed
- README sections renumbered to add Live Game Simulator upfront and
  Deployment Workflow before Quick Start. Total now: 26 sections, 1–26,
  no gaps, no duplicates.

---

## [0.1.0] — 2026-10-07 — Phase A Scaffold

### Added
- **Monorepo** service-based layout at repo root with 8 application services
  (`event_collector`, `synthetic_generator`, `bronze_ingest`,
  `silver_transform`, `gold_model`, `detection_engine`, `case_management`,
  `observability`) plus Airflow DAGs under `services/orchestration`.
- **`docker-compose.yml`** with 25 services (8 app + 17 infra):
  Kafka (KRaft), Kafka init, Zookeeper, ClickHouse, PostgreSQL, MinIO
  (S3-compatible R2 stand-in), Airflow (webserver/scheduler/worker),
  Spark (master/worker), Grafana, Prometheus, Redis,
  Schema Registry, and all 8 application services.
- **`Makefile`** with targets: `up`, `down`, `logs`, `ps`, `gen-1m`,
  `gen-10m`, `gen-100m`, `ingest`, `bronze`, `silver`, `gold`, `detect`,
  `airflow`, `test`, `lint`, `benchmark`.
- **`.env.example`** with all required env vars (Kafka, Postgres,
  ClickHouse, MinIO, Airflow, Grafana, game version, etc.).
- **`.gitignore`** for Python, Spark, Airflow, `.env`, IDE files.
- **`infra/`** directory:
  - `kafka/topics.md` — documented topic spec (5 topics from doc §7.1).
  - `postgres/init.sql` — gold warehouse schema (fact + dim tables).
  - `clickhouse/init.sql` — OLAP tables for detection + cases.
  - `airflow/requirements.txt` — Airflow-side Python deps.
  - `grafana/datasources.yml` + `dashboards/pipeline-health.json`.
  - `prometheus.yml` — scrape config.
- **`schemas/`** directory with JSON Schemas: `event_v2.json`,
  `match.json`, `session.json`, `case.json`.
- **`shared/gameguard_common/`** library:
  - `config.py` — Pydantic settings (env-driven).
  - `logging.py` — structlog-based structured logging.
  - `kafka.py` — Kafka producer/consumer factory.
  - `storage.py` — S3/R2 client.
  - `postgres.py` — PostgreSQL connector.
  - `clickhouse.py` — ClickHouse connector.
  - `events.py` — Canonical event Pydantic model + parser (v1/v2 routing).
  - `dq.py` — DQ score weighted formula (doc §6.4).
- **`services/event_collector/`** (FastAPI):
  - `POST /v1/events` endpoint with schema validation.
  - DQ checks (Schema, Type, Event ID, Timestamp, Player/Match ref, Payload size, Schema version).
  - Kafka producer with topic routing.
  - Health + metrics endpoints.
- **`services/synthetic_generator/`** (CLI):
  - 5 player archetypes: `normal`, `high_skill`, `casual`, `dormant`, `anomalous`.
  - Sessionizer, matchmaker, event emitter, fault injector, ground truth.
  - CLI: `python -m generator --scale 1m --rate 1000`.
- **`services/bronze_ingest/`** (Spark streaming/batch):
  - Kafka → MinIO partitioned Parquet
    (`bronze/game_events/ingestion_date=…/hour=…/*.parquet`).
  - Quarantine path for invalid events.
  - Event-time vs ingestion-time separation.
- **`services/silver_transform/`** (Spark batch):
  - Deduplication by `event_id`.
  - Domain extraction (5 silver tables).
  - DQ suite (`quality.py`): uniqueness, completeness, validity,
    temporal consistency, freshness.
- **`services/gold_model/`** (Spark batch):
  - `match_features.py` — `fact_match_player`.
  - `player_features.py` — `fact_player_daily`.
  - `rolling_features.py` — `fact_player_rolling` with 5/10/20-match windows.
  - `quality.py` — grain uniqueness + Silver↔Gold reconciliation + version columns.
  - `warehouse_loader.py` — PostgreSQL JDBC writer (append-only).
  - `silver_to_gold.py` — orchestrator that wires modules and handles I/O.
- **`services/detection_engine/`**:
  - `detectors/statistical.py` — z-score, percentile, IQR.
  - `detectors/rules.py` — domain consistency rules.
  - `detectors/ml.py` — Isolation Forest + Autoencoder scaffold (optional).
  - `detectors/baselines.py` — peer-group baselines (skill/mode/region/version).
  - `risk/scorer.py` — composite risk score formula (doc §9.1) with
    `detector_version` + `feature_version`.
  - `risk/queue_router.py` — NORMAL / REVIEW / HIGH_RISK routing.
  - `streaming/spark_streaming_detect.py` — Spark Structured Streaming.
  - `batch/spark_batch_detect.py` — Spark batch detection.
- **`services/case_management/`** (FastAPI):
  - `lifecycle.py` — Case lifecycle state machine (doc §10.2).
  - `models/schemas.py` — Case structure (doc §10.1).
  - `evidence/package_builder.py` — Evidence package builder (doc §10.3).
  - `api/routes.py` — CRUD endpoints.
  - `db.py` — DB layer.
- **`services/orchestration/`** (Airflow):
  - `dags/daily_gameguard_pipeline.py` — 10-step DAG (doc §11).
  - `dags/hourly_streaming_health.py` — pipeline health monitoring.
- **`services/observability/`**:
  - FastAPI service exposing `/metrics` for Prometheus.
- **`docs/`** directory:
  - `architecture.md` — data-flow and topology.
  - `data_dictionary.md` — Silver/Gold tables.
  - `event_taxonomy.md` — 7 event domains expanded.
  - `runbook.md` — ops runbook.
  - `benchmark.md` — 1M/10M/100M template.
  - `api.md`, `database.md`, `workflow.md`, `coding_convention.md`.
- **`scripts/`** directory:
  - `bootstrap.sh`, `gen_1m.sh`, `gen_10m.sh`, `gen_100m.sh`, `seed_grafana.sh`.
- **`notebooks/`** directory placeholder.
- **`README.md`** — comprehensive 24-section overview.
- **`PLAN.md`** — phased implementation plan and decision log.

### Notes
- Code quality: 89 Python files, ~9,287 LOC. All files pass `ast.parse`
  (zero syntax errors). All YAML/JSON valid.
- No signature folders modified (`.agents/`, `.claude/`, `.codex/`,
  `.cursor/`, `.gemini/`, `working_rule.md`, `doc/`).
- Naming follows `working_rule.md` Rule 18:
  snake_case modules, kebab-case for non-Python, UPPER_SNAKE constants.

---

## Conventions

### Change Categories
- **Added** — new feature
- **Changed** — existing functionality changed
- **Deprecated** — soon-to-be removed feature
- **Removed** — now-removed feature
- **Fixed** — bug fix
- **Security** — vulnerability fix or hardening
- **Docs** — documentation only
- **Refactor** — code change that neither fixes a bug nor adds a feature
- **Perf** — performance improvement
- **Test** — added or corrected tests

### Version Bumps
- **MAJOR** (`x.0.0`) — incompatible architecture change.
- **MINOR** (`0.x.0`) — new feature added in backward-compatible manner.
- **PATCH** (`0.0.x`) — backward-compatible bug fix.

### Per-Change Entry Template
```markdown
### [type] — <scope> — <short description>
- Detail 1.
- Detail 2.
- Refs: PLAN.md §X, docs/Y.md, ADR-NNN.
```

### Audit Trail
Every change should record:
1. **What** changed
2. **Why** it changed
3. **Impact** (breaking? deprecation? hotfix?)
4. **Owner** (who approved / implemented)
5. **Refs** (linked PLAN.md section, ADR, or doc)

---

## Decision Records (chronological extract)

| Date | ID | Decision | Reason |
|---|---|---|---|
| 2026-10-07 | ADR-001 | Kafka KRaft mode (no Zookeeper) | Single-node dev, simpler ops |
| 2026-10-07 | ADR-002 | MinIO as R2-compatible stand-in | Cost-free dev, same S3 API |
| 2026-10-07 | ADR-003 | Separate FastAPI services per bounded context | Independent deploy, clear contracts |
| 2026-10-07 | ADR-004 | Service-based layout over layer-based | Better portfolio storytelling; matches proposal diagram |
| 2026-10-07 | ADR-005 | structlog + JSON output | Production-ready, easy Loki/Grafana parsing |
| 2026-10-07 | ADR-006 | In-memory dedup in collector; Redis for multi-instance | Acceptable for prototype |
| 2026-10-07 | ADR-007 | ML detectors behind `ENABLE_ML` flag | Avoid TF deps by default |
| 2026-10-07 | ADR-008 | Append-only PostgreSQL writes | Auditability; reproducibility |
| 2026-10-07 | ADR-009 | Match-sequence (not event-time) windows for rolling features | Consistent comparison across play cadences |

---

## Upcoming (Planned)

See `PLAN.md` §2 for full backlog. Highlights:

- **W1** — Boot platform + smoke ingestion (`make up` + 1K synthetic events).
- **W2** — Bronze + Silver + DQ end-to-end on 1M events.
- **W3** — Gold + features + risk score end-to-end.
- **W4** — Case management + observability dashboard live.
- **P9** — 1M / 10M / 100M benchmark reports.
- **P8** — Optional ML (Isolation Forest + classifier) after P0–P7 stable.

---

[Unreleased]: #compare-unreleased
[0.1.0]: #010--2026-10-07--phase-a-scaffold