# GameGuard Data Platform

> **Real-time Game Telemetry & Behavioral Anomaly Detection**
> Data Engineering · Streaming · Data Quality · Anomaly Detection

A production-style Data Engineering portfolio project that ingests multiplayer
gameplay telemetry, validates and curates it through a Medallion Data Lake
(Bronze → Silver → Gold), and surfaces statistically explainable anomaly cases
for human investigation.

> **Boundary:** the platform detects statistical/behavioral anomalies and
> creates investigation cases; it **does not** implement, distribute or teach
> cheat software. All telemetry is **synthetic**.

---

## 1. Project at a Glance

| Item | Definition |
|---|---|
| Project type | Production-style Data Engineering portfolio project |
| Domain | Multiplayer FPS / Game Integrity / LiveOps |
| Primary role | Data Engineer / Data Platform Engineer |
| Data | Synthetic gameplay telemetry resembling production event streams |
| Core architecture | Event-driven + Medallion Data Lake + Streaming + Batch |
| Target scale | 1M → 10M → 100M+ synthetic events (progressive) |
| Boundary | Anomaly detection + case investigation; no cheat implementation |

---

## 2. Problem Statement

A multiplayer game continuously generates gameplay, combat, session, system and
player-report events. At scale, manual inspection cannot reliably identify
unusual behavior. A data platform is required to:

- Ingest telemetry with low latency
- Preserve raw evidence (immutable Bronze)
- Build player/match features at multiple granularities
- Compare behavior against appropriate baselines (peer groups)
- Surface high-risk cases for human investigation
- Provide **explainable** risk scores — never opaque binary decisions

A player anomaly can originate from a **telemetry or infrastructure problem**.
Therefore the platform needs technical context and data-quality monitoring,
not only gameplay statistics.

---

## 3. High-Level Architecture

![GameGuard end-to-end architecture](<image-end-end/end-to-end(artrituech).png>)

```
GAME CLIENT / GAME SERVER
        │
        │   TELEMETRY
        ▼
┌──────────────────────────┐
│   Event Collector API    │   ← schema / contract validation
│        (FastAPI)         │
└──────────┬───────────────┘
           ▼
        KAFKA   (game.events.raw, .combat, .session, .system, .report)
        ╱   │   ╲
       ▼             ▼
   REAL-TIME       DATA LAKE
   Spark Stream    Bronze / R2 (object storage)
        │             │
        ▼             ▼
   Features        Spark ──► Silver ──► Gold
        │             │             │
        ▼             ▼             ▼
  Anomaly Engine   Validated    PG Warehouse + BI
        │
        ▼
  Risk / alerts
        │
        ▼
  ClickHouse ──► Grafana
        │
        ▼
  Case Management ──► Human Review ──► Label / Feedback ──► Model / Rule Update
```

### Architectural Principles

- Event-driven ingestion and decoupling.
- Immutable raw Bronze evidence.
- Separate **event time** from **ingestion time**.
- Idempotent transformations.
- Useful date/identity partitioning.
- Streaming for fast detection; batch for historical truth and reprocessing.
- Explainable and auditable detection.
- Data quality as a **first-class** stage.
- Version schemas, features and detectors.
- **No irreversible business decision** from one model output.

---

## 4. Live Game Simulator (interactive demo)

> **TL;DR:** skip ahead to this section if you just want to see the platform
> in action. The live simulator runs 1 match with 1 hidden cheater in ~30
> seconds and produces a full battle log + detection signals table.
> Then come back here for the architecture details.

For a **quick interactive end-to-end demo** without generating millions of
events, use the live game simulator:

```bash
# Run 1 match with 1 hidden cheater — events go to Kafka (if running)
# or stdout otherwise. Prints a battle log, scoreboard, and detection
# signals.
make gen-live

# Or 3 consecutive matches at a faster tick rate
make gen-live-3
```

What the simulator does:

- Spins up **10 players** on a 5v5 team deathmatch map
- Emulates a **hidden cheater** (default: `P004`) using **aimbot**,
  **wallhack**, and **speedhack**
- Generates real `session`, `match`, `combat`, `movement`, `system`,
  and `report` events following the **event contract v2** schema
- Sends events to Kafka topic `game.events.raw` (or stdout/file fallback)
- Prints a **battle log** in real time, including kills, headshots,
  and reaction times
- After the match, prints a **final scoreboard** and a
  **detection signals** table comparing cheater vs normal players

Example output of the detection signals section:

```
DETECTION SIGNALS (cheater vs normal)

Avg reaction time       normal=340 ms    cheater=33 ms     ⚠ cheater < 100ms
Accuracy                normal=29.6%     cheater=100.0%    ⚠ cheater > 80%
Headshot %              normal=0%        cheater=100%      ⚠ cheater > 60%
Avg move speed          normal=4.2 m/s   cheater=10.0 m/s  ⚠ cheater > 2x normal
Instant kills (RT<80ms) normal=0         cheater=3         ⚠ flag
Perfect-aim shots       normal=0         cheater=3         ⚠ flag

Expected risk score (cheater): HIGH_RISK
Expected queue:               REVIEW / HIGH_RISK
```

The simulator is implemented in `scripts/live_game_simulator.py` and is
the **fastest way to validate** that the platform detects cheating
without waiting for 1M-event batch runs.

---

## 5. Repository Layout (service-based monorepo)

```
GameGuard Data Platform/
├── docker-compose.yml          # all infra + services
├── Makefile                    # convenience targets (up/down/gen/test/...)
├── .env.example
├── infra/
│   ├── kafka/topics.md
│   ├── postgres/init.sql       # gold warehouse schema
│   ├── clickhouse/init.sql     # olap tables for detection + cases
│   ├── airflow/requirements.txt
│   └── grafana/                # datasources + pipeline-health dashboard
├── services/
│   ├── event_collector/        # FastAPI  — POST /v1/events, validation
│   ├── synthetic_generator/    # CLI — realistic event sequences
│   ├── bronze_ingest/          # Spark Structured Streaming → Parquet (R2)
│   ├── silver_transform/       # Bronze → Silver (validated, deduped)
│   ├── gold_model/             # Silver → Gold (facts/dims + features) → PG
│   ├── detection_engine/       # Streaming + batch anomaly detection
│   ├── case_management/        # Investigation workflow + API
│   ├── orchestration/          # Airflow DAGs (daily + hourly)
│   └── observability/          # Prometheus /metrics exporters
├── shared/gameguard_common/    # Cross-service utilities (config, kafka, storage, ...)
├── schemas/                    # JSON Schemas for contracts (event_v2.json, ...)
├── docs/                       # architecture, data dictionary, runbook, ...
├── notebooks/                  # exploration notebooks
├── scripts/                    # bootstrap, gen_1m, gen_10m, gen_100m, live_game_simulator, ...
├── PLAN.md                     # implementation plan
├── CHANGELOG.md                # change log
├── working_rule.md             # AI working rules (read-only)
└── .gitignore
```

---

## 6. Data Source & Synthetic Data Strategy

### 6.1 Event Taxonomy

| Domain | Example events | Purpose |
|---|---|---|
| Session | `login`, `logout`, `session_start`, `session_end` | Sessionization & engagement |
| Match | `match_start`, `player_joined`, `match_end`, `disconnect` | Match lifecycle |
| Combat | `weapon_fire`, `hit`, `damage`, `kill`, `death` | Behavioral features |
| Movement | `position_update`, `vehicle_enter`, `vehicle_exit` | Movement consistency |
| Economy | `reward`, `purchase`, `currency_change` | Economy integrity |
| System | `crash`, `latency`, `server_error`, `game_version` | Technical context |
| Report | `player_report` | Human feedback / investigation context |

### 6.2 Event JSON Contract

```json
{
  "event_id": "evt_001",
  "event_type": "combat",
  "schema_version": 2,
  "player_id": "P001",
  "match_id": "M1001",
  "event_time": "2026-10-07T08:00:01Z",
  "ingestion_time": "2026-10-07T08:00:03Z",
  "game_version": "1.4.2",
  "server_id": "SEA-17",
  "payload": {
    "weapon": "rifle",
    "distance": 120,
    "damage": 32,
    "headshot": false
  }
}
```

### 6.3 Synthetic Generator

- Generate distinct player **archetypes** (normal / high-skill / casual /
  dormant / anomalous) instead of uniform random rows.
- Generate temporal sequences: **sessions → matches → events**.
- Inject **data-quality faults** separately from behavioral anomalies.
- Generate version changes, server effects, regional differences and
  traffic spikes.
- Keep ground truth hidden inside evaluation only — production-style
  detection must not access it.

CLI usage:

```bash
python -m generator --scale 1m   --rate 1000     # 1M events
python -m generator --scale 10m  --rate 5000     # 10M events
python -m generator --scale 100m --rate 20000    # 100M events (benchmark)
```

---

## 7. Medallion Data Lake

### 7.1 Bronze — Raw Evidence (immutable)
```
bronze/game_events/
    ingestion_date=YYYY-MM-DD/
        hour=HH/
            *.parquet
```
- Preserve raw payload + metadata.
- No silent overwrites of source records.
- Store `event_time` and `ingestion_time` separately.
- Retain `schema_version` and source metadata.

### 7.2 Silver — Validated & Normalized

| Table | Grain | Main fields |
|---|---|---|
| `silver_game_events` | One normalized event | `event_id`, `player_id`, `match_id`, `event_time`, `event_type` |
| `silver_matches` | One match | `match_id`, `mode`, `map`, `server`, `start/end` |
| `silver_sessions` | One player session | `session_id`, `player_id`, `start/end`, `duration` |
| `silver_combat_events` | One combat event | `attacker`, `victim`, `weapon`, `damage`, `outcome` |
| `silver_reports` | One report | `report_id`, `reporter`, `reported_player`, `match`, `reason` |

### 7.3 Gold — Curated Facts & Dimensions

| Table | Purpose |
|---|---|
| `fact_match_player` | Player performance within a match |
| `fact_player_daily` | Daily player aggregates |
| `fact_player_rolling` | Rolling 5/10/20-match features |
| `fact_anomaly` | Detection results and scores |
| `fact_case` | Investigation cases and review outcomes |
| `dim_player` | Synthetic player attributes |
| `dim_match` | Match metadata |
| `dim_game_version` | Release metadata |
| `dim_server` | Server/region metadata |

---

## 8. Pipeline Design & Data-Quality Checks

### 8.1 Ingestion Checks

| Check | Example | Failure action |
| Type | `damage` numeric | Quarantine |
| Event ID | Unique identifier | Deduplicate |
| Timestamp | Valid timestamp | Quarantine |
| Player reference | `player_id` exists | Quarantine |
| Match reference | `match_id` exists | Quarantine |
| Payload size | Below limit | Reject |
| Schema version | Supported version | Route to parser |

### 8.2 Silver Checks

- Uniqueness of `event_id`.
- Completeness of required dimensions.
- Referential integrity for `player_id` / `match_id`.
- Domain range checks.
- Temporal consistency with match lifecycle.
- Freshness SLA.
- Distribution-shift checks.
- Schema-drift detection.

### 8.3 Gold Checks

- One row per declared grain.
- No duplicated player-match combinations.
- Silver-to-Gold aggregate reconciliation.
- Feature windows use **strict time cutoffs** to avoid leakage.
- Detection outputs carry `feature_version` and `detector_version`.

### 8.4 Data-Quality Score

```
DQ Score = weighted(
    completeness,
    uniqueness,
    validity,
    consistency,
    freshness,
    referential_integrity
)
```

---

## 9. Streaming Pipeline

### 9.1 Kafka Topics

| Topic | Partition key | Consumer |
|---|---|---|
| `game.events.raw` | `player_id` or `match_id` | Validation / archival |
| `game.events.combat` | `match_id` | Combat features |
| `game.events.session` | `player_id` | Sessionization |
| `game.events.system` | `server_id` | Technical monitoring |
| `game.events.report` | `reported_player_id` | Case enrichment |

### 9.2 Streaming Requirements

- At-least-once ingestion is acceptable if downstream processing is idempotent.
- Track offsets and consumer lag.
- Use **event-time** windows and **watermarks** for late events.
- Separate invalid events from valid streams.
- Expose throughput and end-to-end latency.

### 9.3 Prototype Targets

| Metric | Target |
|---|---|
| Event ingestion | < 2 sec median |
| Stream processing | < 10 sec median |
| Detection availability | < 30 sec from event |
| Daily batch | Within defined daily SLA |

---

## 10. Behavioral Feature Engineering

### 10.1 Match Features
- Kills, deaths, assists.
- Damage and damage/minute.
- Accuracy-related metrics.
- Headshot proportion.
- Action frequency.
- Match duration.
- Disconnect/abandonment indicators.

### 10.2 Rolling Player Features
- Mean, median and standard deviation across recent matches.
- Percentiles and robust statistics.
- Recent-vs-historical change.
- Consistency across sessions.
- Persistence of unusual behavior.

### 10.3 Contextual Baselines
Compare players against appropriate **peer groups** segmented by:
skill tier, game mode, region, platform and game version. This reduces
false positives against legitimate high-skill players.

---

## 11. Anomaly Detection & Risk Engine

### 11.1 Detection Layers

| Layer | Technique | Role |
|---|---|---|
| Statistical | z-score, percentile, IQR, rolling distribution | Peer-baseline deviation |
| Rule | Domain consistency rules | Deterministic anomalies |
| ML | Isolation Forest / Autoencoder / classifier | Optional advanced detection |
| Persistence | Cross-match recurrence | Confidence over time |
| Context | Version/server/region correlation | Separate player vs system effects |

### 11.2 Risk Score

```
risk_score = weighted(
    statistical_anomaly,
    rule_anomaly,
    behavioral_consistency,
    persistence,
    contextual_evidence
)
```

- Risk score is an **investigation priority**, not automatic punishment.
- Every score carries `detector_version` and `feature_version`.
- Store **top contributing signals** for explainability.
- Use queues `NORMAL / REVIEW / HIGH_RISK`.
- Calibrate thresholds against synthetic ground truth and FPR.

---

## 12. Investigation Case Management

### 12.1 Case Structure
```
case_id
player_id
match_id
created_at
risk_score
risk_level
detector_version
feature_version
top_signals
historical_context
related_reports
review_status
reviewer_label
reviewed_at
```

### 12.2 Review Lifecycle
```
DETECTED
   │
   ▼
TRIAGED
   │
   ├──► FALSE_POSITIVE
   │
   └──► NEEDS_REVIEW
             │
             ├──► CONFIRMED_ABNORMAL
             │
             └──► DISMISSED
```

### 12.3 Evidence Package
- Recent match statistics.
- Peer baseline comparison.
- Rolling historical trend.
- Top anomaly signals.
- Game-version / server / region context.
- Relevant reports.
- Data-quality status of underlying events.

---

## 13. Batch Processing & Orchestration (Airflow)

DAG `daily_gameguard_pipeline`:

```
1. ingest_manifest
2. validate_bronze
3. bronze_to_silver
4. silver_quality_checks
5. build_daily_features
6. build_rolling_features
7. build_gold_tables
8. refresh_detection_training_set
9. generate_daily_metrics
10. publish_report
```

Tasks MUST be **idempotent**, support bounded retries, separate processing
failures from business-rule failures, persist task metadata and DQ results,
and support date-partition backfills.

---

## 14. Test Strategy

### 14.1 Unit Tests
- Schema validation, feature calculations, sessionization, risk score,
  rule engine, partition/date handling.

### 14.2 Data Tests
- Uniqueness, null/completeness, referential integrity, accepted values,
  distribution drift, freshness, source-to-target reconciliation.

### 14.3 Integration Tests
- Synthetic event → Kafka → Spark → Silver → Gold.
- Duplicate event → exactly one analytical record.
- Late event → watermark handling.
- Schema v1/v2 → compatible parser.
- Invalid event → quarantine and metric increment.
- Kafka restart → consumer resumes correctly.
- Spark restart → idempotent output.

### 14.4 Detection Tests
- Known synthetic anomaly cohort ranks above normal cohort.
- High-skill normal cohort is not systematically flagged.
- System-wide telemetry fault does not look player-specific.
- Game-version changes do not create uncontrolled false positives.
- Evaluate precision, recall, FPR and investigation volume.

### 14.5 Performance Tests (Benchmark)

| Scale | Goal |
|---|---|
| 1M events | Development correctness |
| 10M events | Integration / resource profiling |
| 100M events | Throughput / storage benchmark |
| 500M events | Optional stress test |

---

## 15. Data Platform Observability

### 15.1 Infrastructure Metrics
- Kafka throughput / lag.
- Spark processing time.
- Airflow success / failure / retry.
- PostgreSQL / ClickHouse query latency.
- Object storage growth.

### 15.2 Data Metrics
- Events/minute, invalid event rate, duplicate rate, late event rate,
  freshness, DQ score, anomaly rate, cases/hour.

### 15.3 Example Dashboard (`pipeline-health.json`)

```
GAMEGUARD PIPELINE HEALTH

Events/min                 24,891
Kafka lag                     1.8 sec
Invalid events                0.14%
Duplicates                    0.07%
Late events                   0.22%
Silver freshness              2.1 min
Gold freshness                4.8 min
DQ score                      98.9%
Open cases                    183
Detection latency             12 sec
```

---

## 16. Data Governance & Security

- Use **synthetic** player identifiers only.
- Avoid unnecessary personal information.
- Separate raw-telemetry permissions from analytics access.
- Log detector / schema versions for auditability.
- Keep investigation decisions traceable to evidence.
- Define retention rules.
- Treat model output as **decision support**, not unquestionable truth.

---

## 17. Cost-Conscious Deployment

| Component | Prototype |
|---|---|
| Object storage | Cloudflare R2 (R2-compatible MinIO for dev) |
| Streaming | Kafka in Docker (KRaft mode) |
| Compute | Local Spark; optional Databricks Free Edition |
| Orchestration | Airflow in Docker |
| Warehouse | PostgreSQL |
| Real-time OLAP | ClickHouse |
| Visualization | Grafana + optional Power BI |
| CI/CD | GitHub Actions |
| Containerization | Docker Compose |

> The logical architecture is **vendor-neutral** — the same design can later
> map to AWS, GCP or Azure.

---

## 18. Deployment Workflow

The platform is built so that the same logical design works in three
deployment modes:

| Mode | Where | When to use |
|---|---|---|
| **Local Docker Compose** | Your machine (`make up`) | Development, demos, portfolio interviews |
| **Single-node cloud VM** | 1× large VM (e.g. AWS EC2 / GCP Compute) | Small benchmarks, 1M–10M events |
| **Managed services** | AWS / GCP / Azure | Production scale (100M+ events) |

### Local Development (default)

```bash
cp .env.example .env
make up
make gen-live   # 1 match with 1 cheater
```

### Single-node VM

1. Provision a VM (≥ 8 vCPU, 32 GB RAM, 200 GB SSD).
2. Install Docker + Docker Compose.
3. Clone the repo, `cp .env.example .env`, `make up`.
4. Tune `docker-compose.yml` resource limits.
5. For benchmarks > 10M events, increase Spark worker memory.

### Managed Services (vendor-neutral mapping)

| Local component | AWS | GCP | Azure |
|---|---|---|---|
| MinIO | S3 | Cloud Storage | Blob Storage |
| Kafka | MSK | Pub/Sub | Event Hubs |
| PostgreSQL | RDS | Cloud SQL | Azure Database |
| ClickHouse | ClickHouse Cloud | ClickHouse Cloud | ClickHouse Cloud |
| Spark | EMR / Glue | Dataproc | Synapse / Databricks |
| Airflow | MWAA | Cloud Composer | Data Factory |
| Grafana | Managed Grafana | Managed Grafana | Managed Grafana |

---

## 19. Quick Start

```bash
# 1. Clone & configure
git clone <repo>
cd "GameGuard Data Platform"
cp .env.example .env

# 2. Boot the entire platform
make up

# 3. Check health of every service
make ps
make logs

# 4. Generate synthetic telemetry (start at 1M for dev)
make gen-1m     # 1M events
make gen-10m    # 10M events (integration)
make gen-100m   # 100M events (benchmark)

# 4b. (Alternative) Run 1 live match with a hidden cheater — interactive demo
make gen-live   # 1 match, real-time, prints scoreboard + detection signals
make gen-live-3 # 3 consecutive matches

# 5. Trigger the data lake + detection pipelines
make bronze
make silver
make gold
make detect

# 6. Open the UIs
#   - Airflow:        http://localhost:8080
#   - Grafana:        http://localhost:3000
#   - FastAPI docs:   http://localhost:8000/docs
#   - Spark UI:       http://localhost:8081
#   - MinIO console:  http://localhost:9001
#   - ClickHouse:     http://localhost:8123
```

---

## 20. Implementation Roadmap (Milestones)

| Milestone | Deliverable | Definition of done |
|---|---|---|
| M1 | Requirements + event taxonomy | Event contract and domain model approved |
| M2 | Synthetic generator | Realistic player / match / event sequences |
| M3 | FastAPI + Kafka | Events reliably enter topics |
| M4 | Bronze / R2 | Raw partitioned Parquet is queryable |
| M5 | Spark Silver | Validated, deduplicated, normalized data |
| M6 | Gold model | Player / match / feature tables with tests |
| M7 | Streaming detection | Near-real-time anomaly scores |
| M8 | Case management | Evidence + review workflow |
| M9 | Observability | Pipeline / data dashboards |
| M10 | Benchmark | 1M / 10M / 100M report |
| M11 | ML optional | Model using reviewed / synthetic labels |
| M12 | Documentation | Architecture, data dictionary, runbook, CV summary |

---

## 21. Recommended Build Order

```
PHASE A  Requirements → Event taxonomy → Data contracts → Domain model
PHASE B  Synthetic simulator → FastAPI → Kafka
PHASE C  Bronze / R2 → Spark → Silver → Data Quality
PHASE D  Gold model → Player features → Match features → Rolling features
PHASE E  Streaming → Spark Structured Streaming → ClickHouse → Grafana
PHASE F  Detection → Statistical anomaly → Rules → Risk score
PHASE G  Investigation → Case management → Evidence → Dashboard → Review
PHASE H  Feedback → Labels → Evaluation → Optional ML → Versioning
PHASE I  Production engineering → Tests → Observability → Benchmark → Docs
```

---

## 22. Recommended Build Order

- [ ] A synthetic event reaches Kafka.
- [ ] The event is validated and archived to Bronze.
- [ ] The event contributes correctly to Silver and Gold.
- [ ] Streaming detection produces a score within target latency.
- [ ] Invalid / duplicate events appear in DQ metrics.
- [ ] A suspicious case contains reproducible evidence.
- [ ] A reviewer label is stored.
- [ ] Airflow can rebuild partitions.
- [ ] Restart / retry does not corrupt outputs.
- [ ] Benchmark and architectural trade-offs are documented.

---

## 23. Definition of Done

- **No** cheat creation, evasion or exploit development.
- **No** automatic permanent punishment from one anomaly score.
- **No** claim that synthetic data reproduces proprietary anti-cheat systems.
- **No** real player PII.

---

## 24. Non-Goals

| Topic | File |
|---|---|
| Architecture & data-flow | [`docs/architecture.md`](docs/architecture.md) |
| Event taxonomy | [`docs/event_taxonomy.md`](docs/event_taxonomy.md) |
| Data dictionary (Silver / Gold) | [`docs/data_dictionary.md`](docs/data_dictionary.md) |
| API reference | [`docs/api.md`](docs/api.md) |
| Database / warehouse | [`docs/database.md`](docs/database.md) |
| Workflow & DAGs | [`docs/workflow.md`](docs/workflow.md) |
| Coding convention | [`docs/coding_convention.md`](docs/coding_convention.md) |
| Ops runbook | [`docs/runbook.md`](docs/runbook.md) |
| Benchmark report template | [`docs/benchmark.md`](docs/benchmark.md) |
| **Implementation roadmap** | [`/PLAN.md`](../PLAN.md) |
| **Change log** | [`/CHANGELOG.md`](../CHANGELOG.md) |

---

## 25. Documentation Map

1. Study game-telemetry event design and event-driven architecture.
2. Study Kafka partitioning, consumer groups, delivery semantics and
   schema evolution.
3. Study event-time processing, watermarking and late / out-of-order events.
4. Study Medallion architecture, Parquet partitioning and incremental
   processing.
5. Study data-quality dimensions and production observability.
6. Study statistical anomaly detection and peer-group baselines.
7. Study false-positive control and human-in-the-loop investigation.
8. Study feature leakage, temporal validation and drift.
9. Study benchmark methodology for throughput, latency and storage.
10. **Only after the data platform is stable**, evaluate optional ML methods.

> A strong engineer must explain **trade-offs, failure modes, contracts,
> idempotency, partitioning, late events, data quality and operations** —
> not merely show a trained model.

---

## 26. Research Plan (for the engineer maintaining this project)

- [ ] GitHub repository with Docker Compose.
- [ ] Architecture and data-flow diagrams.
- [ ] Event taxonomy and JSON schemas.
- [ ] Synthetic telemetry generator.
- [ ] Kafka topic specification.
- [ ] Bronze / Silver / Gold model.
- [ ] Spark batch and streaming jobs.
- [ ] Airflow DAGs.
- [ ] Data-quality test suite.
- [ ] Anomaly detection module.
- [ ] Risk scoring and evidence package.
- [ ] Case-management API / tables.
- [ ] Grafana / BI dashboards.
- [ ] Benchmark report.
- [ ] Technical README and runbook.

---

> **GAMEGUARD** — *from raw gameplay events to explainable anomaly intelligence.*