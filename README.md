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

📄 **Tài liệu:**
- [Hướng dẫn sử dụng](docs/user_guide.md) — cài đặt, chạy thử, xử lý cảnh báo, phản hồi lại cho mô hình
- [Tổng quan dự án](docs/project_overview.md) — bài toán, vai trò từng tool, mục tiêu, test
- [Benchmark & đánh giá chất lượng phát hiện](docs/benchmark_results.md) — throughput, latency, storage, precision/recall/FPR
- [Đánh giá detection (chi tiết)](docs/detection_evaluation.md) — confusion matrix, đường cong ngưỡng, phân tích cohort
- [Spec vẽ sơ đồ end-to-end](docs/architecture_diagram_spec.md) — đầy đủ node/cạnh/màu/ngưỡng để tự thiết kế & vẽ sơ đồ riêng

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
| **Toolchain** | Kafka · FastAPI · Spark (Streaming + Batch) · MinIO/S3 · PostgreSQL · ClickHouse · Airflow · IsolationForest · Redis · Prometheus/Grafana · Docker |
| **Test status** | 103 unit test · 14 bài kiểm chứng hệ thống · DAG 9/9 task SUCCESS |
| **Benchmark** | 392 events/sec ingestion · latency p95 2.7 ms · precision 0.86 / recall 1.00 (threshold 0.70) |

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

### 2.1 Yêu cầu cụ thể (Requirements) — mỗi yêu cầu được kiểm chứng ở §14

| # | Yêu cầu | Bắt buộc | Công cụ chính |
|---|---|---|---|
| R1 | Nhận event với độ trễ thấp, không mất event | ✅ | Kafka, FastAPI, Spark |
| R2 | Giữ bằng chứng gốc bất biến (immutable Bronze) | ✅ | MinIO / S3 Parquet |
| R3 | Chất lượng dữ liệu được kiểm tra tự động, lỗi bị cô lập | ✅ | `shared/dq.py`, `silver/quality.py` |
| R4 | Tính feature ở nhiều độ mịn (match / daily / rolling) | ✅ | Spark Batch, PostgreSQL |
| R5 | So sánh hành vi với baseline của peer group phù hợp | ✅ | `detectors/baselines.py` |
| R6 | Điểm rủi ro **có giải thích**, không phải quyết định đen hộp | ✅ | `risk/scorer.py`, IsolationForest |
| R7 | Tạo case điều tra để con người quyết định | ✅ | `case_management/`, `alert_service.py` |
| R8 | Hệ thống học từ feedback của người review | ⭐ Mở rộng | `feedback_service.py`, `retrain_model.py` |
| R9 | Chạy lại được một ngày dữ liệu bất cứ lúc nào (idempotent) | ✅ | Airflow, partition pruning |

---

## 3. High-Level Architecture

![GameGuard end-to-end architecture](<image-end-end/end-to-end(artrituech).png>)

> 📐 Bản vector (sắc nét, tự do zoom): [`image-end-end/end-to-end.svg`](<image-end-end/end-to-end.svg>)
> Sinh lại bằng `python3 scripts/generate_architecture_diagram.py`
>
> 🎨 **Muốn tự thiết kế & vẽ lại sơ đồ?** Xem
> [`docs/architecture_diagram_spec.md`](docs/architecture_diagram_spec.md) — file spec
> đầy đủ 26 node, 29 cạnh, bảng màu, ngưỡng detector, cấu trúc bảng, state machine
> và 6 biến thể sơ đồ để dùng.

<details>
<summary><b>Luồng dữ liệu dạng text (ASCII)</b></summary>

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
  Anomaly Engine   Spark ──► Silver ──► Gold
        │             │             │
        ▼             ▼             ▼
  Risk / alerts  Validated   PG Warehouse + BI
        │
        ▼
  ClickHouse ──► Grafana
        │
        ▼
  Case Management ──► Human Review ──► Label / Feedback ──► Model / Rule Update
```

</details>

### 3.0.1 Bốn nhánh xử lý song song

Kiến trúc chia thành **4 nhánh** chạy song song trên cùng nguồn event, mỗi nhánh phục vụ một mục tiêu khác nhau:

| Nhánh | Đường đi | Mục đích | Độ trễ |
|-------|----------|----------|--------|
| **Realtime** | Kafka → Spark Structured Streaming → detectors → `game.alerts` | Phát hiện nhanh, cảnh báo kịp thời | Giây |
| **Data Lake** | Kafka → Bronze → Silver → Gold (MinIO + PostgreSQL) | Lưu bằng chứng bất biến, tính feature, tái chạy | Phút |
| **Warehouse/OLAP** | Gold → PostgreSQL → ClickHouse | Truy vấn phân tích, dashboard, điều tra | Giây |
| **Feedback loop** | Case → reviewer → `ml_feedback` → `retrain_model.py` | Mô hình học lại từ nhãn thật | Batch hằng ngày |

### 3.0.2 Vòng đời điều tra (human-in-the-loop)

```
DETECTED → TRIAGED → CONFIRMED_ABNORMAL
                     └→ FALSE_POSITIVE → ml_feedback (negative)
                                        └→ retrain IsolationForest
```

Hệ thống **không tự kết luận** gian lận. `RiskScorer` chỉ xếp hạng điểm rủi ro
0–1 kèm `top_signals` giải thích được; con người xác nhận thì mới đóng case.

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

## 3.1 Mỗi công cụ (tool) được áp dụng — giải quyết bài toán nào

> Chi tiết đầy đủ (cơ chế, lý do chọn, trade-off): [`docs/project_overview.md`](docs/project_overview.md)

| Công cụ | Bài toán được giao | Nhiệm vụ cụ thể trong hệ thống |
|---|---|---|
| **Apache Kafka** | R1 — Nhận event độ trễ thấp, không mất | Topic theo loại event, partition theo `match_id`, buffer bù khi downstream chậm/restart. Backbone của kiến trúc event-driven |
| **FastAPI** (`event_collector`) | R1, R3 — Chặn rác ở biên hệ thống | Validate JSON Schema, parse version v1/v2, quarantine event hỏng + tăng bộ đếm lỗi, publish Kafka. Chặn sớm → downstream không phải kiểm tra lại |
| **Apache Spark** (Streaming + Batch) | R1, R2, R4, R9 — Xử lý khối lượng lớn, chia tải | Structured Streaming từ Kafka (watermark, late event) + Batch đọc Parquet phân vùng. Một engine cho cả hai chế độ → cùng ngữ nghĩa dữ liệu |
| **MinIO** (S3-compatible) | R2, R9 — Lưu bằng chứng gốc bất biến | Bronze append-only + Silver theo partition `ingestion_date/ingestion_hour`. Tương thích S3 → chuyển sang R2/S3 thật chỉ cần đổi endpoint |
| **PostgreSQL** | R4 — Kho phân tích Gold | Bảng fact (`fact_match_player`, `fact_player_daily`, `fact_player_rolling`) + dim. Transaction ACID, join dễ, PK chống trùng |
| **ClickHouse** | Truy vấn tổng hợp độ trễ thấp | Bảng `MergeTree`, ghi liên tục + quét cột nhanh. Bổ sung cho Postgres, không thay thế |
| **Apache Airflow** | R9 — Điều phối, retry, backfill | DAG `daily_gameguard_pipeline` 9 task, mỗi task gọi container, truyền `{{ ds }}` để partition luôn khớp |
| **Scikit-learn `IsolationForest`** | R6 — Bắt mẫu lạ mà rule không viết được | Fit trên vector feature chuẩn hoá, `decision_function` thành một tín hiệu có trọng số trong `RiskScorer` — không phải quyết định cuối |
| **Redis** | R1, R7 — Cache & counter | Đếm event/giây, cache truy vấn dashboard, hàng đợi nhẹ cho tác vụ nền. In-memory → micro-giây |
| **Prometheus + Grafana** | Quan sát vận hành | Scrape Kafka lag, Spark runtime, task Airflow, query latency, storage growth. Grafana visualize + Streamlit dashboard nghiệp vụ |
| **Docker / Compose** | R9 — Tái lập môi trường | 23 service, entrypoint thống nhất `/opt/spark/bin/spark-submit`, scale độc lập từng phần |
| **Makefile** | Giảm thao tác lặp lại | `make up/test/lint/build/benchmark/alerts/ml-retrain/feedback` |
| **Schema Registry** | R3 — Tiến hoá schema an toàn | Đăng ký & kiểm tra schema theo version, hỗ trợ backward/forward compatibility |
| **Pytest** | Chứng minh không hồi quy | 68 test tự động + 14 bài kiểm chứng hệ thống (xem §14) |

**Các bài toán kỹ thuật đã giải quyết** (chi tiết tại [`docs/project_overview.md`](docs/project_overview.md) §6):

| Bài toán | Nguyên nhân | Cách sửa |
|---|---|---|
| S3A `403 Forbidden` | `Dockerfile` CMD truyền S3A credential rỗng, ghi đè config đúng | Gỡ `--conf` S3A khỏi CMD, để `StorageSettings` là nguồn duy nhất |
| S3A `400 Bad Request` | Lẫn `_delta_log/` cũ trong đường dẫn Parquet | Xoá sạch Silver, rebuild bằng batch `overwrite` thuần Parquet |
| `Exit 137` (SIGKILL/OOM) | 1081 file Parquet nhỏ + blob `fault padding` 2MB/event | `maxConcurrentFiles=2`, `openCostInBytes=16MB`, `shuffle.partitions=8`, persist `MEMORY_AND_DISK`, drop `raw_json`, `consolidate_bronze.py`, `--driver-memory 3g` |
| `Duplicate Key` trên `fact_match_player_pkey` | Gold dùng `append`, chạy lại tạo bản ghi trùng | Ghi idempotent (`overwrite` theo ngày / `TRUNCATE`+`INSERT`) |
| Task Airflow chạy chồng nhau | 2 container ghi cùng partition | `retry_delay` 10 phút, mỗi task nhận `{{ ds }}` |
| Partition pruning không hoạt động | Gold đọc toàn bộ Silver | Thêm `--date` cho `silver_to_gold.py`, truyền `{{ ds }}` từ DAG |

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
│   │   └── jobs/               #   bronze_to_silver, consolidate_bronze, quality, schemas
│   ├── gold_model/             # Silver → Gold (facts/dims + features) → PG
│   │   └── jobs/               #   match/player/rolling features, warehouse_loader
│   ├── detection_engine/       # Streaming + batch anomaly detection
│   │   ├── detectors/          #   rules, statistical, baselines, advanced, ml (IsolationForest)
│   │   ├── risk/               #   scorer (risk 0-100), queue_router
│   │   ├── alerting/           #   alert_service (Kafka game.alerts), feedback_service
│   │   └── batch/              #   spark_batch_detect, retrain_model
│   ├── case_management/        # Investigation workflow + API
│   ├── orchestration/          # Airflow DAGs (daily + hourly)
│   │   ├── dags/               #   daily_gameguard_pipeline (9 task), hourly_streaming_health
│   │   └── scripts/            #   run_silver/gold/detection/ml_retrain
│   ├── observability/          # Prometheus /metrics exporters
│   └── dashboard/              # Streamlit — Overview / Detection / Alerts
├── shared/gameguard_common/    # Cross-service utilities (config, kafka, storage, dq, features, ...)
├── shared/tests/                # test_events.py, test_dq.py
├── schemas/                    # JSON Schemas for contracts (event_v2.json, ...)
├── docs/                       # architecture, data dictionary, runbook, project_overview.md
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
| `fact_alert` | Alerts emitted by the detection engine (linked to `fact_case`) |
| `ml_feedback` | Reviewer labels distilled for model retraining |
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
| `game.alerts` | `player_id` | Alert notification (downstream push) |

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
| ML | Isolation Forest (scikit-learn) | Unsupervised outlier detection over the player population |
| Persistence | Cross-match recurrence | Confidence over time |
| Context | Version/server/region correlation | Separate player vs system effects |

### 11.2 Risk Score

```
risk_score = weighted(
    statistical_anomaly,
    rule_anomaly,
    behavioral_consistency,
    persistence,
    contextual_evidence,
    ml_anomaly
)
```

- Risk score is an **investigation priority**, not automatic punishment.
- Every score carries `detector_version` and `feature_version`.
- Store **top contributing signals** for explainability.
- Use queues `NORMAL / REVIEW / HIGH_RISK`.
- Calibrate thresholds against synthetic ground truth and FPR.

### 11.3 ML Anomaly Signal

The ML layer uses **Isolation Forest** (`scikit-learn`, free and open source).
It is trained once per run on the whole player population plus any
reviewer-labelled feedback, then used to score every player.

Two details make it work for anti-cheat rather than just generic outliers:

- **Constant features are dropped.** A feature that never varies (e.g.
  `deaths = 0` in short matches) produces degenerate tree splits, so
  outliers end up in the same leaf as normal rows and score identically.
- **The score blends two components.** Isolation Forest measures how
  isolated a point is *within* the observed distribution, which misses the
  most important cheat case: a player far above the population maximum,
  who lands in the same leaf as the training maximum. The final score is
  therefore the max of the normalised forest score and a distance-based
  z-score component.

If the population is smaller than `min_training_samples` (default 20), the
model stays un-fitted and the pipeline falls back to statistical + rule
signals only — it degrades gracefully instead of crashing.

### 11.4 Alerting Loop

When a player reaches the `REVIEW` threshold, the detection engine performs
a **soft action**:

```
Detection (Isolation Forest + rules + statistics)
  → RiskScorer composite score
  → AlertService
      ├─ INSERT fact_alert              (Postgres gold warehouse)
      ├─ POST /api/v1/cases              (case-management → fact_case)
      ├─ publish to Kafka topic game.alerts
      └─ structured log: alert_emitted
  → Human review closes the case
      → CONFIRMED_ABNORMAL / FALSE_POSITIVE
  → FeedbackService distils the label into ml_feedback
  → next training run reuses the labelled examples
```

The platform **never bans or locks a player automatically** — the alert
raises an investigation, a human decides.

Useful commands:

```bash
make migrate       # apply the alerting-layer schema (existing databases only)
make alerts        # recent alerts straight from Postgres
make alert-stats   # alerts by severity + Kafka topic peek
make feedback      # labelled feedback pool
make ml-retrain    # sync reviewer decisions into ml_feedback
```

> On a fresh environment `init.sql` creates `fact_alert` and `ml_feedback`
> automatically. On an existing database run `make migrate` once.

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

> **Xem tài liệu chi tiết đầy đủ:** [`docs/project_overview.md`](docs/project_overview.md) —
> giới thiệu dự án, bài toán, vai trò từng tool, mục tiêu hoàn thành và kết quả kiểm thử.

### 14.0 Tổng quan bộ test đã chạy

| Hạng mục | Số lượng | Trạng thái |
|---|---:|---|
| Unit test tự động (`pytest`) | **103 test** | ✅ Pass |
| Kiểm chứng hệ thống end-to-end | **14 bài test** | ✅ Pass |
| Chạy DAG Airflow | **9/9 task** | ✅ Success |

### 14.1 Unit Tests — bộ test tự động (`pytest`)

| File test | Số test | Phạm vi kiểm thử |
|---|---:|---|
| `services/detection_engine/tests/test_detection.py` | 35 | 6 rule domain (accuracy, K/D spike, perfect tracking, reaction time, mechanical movement, session intensity), z-score/IQR/percentile, peer-group baseline, MAD + percentile boost, solo-dominator, RiskScorer (0–1, giải thích, cohort ranking) |
| `services/detection_engine/tests/test_alerting.py` | 23 | `AlertService` publish lên Kafka `game.alerts`, `FeedbackService` lưu/đọc feedback, risk score chuẩn hoá, vòng lặp feedback → retrain |
| `services/synthetic_generator/tests/test_generator.py` | 16 | Sinh event/match/session nhất quán, cohort cheater vs normal phân biệt được, sinh theo quy mô lớn |
| `shared/tests/test_events.py` | 11 | Model event, validate, serialize, event-time, partition key, tương thích schema v1/v2 |
| `services/event_collector/tests/test_routes.py` | 6 | Endpoint `POST /v1/events`, `/health`, xử lý lỗi đầu vào, publish Kafka |
| `services/event_collector/tests/test_contract.py` | 5 | JSON Schema contract, parse theo version, backward/forward compatibility |
| `shared/tests/test_dq.py` | 7 | Data-quality rule: null, range, uniqueness, completeness, source-to-target reconciliation |
| **Tổng** | **103** | ✅ Tất cả pass |

Ngoài ra còn có: `services/detection_engine/tests/test_detection.py`,
`services/case_management/tests/`, `services/orchestration/tests/test_dags.py`
(kiểm tra DAG không trùng task_id, đúng dependency).

**Cách chạy:**
```bash
make test                        # toàn bộ
pytest services/ shared/ -v      # trực tiếp
pytest services/detection_engine/tests/ -v   # chỉ detection + alerting
```

### 14.2 Data Tests
- Uniqueness, null/completeness, referential integrity, accepted values,
  distribution drift, freshness, source-to-target reconciliation.
- Kiểm tra chạy tự động trong DAG qua task `silver_quality_checks`.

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

### 14.5 Performance Tests (Benchmark) — số đo thực tế

> Chạy trên stack Docker thật, dữ liệu synthetic, máy dev.
> Chi tiết & cách tái lập: [`docs/benchmark_results.md`](docs/benchmark_results.md)

**Benchmark hiệu năng** (`bash scripts/benchmark.sh --events 10000 --concurrency 20`):

| Chỉ số | Giá trị |
|--------|---------|
| Throughput ingestion | **392 events/sec** |
| Accept rate | 100.00% (10.000/10.000) |
| Latency p50 / p95 / p99 | 2.512 / 2.696 / 2.726 ms |
| Storage Bronze / Silver / Gold | 32.3 MiB / 64.0 KiB / 167.1 MiB |
| PostgreSQL `gameguard_gold` | 13 MB |

**Đánh giá chất lượng phát hiện** (`python3 scripts/evaluate_detection.py`):

| Metric | Threshold 0.60 (mặc định) | Threshold 0.70 (tối ưu) |
|--------|--------------------------|--------------------------|
| Precision | 0.7353 | **0.8646** |
| Recall | **1.0000** | **1.0000** |
| F1 | 0.8475 | **0.9274** |
| FPR | 0.0900 | **0.0392** |

| Scale | Goal |
|---|---|
| 1M events | Development correctness |
| 10M events | Integration / resource profiling |
| 100M events | Throughput / storage benchmark |
| 500M events | Optional stress test |

### 14.6 Bài kiểm chứng hệ thống (System Verification) — 14 bài test

Đây là các bài test kiểm chứng **bài toán đã được giải quyết** end-to-end, chạy trên
stack thật (Docker Compose + Airflow):

| # | Bài test | Cách kiểm chứng | Kết quả |
|---|---|---|---|
| **T1** | Event hợp lệ đi qua collector → Kafka | `test_routes.py` + consume topic | ✅ Pass |
| **T2** | Event sai contract bị từ chối & đếm metric | `test_contract.py` + `invalid_event_rate` | ✅ Pass |
| **T3** | Bronze phân vùng đúng ngày/giờ, append-only | Prefix MinIO `ingestion_date=…/ingestion_hour=…` | ✅ Pass |
| **T4** | Silver khử trùng lặp (duplicate → 1 bản ghi) | `test_dq.py` (uniqueness) | ✅ Pass |
| **T5** | Silver bỏ `fault padding` & `raw_json` | Kiểm tra schema cột Silver | ✅ Pass |
| **T6** | Gold sinh 3 bảng fact + dim, không trùng PK | Truy vấn `information_schema` + re-run Gold | ✅ Pass (idempotent) |
| **T7** | Cohort cheater đứng trên cohort normal | `test_generator.py` + risk score | ✅ Pass |
| **T8** | Risk score có giải thích, trong khoảng [0,100] | `test_alerting.py` | ✅ Pass |
| **T9** | Alert publish được lên Kafka `game.alerts` | `test_alerting.py` + consume topic | ✅ Pass |
| **T10** | Feedback lưu DB và đọc lại được | `test_alerting.py` + bảng `ml_feedback` | ✅ Pass |
| **T11** | Case điều tra chứa evidence tái lập được | `case_management` + evidence package | ✅ Pass |
| **T12** | Airflow DAG chạy trọn 9 task | Chạy DAG `daily_gameguard_pipeline` | ✅ **9/9 SUCCESS** |
| **T13** | Retry / re-run không làm hỏng output | Chạy lại Gold → so checksum | ✅ Pass (idempotent) |
| **T14** | Chất lượng dữ liệu Silver đạt ngưỡng | Task `silver_quality_checks` | ✅ Pass |

**Kết quả chạy DAG xác minh:**
```
DAG: daily_gameguard_pipeline
Run: verify_1009   →   9/9 task SUCCESS

  ✓ validate_bronze              ✓ refresh_detection_training_set
  ✓ bronze_to_silver             ✓ refresh_ml_model
  ✓ build_gold_tables            ✓ generate_daily_metrics
  ✓ silver_quality_checks        ✓ ingest_manifest
                                  ✓ publish_report
```

### 14.7 Mục tiêu hoàn thành bài toán — Definition of Done

| # | Mục tiêu | Trạng thái |
|---|---|---|
| G1 | Event tổng hợp đi qua collector → Kafka → Bronze | ✅ Hoàn thành |
| G2 | Bronze bất biến, phân vùng theo ngày/giờ | ✅ Hoàn thành |
| G3 | Silver: validate + dedup + normalize, loại bỏ dữ liệu rác | ✅ Hoàn thành |
| G4 | Gold: 3 bảng fact + bảng dim trong PostgreSQL, ghi idempotent | ✅ Hoàn thành |
| G5 | Phát hiện 4 lớp: rule, thống kê, peer-group baseline, ML | ✅ Hoàn thành |
| G6 | Risk score có giải thích, chuẩn hoá 0–100 | ✅ Hoàn thành |
| G7 | Alert publish lên Kafka `game.alerts` | ✅ Hoàn thành |
| G8 | Case điều tra có evidence package tái lập được | ✅ Hoàn thành |
| G9 | Vòng lặp feedback → retrain model (human-in-the-loop) | ✅ Hoàn thành |
| G10 | Airflow điều phối 9 task theo lịch ngày, có retry + backfill | ✅ Hoàn thành |
| G11 | Observability: Prometheus + Grafana + dashboard nghiệp vụ | ✅ Hoàn thành |
| G12 | 103 test tự động + 14 bài kiểm chứng hệ thống | ✅ Hoàn thành |
| G13 | DAG chạy trọn vẹn 9/9 task không lỗi | ✅ Hoàn thành |
| G14 | Tài liệu kiến trúc, tool, test, vận hành | ✅ Hoàn thành |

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

> **Hướng dẫn chi tiết từng bước:** [`docs/user_guide.md`](docs/user_guide.md)

```bash
# 1. Clone & configure
git clone <repo>
cd "GameGuard Data Platform"
cp .env.example .env

# 2. Boot the entire platform
bash scripts/bootstrap.sh    # tải Spark JAR + tạo bucket/topic + bật service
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
#   - Dashboard:      http://localhost:8501   ← Overview / Detection / Alerts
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
| **Hướng dẫn sử dụng (bắt đầu → demo → review → feedback)** | [`docs/user_guide.md`](docs/user_guide.md) |
| **Tổng quan dự án (bài toán → tool → test)** | [`docs/project_overview.md`](docs/project_overview.md) |
| Architecture & data-flow | [`docs/architecture.md`](docs/architecture.md) |
| Event taxonomy | [`docs/event_taxonomy.md`](docs/event_taxonomy.md) |
| Data dictionary (Silver / Gold) | [`docs/data_dictionary.md`](docs/data_dictionary.md) |
| API reference | [`docs/api.md`](docs/api.md) |
| Database / warehouse | [`docs/database.md`](docs/database.md) |
| Workflow & DAGs | [`docs/workflow.md`](docs/workflow.md) |
| Coding convention | [`docs/coding_convention.md`](docs/coding_convention.md) |
| Ops runbook | [`docs/runbook.md`](docs/runbook.md) |
| Benchmark methodology | [`docs/benchmark.md`](docs/benchmark.md) |
| **Benchmark results + detection evaluation** | [`docs/benchmark_results.md`](docs/benchmark_results.md) |
| **Detection quality report** | [`docs/detection_evaluation.md`](docs/detection_evaluation.md) |
| **Spec vẽ sơ đồ end-to-end (node/cạnh/màu/ngưỡng)** | [`docs/architecture_diagram_spec.md`](docs/architecture_diagram_spec.md) |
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