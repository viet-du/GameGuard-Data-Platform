# 🎨 SPEC VẼ SƠ ĐỒ END-TO-END — GameGuard Data Platform

> **Mục đích file này:** cung cấp *đầy đủ mọi chi tiết* cần để bạn **tự thiết kế
> và tự vẽ** lại sơ đồ kiến trúc end-to-end — không cần tham chiếu code.
>
> Mọi thông tin trong đây đều **đã được đối chiếu với code thật** (đường dẫn file
> được ghi kèm). Không có gì ở đây là suy đoán.
>
> **Ngày cập nhật:** 2026-12-06 · commit `9c6391f`

---

## 📋 MỤC LỤC

1. [Tóm tắt trong 60 giây](#1-tóm-tắt-trong-60-giây)
2. [Bố cục đề xuất (layout)](#2-bố-cục-đề-xuất-layout)
3. [Danh sách node đầy đủ (26 node)](#3-danh-sách-node-đầy-đủ-26-node)
4. [Danh sách cạnh (edge) đầy đủ](#4-danh-sách-cạnh-edge-đầy-đủ)
5. [Bảng màu chuẩn](#5-bảng-màu-chuẩn)
6. [Chi tiết từng tầng](#6-chi-tiết-từng-tầng)
7. [Cấu trúc dữ liệu bảng](#7-cấu-trúc-dữ-liệu-bảng)
8. [Mọi endpoint / cổng / URL](#8-mọi-endpoint--cổng--url)
9. [Vòng đời điều tra (state machine)](#9-vòng-đời-điều-tra-state-machine)
10. [Biến thể / phiên bản sơ đồ](#10-biến-thể--phiên-bản-sơ-đồ)
11. [Checklist trước khi chốt](#11-checklist-trước-khi-chốt)

---

## 1. Tóm tắt trong 60 giây

**GameGuard Data Platform** là nền tảng dữ liệu phát hiện gian lận trong game FPS
online, theo kiến trúc **event-driven + Medallion Data Lake**.

```
Game Client ─► FastAPI Collector ─► Kafka ─┬─► Spark Streaming ─► Detection ─► AlertService
                                             │                                      │
                                             └─► Bronze ─► Silver ─► Gold ─► Postgres/ClickHouse
                                                    ▲                                  │
                                                    └──── Feedback / Retrain ◄─────────┘
```

**Bốn nhánh chính chạy song song trên cùng nguồn event:**

| Nhánh | Mục đích | Độ trễ | Tần suất |
|-------|----------|--------|----------|
| **Realtime** | Phát hiện nhanh, cảnh báo kịp thời | Giây | Liên tục (streaming) |
| **Data Lake** | Lưu bằng chứng gốc, tính feature, tái chạy | Phút | Batch hằng ngày 02:00 UTC |
| **Warehouse / OLAP** | Phân tích, dashboard, điều tra | Giây | Liên tục |
| **Feedback loop** | Mô hình học lại từ nhãn người review | Batch | Hằng ngày (sau detect) |

> ⚠️ **Ranh giới quan trọng:** Hệ thống chỉ phát hiện bất thường và tạo case
> điều tra — **không** triển khai, phân phối hay hướng dẫn làm phần mềm gian
> lận. Toàn bộ telemetry là **synthetic**.

---

## 2. Bố cục đề xuất (layout)

### 2.1. Khung canvas

| Thuộc tính | Giá trị gợi ý |
|------------|--------------|
| Tỉ lệ | 16:9 hoặc 4:3 rộng |
| Kích thước | 1920×1080 (bản ngang) hoặc 1680×1180 (bản dọc có chú thích) |
| Lề | 40px mọi phía |
| Nền | Tối `#0f172a` (khuyến nghị) hoặc sáng `#f8fafc` |
| Font | `Helvetica` / `Arial` / `Inter` — tiêu đề 26px bold, node 16px semibold, mô tả 12.5px |
| Hướng đọc | **Trái → Phải** cho dòng chính; **Trên → Dưới** cho cột tầng dữ liệu |

### 2.2. Sơ đồ vị trí node

```
┌──────────────────────────────────────────────────────────────────────────────────┐
│  TIÊU ĐỀ + PHỤ ĐỀ (tiêu đề chính + 1 dòng mô tả tổng quan)                     │
├──────────────────────────────────────────────────────────────────────────────────┤
│                                                                                  │
│                    ┌───────────────┐                                               │
│                    │  GAME CLIENT  │  ← tầng 0: nguồn                            │
│                    └───────┬───────┘                                               │
│                            ▼                                                       │
│                    ┌───────────────┐                                               │
│                    │event_collector│  ← tầng 1: thu thập                         │
│                    └───────┬───────┘                                               │
│                            ▼                                                       │
│              ┌─────────────────────────┐                                           │
│              │        KAFKA           │  ← tầng 2: bus                           │
│              │  6 topic badges        │                                           │
│              └────┬──────────────┬─────┘                                           │
│         (stream)  │              │  (batch)                                       │
│       ┌───────────┘              └──────────┐                                    │
│       ▼                                     ▼                                    │
│  ┌─────────────┐              ┌──────────────────────┐                           │
│  │Spark Stream │              │    bronze_ingest     │  ← tầng 3                │
│  └──────┬──────┘              └──────────┬───────────┘                           │
│         ▼                                ▼                                       │
│  ┌─────────────┐              ┌──────────────────────┐                           │
│  │detection_eng│              │  silver_transform    │  ← tầng 4                │
│  │ (6 detectors)│             └──────────┬───────────┘                           │
│  └──────┬──────┘                         ▼                                       │
│         ▼                      ┌──────────────────────┐                           │
│  ┌─────────────┐              │    gold_model        │  ← tầng 5                │
│  │ RiskScorer  │              └──────────┬───────────┘                           │
│  └──────┬──────┘                         ▼                                       │
│         ▼                                ▼                                       │
│  ┌─────────────┐              ┌──────────────────────┐                           │
│  │AlertService │              │  POSTGRES WAREHOUSE │  ← tầng 6                │
│  └──────┬──────┘              └──────────┬───────────┘                           │
│         ▼                                ▼                                       │
│  ┌─────────────┐              ┌──────────────────────┐                           │
│  │case_mgmt    │              │   CLICKHOUSE OLAP    │                           │
│  └──────┬──────┘              └──────────┬───────────┘                           │
│         ▼                                ▼                                       │
│  ┌─────────────┐              ┌──────────────────────┐                           │
│  │Feedback/    │              │ Prometheus/Grafana   │  ← tầng 7                │
│  │ Retrain     │              │ Streamlit Dashboard  │                           │
│  └─────────────┘              │      Airflow         │                           │
│         │                     └──────────────────────┘                           │
│         └──────── (vòng lặp về RiskScorer)                                       │
├──────────────────────────────────────────────────────────────────────────────────┤
│  CHÚ THÍCH: legend màu + giới hạn + ghi chú                                    │
└──────────────────────────────────────────────────────────────────────────────────┘
```

### 2.3. Gợi ý bố cục thay thế (2D matrix)

Nếu muốn "tách bạch" các mảng chức năng, dùng **bố cục lưới 4 cột × 5 hàng**:

| Cột \ Hàng | Hàng 1: Thu thập | Hàng 2: Lưu trữ | Hàng 3: Xử lý | Hàng 4: Phục vụ | Hàng 5: Vòng lặp |
|---|---|---|---|---|---|
| **Cột 1** (Nguồn & bus) | Game Client, event_collector, Kafka | — | — | — | — |
| **Cột 2** (Xử lý dữ liệu) | synthetic_generator | bronze_ingest, silver_transform, gold_model | Spark Streaming, detection_engine | — | — |
| **Cột 3** (Phát hiện) | — | — | RiskScorer, AlertService | case_management | FeedbackService, retrain_model |
| **Cột 4** (Truy vấn & vận hành) | — | — | — | Postgres, ClickHouse, Grafana, Prometheus, Streamlit, Airflow | — |

---

## 3. Danh sách node đầy đủ (26 node)

Mỗi node ghi rõ: **nội dung hiển thị trên sơ đồ** + **file nguồn** để bạn tra lại.

---

### NỘI DUNG NODE

#### 🟦 TẦNG 0 — NGUỒN (1 node)

**N1. GAME CLIENT / GAME SERVER**
```
Tiêu đề : GAME CLIENT / GAME SERVER
Phụ đề  : Synthetic gameplay telemetry · 5 event domains
Màu     : xanh dương #38bdf8
```
- Phát sinh: `session`, `match`, `combat`, `movement`, `economy`, `system`, `report`
- **Không vẽ arrow trực tiếp từ Game Client** nếu muốn nhấn mạnh đây là hệ
  thống dữ liệu chứ không phải game engine.

#### 🟦 TẦNG 1 — THU THẬP (2 node)

**N2. event_collector (FastAPI)**
```
Tiêu đề : event_collector (FastAPI)
Phụ đề  : JSON Schema validation · v1/v2 routing
           quarantine invalid · Prometheus metrics
Màu     : cyan #22d3ee
Port    : 8000
```
- Endpoint: `POST /api/v1/events`, `POST /api/v1/events/batch`
- Chi tiết thêm (chọn): `acks=all, linger_ms=10, batch_size=16384`
- 📄 `services/event_collector/app/api/routes.py`

**N3. synthetic_generator**
```
Tiêu đề : synthetic_generator
Phụ đề  : Scale tiers 1M / 10M / 100M · 5 archetypes
           DQ fault injection · ground-truth labels
Màu     : cyan #22d3ee (đậm hơn)
```
- 5 archetypes: `normal`, `high_skill`, `casual`, `dormant`, `anomalous`
- Ground truth labels dùng để đánh giá precision/recall
- 📄 `services/synthetic_generator/generator/archetypes.py`

---

### 🟦 TẦNG 2 — BUS (1 node, 6 badge)

**N4. Apache Kafka**
```
Tiêu đề : Apache Kafka
Phụ đề  : Buffer bù · partition theo match_id · consumer group
Màu     : cyan #22d3ee
```

**6 topic badges** (đặt trong node hoặc cạnh node):

| Badge | Partition | Vai trò |
|-------|-----------|---------|
| `game.events.raw` | 12 | System of record — mọi event đều ghi vào đây |
| `game.events.combat` | 12 | Event combat (kill/shot/damage) |
| `game.events.session` | 6 | Event session (start/end) |
| `game.events.system` | 3 | Event hệ thống (latency/error) |
| `game.events.report` | 3 | Report của người chơi về nhau |
| `game.alerts` | 6 | **Cảnh báo do AlertService phát ra** |

📄 `docker-compose.yml` (lines 110–115), `services/event_collector/app/api/routes.py` (`TOPIC_MAP`)

---

### 🟦 TẦNG 3 — XỬ LÝ SONG SONG (2 node)

**N5. Spark Structured Streaming** *(nhánh realtime)*
```
Tiêu đề : Spark Structured Streaming
Phụ đề  : readStream · watermark · foreachBatch
           near-real-time detection
Màu     : cam #f59e0b
```
- Đọc `game.events.raw` + `game.events.combat`
- Có checkpoint trên MinIO: `_checkpoints/bronze_streaming/`
- 📄 `services/bronze_ingest/`

**N6. bronze_ingest (Spark Structured Streaming)**
```
Tiêu đề : bronze_ingest (Spark Structured Streaming)
Phụ đề  : Kafka → MinIO/S3 Parquet · append-only
           partition: ingestion_date / ingestion_hour
Màu     : tím #a78bfa
```
- Bucket: `s3://gameguard-bronze/`
- Prefix: `game_events/ingestion_date=YYYY-MM-DD/ingestion_hour=HH/`
- **Bất biến (immutable)** — đây là bằng chứng gốc

---

### 🟦 TẦNG 4 — BIẾN ĐỔI & PHÁT HIỆN (4 node)

**N7. silver_transform (Spark Batch)**
```
Tiêu đề : silver_transform (Spark Batch)
Phụ đề  : validate · dedup by event_id · normalize
           drop raw_json + fault padding
Màu     : tím #a78bfa
```
- Bucket: `s3://gameguard-silver/`
- Loại bỏ: `raw_json`, cột padding của DQ fault

**N8. gold_model (Spark Batch → PostgreSQL)**
```
Tiêu đề : gold_model (Spark Batch → PostgreSQL)
Phụ đề  : match / daily / rolling features · dim tables
           idempotent write (overwrite theo ngày)
Màu     : xanh lá #34d399
```

**N9. detection_engine — Streaming**
```
Tiêu đề : detection_engine — Streaming
Phụ đề  : rules · statistical · peer-group baseline
           advanced (MAD/percentile) · IsolationForest
Màu     : hồng #fb7185
```

**6 domain rules** (vẽ thành sub-box hoặc ghi chú):

| Rule | Điều kiện trigger | Confidence | Weight | Severity |
|------|-------------------|-----------|--------|----------|
| `impossible_accuracy` | `accuracy ≥ 0.65` **VÀ** `headshot_rate ≥ 0.55` | 0.90 | 0.30 | CRITICAL nếu acc>0.75 & hs>0.65, ngược lại HIGH |
| `unusual_kd_spike` | `kd_ratio ≥ historical_kd × 3.0` | 0.80 | 0.25 | HIGH nếu kd>5, ngược lại MEDIUM |
| `perfect_tracking` | `accuracy ≥ 0.98` **VÀ** `shots_fired ≥ 5` **VÀ** `distance ≥ 100` | 0.95 | 0.35 | CRITICAL nếu acc=1.0, ngược lại HIGH |
| `impossible_reaction_time` | `avg_reaction_ms < 100` (giới hạn người ~150ms) | 0.90 | 0.30 | CRITICAL nếu <120ms, ngược lại HIGH |
| `mechanical_movement` | `movement_std < player_avg_std × 0.2` | 0.70 | 0.15 | MEDIUM |
| `session_intensity_anomaly` | `matches_per_hour ≥ player_avg × 3` | 0.60 | 0.10 | LOW nếu <6/h, ngược lại MEDIUM |

> 💡 Trên sơ đồ, ghi cạnh mỗi rule **điều kiện trigger** — đó là thứ khiến sơ đồ
> trông "thật" chứ không phải sơ đồ chung chung. Ví dụ: `acc≥0.65 & hs≥0.55`.

**Advanced multi-signal** (aimbot/wallhack/smurf):

| Signal | Điều kiện | Score | Severity |
|--------|-----------|-------|----------|
| `kd_purity_critical` | kills/(kills+deaths) ≥ 0.90, kills ≥ 5 | 0.40 | CRITICAL |
| `kd_purity_high` | purity ≥ 0.70, kills ≥ 3 | 0.20 | HIGH |
| `headshot_purity_aimbot` | headshot_kills/kills ≥ 0.80, kills ≥ 5 | 0.35 | CRITICAL |
| `long_range_aimbot` | avg_distance > 80m, kills ≥ 3, headshot_rate > 0.7 | 0.30 | CRITICAL |
| `volume_farming` | combat_events ≥ 50, kills ≥ 30 | 0.20 | HIGH |
| `solo_dominator` / `outlier_killer` | xếp hạng so với peer | 0.0 | — |

**Statistical detectors**: z-score (threshold 3.0), IQR, percentile (99.0),
rolling distribution — tất cả so với **peer-group baseline** (skill tier, game
mode, region, platform, game version).

**ML**: IsolationForest (scikit-learn) — `decision_function` → `ml_signal`.

📄 `services/detection_engine/detectors/{rules,advanced,statistical,baselines,ml}.py`

---

### 🟦 TẦNG 5 — ĐỊNH HẠNG & CẢNH BÁO (2 node)

**N10. RiskScorer**
```
Tiêu đề : RiskScorer
Phụ đề  : risk_score 0–1 có giải thích · top_signals
           xếp hàng hàng đợi điều tra (không phải phán quyết)
Màu     : hồng #fb7185
```

**Công thức composite (viết thành công thức trên sơ đồ — rất ấn tượng):**

```
risk_score = 0.25·statistical
           + 0.20·rule
           + 0.20·behavioral
           + 0.20·persistence
           + 0.15·contextual
           + 0.15·ml
           (clamp về [0, 1])
```

**Ngưỡng:**
| Threshold | Giá trị | Ý nghĩa |
|-----------|---------|---------|
| `review_queue_threshold` | 0.60 | Vào hàng đợi điều tra (mặc định) |
| `high_risk_threshold` | 0.85 | Rủi ro cao |

**Risk level:** `NORMAL` (< 0.60) · `REVIEW` (0.60–0.85) · `HIGH_RISK` (≥ 0.85)

> 💡 **Gợi ý vẽ:** vẽ RiskScorer như một **bộ lọc** (funnel) — nhiều tín hiệu
> đổ vào, một `risk_score` ra. Nhấn mạnh đây là **xếp hạng ưu tiên**, không phải
> phán quyết — hãy ghi rõ trên sơ đồ.

**N11. AlertService**
```
Tiêu đề : AlertService
Phụ đề  : publish → Kafka game.alerts · risk level + top_signals
Màu     : hồng tím #f472b6
```
📄 `services/detection_engine/alerting/alert_service.py`

---

### 🟦 TẦNG 6 — LƯU TRỮ & ĐIỀU TRA (3 node)

**N12. MinIO (S3-compatible)**
```
Tiêu đề : MinIO — Medallion Data Lake
Phụ đề  : gameguard-bronze (append-only) · gameguard-silver (validated)
Màu     : tím #a78bfa
Ports   : 9000 (API) · 9001 (console)
```

**N13. PostgreSQL — Gold Warehouse**
```
Tiêu đề : PostgreSQL — Gold Warehouse
Phụ đề  : fact_match_player · fact_player_daily
           fact_player_rolling · fact_anomaly · fact_case · fact_alert
           dim_player · dim_match · dim_server · dim_game_version
Màu     : xanh lá #34d399
Port    : 5432
```

**N14. case_management (FastAPI + PostgreSQL)**
```
Tiêu đề : case_management (FastAPI + PostgreSQL)
Phụ đề  : evidence package tái lập được
           vòng đời: DETECTED → TRIAGED → CONFIRMED/FALSE_POSITIVE
Màu     : hồng tím #f472b6
Port    : 8001
```

---

### 🟦 TẦNG 7 — TRUY VẤN & VẬN HÀNH (5 node)

**N15. ClickHouse — Real-time OLAP**
```
Tiêu đề : ClickHouse — Real-time OLAP
Phụ đề  : olap_combat_events · olap_player_sessions · olap_anomalies
           olap_cases · olap_detection_signals · olap_pipeline_metrics
           olap_data_quality · olap_hourly_stats
Màu     : xanh lá #34d399
Port    : 8123 (HTTP — port host duy nhất)
Database: gameguard_olap
```

**N16. Prometheus**
```
Tiêu đề : Prometheus
Phụ đề  : Kafka lag · Spark runtime · Airflow task
           query latency · storage growth
Màu     : vàng #facc15
Port    : 9090
```

**N17. Grafana**
```
Tiêu đề : Grafana
Phụ đề  : dashboard vận hành · trực quan hoá metric
Màu     : vàng #facc15
Port    : 3000
```

**N18. Streamlit Dashboard**
```
Tiêu đề : Streamlit Dashboard
Phụ đề  : 📊 Overview · 🚨 Detection · 🚦 Alerts
Màu     : vàng #facc15
Port    : 8501
```
- Trang: **Overview** (tổng quan) · **Detection** (chi tiết tín hiệu) · **Alerts** (danh sách cảnh báo + feedback)

**N19. Apache Airflow**
```
Tiêu đề : Apache Airflow
Phụ đề  : daily_gameguard_pipeline — 9 task
           hourly_streaming_health
Màu     : vàng #facc15
Port    : 8080
```

**N20. Redis**
```
Tiêu đề : Redis
Phụ đề  : cache dashboard · counter event/giây · hàng đợi nhẹ
Màu     : vàng #facc15
Port    : 6379
```

**N21. Schema Registry**
```
Tiêu đề : Schema Registry
Phụ đề  : đăng ký & kiểm tra schema theo version
           backward / forward compatibility
Màu     : vàng #facc15
Port    : internal 8081 (không publish ra host)
```

---

### 🟦 TẦNG 8 — VÒNG LẶP FEEDBACK (2 node)

**N22. FeedbackService**
```
Tiêu đề : FeedbackService
Phụ đề  : ml_feedback: positive / negative
           từ quyết định của reviewer
Màu     : hồng tím #f472b6
```
- Bảng đích: `ml_feedback` (PostgreSQL)
- Nhãn: `positive` (CONFIRMED_ABNORMAL) · `negative` (FALSE_POSITIVE)

**N23. retrain_model.py**
```
Tiêu đề : retrain_model.py
Phụ đề  : IsolationForest học lại từ nhãn reviewer
           chạy trong DAG (refresh_ml_model)
Màu     : hồng tím #f472b6
```

---

### 🟦 TẦNG 9 — HẠ TẦNG DÙNG CHUNG (2 node)

**N24. Docker / Compose**
```
Tiêu đề : Docker / Compose
Phụ đề  : 23 service · entrypoint thống nhất /opt/spark/bin/spark-submit
Màu     : xám #64748b
```
*(thường KHÔNG vẽ lên sơ đồ kiến trúc — để ở slide/hạ tầng)*

**N25. observability_service**
```
Tiêu đề : observability_service
Phụ đề  : health check tổng hợp · metrics
Màu     : vàng #facc15
Port    : 8002
```

**N26. Spark Cluster (spark-master / spark-worker)**
```
Tiêu đề : Spark Cluster
Phụ đề  : spark-master (7077) + spark-worker (8081)
           entrypoint thống nhất /opt/spark/bin/spark-submit
Màu     : xám #64748b
```
*(chỉ vẽ nếu sơ đồ đi tới tầng hạ tầng — thường bỏ qua)*

---

## 4. Danh sách cạnh (edge) đầy đủ

### 4.1. Luồng chính (solid, đậm)

| # | Từ | Đến | Nhãn | Ghi chú |
|---|----|-----|------|---------|
| E1 | GAME CLIENT | event_collector | `telemetry` | |
| E2 | event_collector | Kafka | `publish (batch flush)` | **Ghi rõ "1 flush/batch"** — đây là tối ưu hiệu năng |
| E3 | Kafka `game.events.raw` | bronze_ingest | `batch` | |
| E4 | Kafka `game.events.combat` | bronze_ingest | `batch` | |
| E5 | bronze_ingest | silver_transform | | |
| E6 | silver_transform | gold_model | | |
| E7 | gold_model | PostgreSQL | | |
| E8 | PostgreSQL | ClickHouse | `ETL / CDC` | |
| E9 | Kafka `game.events.combat` | Spark Streaming | `stream` | |
| E10 | Spark Streaming | detection_engine | | |
| E11 | detection_engine | RiskScorer | `6 detectors` | |
| E12 | RiskScorer | AlertService | `risk_score` | |
| E13 | AlertService | Kafka `game.alerts` | `publish` | **Vòng lặp về Kafka** |
| E14 | Kafka `game.alerts` | case_management | `consume` | |
| E15 | case_management | FeedbackService | `reviewer decision` | |
| E16 | FeedbackService | PostgreSQL `ml_feedback` | `INSERT` | |
| E17 | PostgreSQL `ml_feedback` | retrain_model | `read labels` | |
| E18 | retrain_model | detection_engine | `new model` | **Vòng lặp khép kín** |

### 4.2. Luồng phụ (dashed, mảnh)

| # | Từ | Đến | Nhãn | Ghi chú |
|---|----|-----|------|---------|
| E19 | PostgreSQL | ClickHouse | `daily sync` | |
| E20 | PostgreSQL | Streamlit Dashboard | `query` | |
| E21 | ClickHouse | Grafana | `query` | |
| E22 | Prometheus | Grafana | `scrape` | **Chiều ngược: Grafana scrape Prometheus** |
| E23 | Kafka | Prometheus | `lag metric` | |
| E24 | Airflow | Spark jobs | `orchestrate` | |
| E25 | Airflow | detection_engine | `refresh_ml_model` | |
| E26 | event_collector | Prometheus | `metrics` | |
| E27 | Kafka | Spark Streaming | `late event / watermark` | |
| E28 | synthetic_generator | Kafka | `produce` | |
| E29 | Redis | Streamlit Dashboard | `cache` | |

### 4.3. Mũi tên đặc biệt cần vẽ rõ

**⟲ Vòng lặp feedback (quan trọng nhất — nên vẽ nổi bật):**
```
case_management ──review decision──► FeedbackService ──► ml_feedback
                                                        │
                                                        ▼
                                              retrain_model.py
                                                        │
                                                        ▼
                                              detection_engine (IsolationForest mới)
```
Vẽ bằng **màu khác** (hồng tím #f472b6) và **đường cong** đi vòng xuống dưới
rồi ngược lên — đây là điểm khác biệt nhất của hệ thống so với pipeline cảnh báo
thông thường.

**⟲ Vòng lặp Alert:**
```
AlertService ──► Kafka game.alerts ──► case_management
```
Kafka nằm ở giữa → cạnh E13 rồi E14 tạo thành vòng khép kín.

---

## 5. Bảng màu chuẩn

### 5.1. Palette tối (khuyến nghị — hợp với Grafana/dashboard)

| Màu | Hex | Dùng cho |
|-----|-----|----------|
| Nền | `#0f172a` | Canvas |
| Panel | `#1e293b` | Nền node |
| Viền | `#334155` | Viền mảnh, đường kẻ |
| Chữ chính | `#e2e8f0` | Tiêu đề node |
| Chữ phụ | `#94a3b8` | Mô tả |
| Nguồn | `#38bdf8` | Game Client |
| Thu thập | `#22d3ee` | Collector, Kafka |
| Streaming | `#f59e0b` | Spark Streaming |
| Data Lake | `#a78bfa` | Bronze, Silver, MinIO |
| Warehouse | `#34d399` | Gold, Postgres, ClickHouse |
| Phát hiện | `#fb7185` | detection_engine, RiskScorer |
| Cảnh báo | `#f472b6` | AlertService, case, feedback, retrain |
| Quan sát | `#facc15` | Grafana, Prometheus, Dashboard, Airflow |
| Edge | `#64748b` | Mũi tên thường |

### 5.2. Palette sáng (nếu in)

| Màu | Hex |
|-----|-----|
| Nền | `#f8fafc` |
| Panel | `#ffffff` |
| Viền | `#cbd5e1` |
| Chữ chính | `#0f172a` |
| Chữ phụ | `#475569` |
| Nguồn | `#0284c7` |
| Thu thập | `#0891b2` |
| Streaming | `#d97706` |
| Data Lake | `#7c3aed` |
| Warehouse | `#059669` |
| Phát hiện | `#e11d48` |
| Cảnh báo | `#db2777` |
| Quan sát | `#ca8a04` |

### 5.3. Quy tắc màu theo **tầng chức năng** (khuyến nghị dùng)

Màu nên theo **vai trò kiến trúc** chứ không theo công nghệ — để người xem
đọc được "nhánh nào là gì":

```
Nguồn + Bus        → xanh dương/cyan   (một màu, liên tục)
Lưu trữ            → tím               (một màu cho cả Bronze/Silver/Gold)
Phát hiện + Cảnh báo → hồng → hồng tím  (gradient theo độ nóng)
Truy vấn + Vận hành → xanh lá / vàng
Vòng lặp feedback   → hồng tím đậm, nét đứt
```

---

## 6. Chi tiết từng tầng

### Tầng 0–1: Nguồn & Thu thập

**Luồng:**
```
Game Client
  → POST /api/v1/events/batch  { "events": [ ... ] }
  → validate: event_id pattern ^evt_[a-zA-Z0-9_-]+$
              schema_version 1..10
              event_time không vượt quá 1h trong tương lai (HTTP 422)
  → event_type → topic (TOPIC_MAP)
  → ghi vào game.events.raw (luôn) + topic chuyên biệt (nếu khác)
  → batch publish: enqueue hết rồi flush 1 lần
```

**Bảng routing (`TOPIC_MAP`):**

| `event_type` | Topic đích |
|--------------|------------|
| `session` | `game.events.session` |
| `combat` | `game.events.combat` |
| `system` | `game.events.system` |
| `report` | `game.events.report` |
| `match` | `game.events.raw` |
| `movement` | `game.events.raw` |
| `economy` | `game.events.raw` |

---

### Tầng 2: Kafka

- **Partition key:** `match_id` (để giữ event cùng trận vào cùng partition → thứ tự)
- **Producer config:** `acks="all"`, `linger_ms=10`, `batch_size=16384`
- **Consumer group:** `ggConsumerGroup` (mặc định trong `shared/gameguard_common/config.py`)

---

### Tầng 3–5: Medallion Data Lake

| Tầng | Tính chất | Partition | Bảo đảm |
|------|-----------|-----------|---------|
| **Bronze** | Append-only, bất biến | `ingestion_date=…/ingestion_hour=…` | Không sửa, không xóa — bằng chứng gốc |
| **Silver** | Đã validate, dedup, normalize | theo ngày | `event_id` unique; bỏ `raw_json` + fault padding |
| **Gold** | Feature đã tổng hợp | theo ngày | Idempotent — chạy lại cho ra kết quả giống nhau |

**Gold sinh ra:**

| Bảng | Grain | Ghi chú |
|------|-------|---------|
| `fact_match_player` | 1 dòng / (match, player) | feature theo trận |
| `fact_player_daily` | 1 dòng / (player, ngày) | feature theo ngày |
| `fact_player_rolling` | 1 dòng / (player, ngày, cửa sổ) | rolling window |
| `dim_player` | 1 dòng / player | SCD nhẹ |
| `dim_match` | 1 dòng / match | |
| `dim_server` | 1 dòng / server | |
| `dim_game_version` | 1 dòng / version | |

---

### Tầng 6–7: Phát hiện

**Điểm cần nhấn mạnh khi vẽ:**

1. **RiskScorer là bộ lọc đa tín hiệu**, không phải classifier nhị phân.
2. **`risk_score` có giải thích** — luôn đi kèm `top_signals` (top 5 theo đóng góp).
3. **Không có quyết định tự động** — điểm chỉ định vào hàng đợi điều tra.
4. **IsolationForest là một tín hiệu trong 6**, không phải quyết định cuối.

**Công thức điểm chi tiết:**

```
stat_score = max( z_score / 0.25 )   cho tín hiệu có z_score > 0.75 (= weight×3)
                                 các tín hiệu khác → 0;  cắt ở 1.0
rule_score  = Σ(confidence_i × weight_i),  cắt ở 1.0
ml_score    = anomaly_score nếu is_anomalous, ngược lại min(anomaly_score, 0.25)
              (model nói "mọi thứ ổn" không được làm loãng điểm)

risk_score = 0.25·stat + 0.20·rule + 0.20·behavioral
           + 0.20·persistence + 0.15·contextual + 0.15·ml
```

> 💡 **Điểm hay khi vẽ:** ghi chú "stat tính theo **max** (tín hiệu mạnh nhất),
> rule tính theo **tổng** (nhiều rule cộng dồn)". Điều này giải thích tại sao
> một cheater bị nhiều rule cùng kích hoạt vẫn nằm trong ngưỡng, còn một
> tín hiệu thống kê mạnh đơn lẻ cũng đủ để lên điểm.

---

### Tầng 8: Airflow DAG — `daily_gameguard_pipeline`

**Lịch chạy:** `0 2 * * *` (02:00 UTC hằng ngày) · `max_active_runs=1` · `retries=2` · `retry_delay=10 phút` · `catchup=True`

**9 task theo thứ tự (chuỗi tuyến tính):**

```
ingest_manifest
      ↓
validate_bronze
      ↓
bronze_to_silver
      ↓
silver_quality_checks
      ↓
build_gold_tables
      ↓
refresh_detection_training_set
      ↓
refresh_ml_model
      ↓
generate_daily_metrics
      ↓
publish_report
```

| # | Task | Loại | Làm gì |
|---|------|------|--------|
| 1 | `ingest_manifest` | BashOperator | Liệt kê object Bronze của ngày `{{ ds }}` → `/tmp/manifest_<ds>.json` |
| 2 | `validate_bronze` | BashOperator | Chạy DQ check trên Bronze |
| 3 | `bronze_to_silver` | BashOperator | `run_silver_transform.sh {{ ds }}` |
| 4 | `silver_quality_checks` | PythonOperator | Kiểm tra chất lượng Silver |
| 5 | `build_gold_tables` | BashOperator | `run_gold_transform.sh {{ ds }}` → 3 fact + 4 dim |
| 6 | `refresh_detection_training_set` | BashOperator | `run_detection_batch.sh {{ ds }}` |
| 7 | `refresh_ml_model` | BashOperator | `run_ml_retrain.sh` — đọc `fact_case` → `ml_feedback` → train lại IsolationForest |
| 8 | `generate_daily_metrics` | PythonOperator | Sinh metric theo ngày |
| 9 | `publish_report` | BashOperator | Xuất báo cáo ngày |

> 💡 **Gợi ý vẽ:** Vẽ DAG như một **dải 9 ô nhỏ nằm ngang** ở đáy sơ đồ, mỗi ô là
> 1 task, nối bằng mũi tên. Đánh dấu task 7 bằng màu hồng tím vì nó nối với vòng
> lặp feedback.

**DAG thứ 2: `hourly_streaming_health`** — chạy **mỗi giờ** (`0 * * * *`), 3 task:

```
check_kafka_lag  →  check_spark_streaming  →  check_data_quality
```
- Đây là DAG **giám sát** — phát hiện streaming bị nghẽn/không chạy.
- 💡 Gợi ý vẽ: vẽ như 3 ô nhỏ **dưới** dải 9 task, nối bằng đường nét đứt mảnh
  (phân biệt với DAG chính), hoặc gộp thành 1 node "health check mỗi giờ".

---

## 7. Cấu trúc dữ liệu bảng

### 7.1. PostgreSQL (`gameguard_gold`)

| Bảng | Mô tả | Khóa chính |
|------|-------|-------------|
| `dim_player` | Hồ sơ người chơi | `player_id` |
| `dim_match` | Thông tin trận đấu | `match_id` |
| `dim_server` | Server | `server_id` |
| `dim_game_version` | Phiên bản game | `game_version` |
| `fact_match_player` | Feature theo (match, player) | (`match_id`, `player_id`) |
| `fact_player_daily` | Feature theo ngày | (`player_id`, `date`) |
| `fact_player_rolling` | Feature rolling window | (`player_id`, `date`, `window`) |
| `fact_anomaly` | Bản ghi bất thường | `anomaly_id` |
| `fact_case` | Case điều tra | `case_id` |
| `fact_alert` | Cảnh báo đã phát | `alert_id` |
| `ml_feedback` | Nhãn từ reviewer | `feedback_id` |
| `dq_audit` | Lịch sử kiểm tra chất lượng | `audit_id` |
| `pipeline_run` | Lịch sử chạy pipeline | `run_id` |

### 7.2. Bảng quan trọng — chi tiết cột (để vẽ)

#### `fact_case` — case điều tra

| Cột | Kiểu | Ý nghĩa |
|-----|------|---------|
| `case_id` | VARCHAR(128) PK | |
| `player_id` / `match_id` | VARCHAR(64) | FK → `dim_player` |
| `risk_score` | NUMERIC(6,4) | 0–1 |
| `risk_level` | VARCHAR(16) | `NORMAL` · `REVIEW` · `HIGH_RISK` |
| `detector_version` / `feature_version` | VARCHAR(32) | Bắt buộc — để audit |
| `top_signals` | JSONB | Top 5 tín hiệu + đóng góp |
| `historical_context` | JSONB | Lịch sử bất thường của player |
| `related_reports` | JSONB | Report của người chơi khác |
| `evidence_package` | JSONB | Gói bằng chứng tái lập được |
| `review_status` | VARCHAR(32) | 6 trạng thái (xem mục 9) |
| `reviewer_id` / `reviewer_label` / `reviewed_at` / `review_notes` | | Dấu vết người review |

#### `fact_alert` — mỗi cảnh báo đã phát

| Cột | Ý nghĩa |
|-----|---------|
| `alert_id` PK | |
| `case_id` | FK → `fact_case` — truy vết alert → case → kết quả |
| `alert_type` | Loại cảnh báo |
| `severity` | LOW / MEDIUM / HIGH / CRITICAL |
| `risk_score` | |
| `model_name` / `model_version` | Model nào đã sinh cảnh báo |
| `anomaly_score` | Điểm anomaly của IsolationForest |

#### `ml_feedback` — nhãn để huấn luyện lại

| Cột | Ý nghĩa |
|-----|---------|
| `feedback_id` PK | |
| `player_id` / `match_id` | |
| `label` | `positive` (CONFIRMED_ABNORMAL) · `negative` (FALSE_POSITIVE) |
| `review_status` | Trạng thái review tại thời điểm ghi |
| `reviewer_id` | |
| `feature_snapshot` | JSONB — **snapshot feature** để train reproducible |

> 💡 `feature_snapshot` là chi tiết đẹp: lưu **snapshot** feature tại thời điểm
> review → khi train lại sau này vẫn reproduce được đúng mẫu đã được duyệt.

#### `dq_audit` — 6 tiêu chí chất lượng dữ liệu

| Cột | Ý nghĩa |
|-----|---------|
| `table_name` / `partition_date` | Bảng + ngày |
| `completeness` | Tính đầy đủ |
| `uniqueness` | Tính duy nhất (khớp trùng lặp) |
| `validity` | Tính hợp lệ (giá trị trong miền) |
| `consistency` | Tính nhất quán giữa các trường |
| `freshness` | Tính tươi mới (dữ liệu có đủ mới không) |
| `referential_integrity` | Tính toàn vẹn tham chiếu (FK) |
| `dq_score` | Điểm tổng hợp (0–1) |
| `passed` | BOOLEAN — đạt/không đạt |
| `issues_detected` | JSONB — chi tiết lỗi |

> 💡 **Gợi ý vẽ rất tốt:** vẽ 6 tiêu chí DQ thành **hexagon / radar nhỏ** cạnh
> node `silver_transform` hoặc thành một dải 6 chip màu. Đây là chi tiết
> "data engineering" đậm chất, phân biệt dự án này với các dự án chỉ làm
> "AI detect cheat".

### 7.3. ClickHouse (`gameguard_olap`)
Tất cả là **MergeTree**, database `gameguard_olap`:

| Bảng | Mô tả |
|------|-------|
| `olap_combat_events` | Phân tích combat realtime |
| `olap_player_sessions` | Phiên người chơi |
| `olap_anomalies` | Bản ghi bất thường |
| `olap_cases` | Case điều tra |
| `olap_detection_signals` | Tín hiệu phát hiện |
| `olap_pipeline_metrics` | Metric pipeline |
| `olap_data_quality` | Metric chất lượng dữ liệu |
| `olap_hourly_stats` | Thống kê theo giờ |

### 7.4. MinIO (S3-compatible)

| Bucket | Nội dung |
|--------|----------|
| `gameguard-bronze` | Raw Parquet, append-only, partition theo ngày/giờ + `_checkpoints/` |
| `gameguard-silver` | Parquet đã validate |
| `gameguard-gold` | Parquet feature tổng hợp |

---

## 8. Mọi endpoint / cổng / URL

### 8.1. Service ports

| Service | Host port | Ghi chú |
|---------|-----------|---------|
| event_collector | **8000** | FastAPI |
| case_management | **8001** | FastAPI |
| observability_service | **8002** | FastAPI |
| dashboard (Streamlit) | **8501** | |
| grafana | **3000** | admin/admin |
| prometheus | **9090** | |
| airflow-webserver | **8080** | admin/admin123 |
| kafka | **9092** | + 9101 (JMX) |
| minio (API) | **9000** | minioadmin/minioadmin |
| minio (console) | **9001** | |
| postgres | **5432** | gameguard/gameguard123 |
| clickhouse (HTTP) | **8123** | native chỉ nội bộ container |
| redis | **6379** | |
| schema-registry | *(không publish host)* | internal 8081 |
| spark-master / spark-worker | *(không publish host)* | internal 7077 / 8081 |

> ⚠️ **Lưu ý khi vẽ:** `clickhouse` chỉ publish `8123` (HTTP), **không** có
> `9000` native trên host — và `9000` đã bị `minio` chiếm. Nếu bạn vẽ port
> ClickHouse native 9000 thì sẽ sai. Cũng lưu ý `minio:9000` (API) và
> `clickhouse:9000` (native) là hai cổng **khác nhau ở hai container khác nhau**.

### 8.2. REST API quan trọng

**event_collector (:8000)**
```
GET  /health
GET  /stats                              ← thống kê collector
POST /api/v1/events          { event }            → 202
POST /api/v1/events/batch    { "events": [ ... ] } → 202
GET  /metrics                (Prometheus)
```

**case_management (:8001)**
```
GET   /health
POST  /api/v1/cases          → 201   (tạo case thủ công)
GET   /api/v1/cases          ← danh sách case (lọc/pagination)
GET   /api/v1/cases/{case_id}
PATCH /api/v1/cases/{case_id}          ← cập nhật trạng thái review
```

**observability_service (:8002)**
```
GET  /health
GET  /api/v1/health/pipeline            ← sức khỏe từng thành phần
GET  /api/v1/metrics/dq                 ← metric chất lượng dữ liệu
GET  /api/v1/metrics/cases              ← metric case
```

### 8.3. Metric Prometheus (`event_collector`)

```
gameguard_events_received_total{event_type, schema_version}
gameguard_events_published_total{topic, event_type}
gameguard_events_rejected_total{reason}
gameguard_ingestion_latency_seconds          (event_time → publish)
    buckets: 0.01 0.05 0.1 0.25 0.5 1.0 2.5 5.0 10.0
```

📄 `services/event_collector/app/core/metrics.py`

> 💡 Gợi ý vẽ: đặt 3 metric này cạnh node `event_collector` dưới dạng badge nhỏ —
> nó cho thấy collector **quan sát được chính nó** (self-observability), là điểm
> cộng cho portfolio.

### 8.4. Makefile targets liên quan

```bash
make up / down / logs / ps / build / restart / clean
make gen-1m / gen-10m / gen-100m / gen-live
make ingest / bronze / silver / gold / detect
make test / lint
make benchmark          # đo throughput, latency, storage
make eval-detection    # đo precision / recall / FPR
make diagram           # vẽ lại sơ đồ này
make alerts / ml-retrain / feedback
```

---

## 9. Vòng đời điều tra (state machine)

Vẽ thành **vòng tròn / timeline ngang** — đây là nội dung cốt lõi của R7 & R8.

```
   ┌──────────┐
   │ DETECTED │  ← AlertService tạo case từ game.alerts
   └────┬─────┘
        │
        ▼
   ┌──────────┐
   │ TRIAGED  │  ← reviewer mở case, xem evidence package
   └────┬─────┘
        │
   ┌────┴──────────────┬───────────────────┐
   ▼                   ▼                   ▼
┌──────────────────┐ ┌──────────────┐ ┌──────────────┐
│CONFIRMED_ABNORMAL│ │FALSE_POSITIVE│ │  DISMISSED   │
│   (positive)     │ │  (negative)  │ │  (bỏ qua)    │
└────────┬─────────┘ └──────┬───────┘ └──────────────┘
         │                  │
         │                  ▼
         │          ┌───────────────┐
         │          │  ml_feedback  │
         │          │   (negative)  │
         │          └───────┬───────┘
         │                  │
         │                  ▼
         │          ┌───────────────────┐
         │          │ retrain_model.py  │
         │          │ IsolationForest   │
         │          └───────┬───────────┘
         │                  │
         │                  └──► detection_engine
         ▼
  case đóng
  (giữ lại để audit)

   Trạng thái phụ (đi vào từ TRIAGED khi cần chờ thêm):
   NEEDS_REVIEW  →  quay lại TRIAGED khi có thêm bằng chứng
```

**Điểm cần chú thích trên sơ đồ:**
- `fact_case.review_status` ∈ {`DETECTED`, `TRIAGED`, `NEEDS_REVIEW`,
  `CONFIRMED_ABNORMAL`, `FALSE_POSITIVE`, `DISMISSED`}
- `ml_feedback.label` ∈ {`positive`, `negative`}
- **Không có auto-ban.** Case đóng vẫn lưu để audit.
- `fact_case.risk_level` ∈ {`NORMAL`, `REVIEW`, `HIGH_RISK`}
- `RiskLevel` (mức severity của tín hiệu): `LOW` · `MEDIUM` · `HIGH` · `CRITICAL`

**Cấu trúc 1 case (vẽ thành icon "gói hồ sơ" cạnh node case_management):**

| Cột | Ý nghĩa | Vẽ gì |
|------|---------|--------|
| `risk_score` | Điểm rủi ro 0–1 | Con số |
| `risk_level` | NORMAL / REVIEW / HIGH_RISK | Badge màu |
| `top_signals` | Top 5 tín hiệu theo đóng góp | Danh sách chip |
| `historical_context` | Lịch sử bất thường của player | Icon lịch sử |
| `related_reports` | Report của người chơi khác về player này | Icon report |
| `evidence_package` | Gói bằng chứng tái lập được | Icon file |
| `detector_version` / `feature_version` | Version để audit | Tag nhỏ |
| `reviewer_id` / `reviewed_at` / `review_notes` | Dấu vết người review | Icon người |

> 💡 **Gợi ý vẽ:** node `case_management` nên có một icon nhỏ "folder" kèm nhãn
> *"evidence package tái lập được"* — đây là điểm khác biệt so với hệ thống cảnh
> báo chỉ gửi email/slack. Người review có thể **tái lập lại** hành vi từ dữ liệu
> thô, nên quyết định có căn cứ.

---

## 10. Biến thể / phiên bản sơ đồ

Tùy nơi trình bày, bạn có thể tách thành nhiều biến thể:

### 10.1. Bản tổng quan (1 slide, cho người không rành)

Bỏ chi tiết: chỉ giữ **9 node**:
```
Game Client → Collector → Kafka → ┬→ Spark Stream → Detection → Alert → Case
                                 └→ Bronze → Silver → Gold → Postgres → ClickHouse
                                              ↑
                                     Feedback/Retrain ┘
```

### 10.2. Bản kiến trúc đầy đủ (1 slide, cho kỹ thuật)

Dùng toàn bộ 26 node như trong tài liệu này.

### 10.3. Bản data-flow (focus luồng dữ liệu)

Tô đậm và ghi rõ payload ở mỗi cạnh:

| Cạnh | Payload |
|-------|---------|
| Client → Collector | JSON event v2 (`event_id`, `event_type`, `player_id`, `match_id`, `event_time`, `payload`) |
| Collector → Kafka | JSON + `ingestion_time` (thêm lúc nhận) |
| Kafka → Bronze | Byte array (JSON), partition theo `match_id` |
| Bronze → Silver | DataFrame đã chuẩn hoá |
| Silver → Gold | Feature vector |
| Gold → Postgres | Row theo fact/dim |
| Detection → Alert | `{player_id, match_id, risk_score, risk_level, top_signals}` |
| Alert → Kafka `game.alerts` | JSON alert |
| Kafka → Case | Alert record |

### 10.4. Bản state machine (focus vòng đời điều tra)

Chỉ giữ mục 9 — dùng khi trình bày về human-in-the-loop.

### 10.5. Bản "detection zoom-in" (focus 6 detector)

Phóng to phần `detection_engine`:
```
                    ┌── rules.py ──────────┐
                    │  6 domain rules      │
event features ────►├── statistical.py ─────┤──► signals ──► RiskScorer ──► risk_score
                    │  z-score / IQR / pct  │    (max 5 top)  (6 trọng số)
                    ├── baselines.py ───────┤
                    │  peer-group baseline │
                    ├── advanced.py ────────┤
                    │  multi-signal        │
                    └── ml.py ─────────────┘
                       IsolationForest
```

### 10.6. Bản "metrics trên sơ đồ" (dành cho portfolio)

Thêm badge số đo vào cạnh:
- `event_collector → Kafka`: **392 events/sec**
- `Kafka → bronze_ingest`: partition 12
- `RiskScorer`: **recall 1.00 / precision 0.87 @0.70**
- `PostgreSQL`: **13 MB** · `Bronze`: **32.3 MiB**

---

## 11. Checklist trước khi chốt

### 11.1. Nội dung

- [ ] Có đủ **6 Kafka topic** (gồm `game.alerts`)
- [ ] Thể hiện **3 tầng Medallion** (Bronze → Silver → Gold) với partition
- [ ] Thể hiện **6 domain rules** (không gộp thành "rules")
- [ ] Thể hiện **công thức risk_score** (6 trọng số) — điểm ấn tượng cao
- [ ] Thể hiện **vòng lặp feedback → retrain** bằng màu + đường cong riêng
- [ ] Thể hiện **state machine** DETECTED → TRIAGED → CONFIRMED/FALSE_POSITIVE
- [ ] Có **Airflow 9 task** (không gộp thành 1 ô "orchestration")
- [ ] Ghi rõ **ranh giới**: chỉ phát hiện, không triển khai cheat; dữ liệu synthetic

### 11.2. Kỹ thuật

- [ ] Không cắt chữ (text phải đọc được ở 100%)
- [ ] Mũi tên không đè lên nhau
- [ ] Khoảng cách giữa các node ≥ 20px
- [ ] Tỉ lệ khung hình cố định khi export
- [ ] Có 2 phiên bản: PNG (đọc trong README) + SVG (để sửa)
- [ ] Chữ ≥ 11px ở bản 1920px (để đọc khi nhúng vào slide)

### 11.3. Nội dung bắt buộc

- [ ] **Không** vẽ chi tiết triển khai cheat (giữ đúng ranh giới đạo đức)
- [ ] Ghi "synthetic data" ở đâu đó trên sơ đồ
- [ ] Số đo phải khớp `docs/benchmark_results.md`

---

## 📎 Phụ lục: File nguồn để tra cứu

| Cần tra | File |
|---------|------|
| Routing event → topic | `services/event_collector/app/api/routes.py` |
| Kafka client & config | `shared/gameguard_common/kafka.py` |
| Config & threshold | `shared/gameguard_common/config.py` |
| 6 domain rules | `services/detection_engine/detectors/rules.py` |
| Advanced signals | `services/detection_engine/detectors/advanced.py` |
| Statistical detectors | `services/detection_engine/detectors/statistical.py` |
| Peer baseline | `services/detection_engine/detectors/baselines.py` |
| IsolationForest | `services/detection_engine/detectors/ml.py` |
| Công thức risk score | `services/detection_engine/risk/scorer.py` |
| Alert publish | `services/detection_engine/alerting/alert_service.py` |
| Feedback loop | `services/detection_engine/alerting/feedback_service.py` |
| DAG 9 task | `services/orchestration/dags/daily_gameguard_pipeline.py` |
| Schema Postgres | `infra/postgres/init.sql` |
| Schema ClickHouse | `infra/clickhouse/init.sql` |
| Service & port | `docker-compose.yml` |
| Archetype synthetic | `services/synthetic_generator/generator/archetypes.py` |
| Số đo benchmark | `docs/benchmark_results.md` |
| Sơ đồ hiện tại (để đối chiếu) | `image-end-end/end-to-end(artrituech).png` · vector: `image-end-end/gameguard_end_to_end_flow.svg` |

---

> 💡 **Mẹo khi vẽ:** Bắt đầu bằng **8 ô lớn** (Game Client, Collector, Kafka,
> Lake, Detection, Alert, Case, Warehouse) và 5 cạnh chính. Xong mới thêm
> chi tiết. Đừng vẽ tất cả 26 node cùng lúc — sẽ thành rối.
>
> Nếu cần sơ đồ "đẹp cho portfolio", hãy ưu tiên **biến thể 10.6** (có số đo)
> + **biến thể 10.5** (zoom detection) dạng 2 slide.
