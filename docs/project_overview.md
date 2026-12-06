# GameGuard Data Platform — Giới thiệu Dự án

> Tài liệu này giải thích **bài toán** mà dự án giải quyết, **cách hệ thống hoạt động**,
> **vai trò của từng công cụ (tool)** được áp dụng vào bài toán nào, và **cách kiểm thử
> (test)** để chứng minh bài toán đã được giải quyết.

---

## 1. Bài toán (Problem Statement)

### 1.1 Bối cảnh

Một game multiplayer FPS sinh ra **hàng triệu event telemetry** mỗi ngày:

| Nhóm event | Mô tả | Ví dụ |
|---|---|---|
| `gameplay` | Di chuyển, hành động trong trận | `player_moved`, `player_aimed` |
| `combat` | Bắn, đánh, sát thương | `shot_fired`, `hit_registered` |
| `session` | Vòng đời phiên chơi | `session_started`, `session_ended` |
| `system` | Trạng thái server, phiên bản game | `server_heartbeat`, `version_published` |
| `report` | Người chơi/báo cáo hệ thống | `player_reported` |

### 1.2 Vấn đề cốt lõi

Ở quy mô này, **không thể** kiểm tra thủ công từng hành vi:

1. **Không phân biệt được "giỏi" với "gian lận"** — một player aim chuẩn xác
   95% hit rate có thể là kỹ năng cao, hoặc là aimbot. Phải so sánh với
   **peer group** (nhóm người chơi cùng trình độ, cùng bản đồ, cùng vũ khí).
2. **Tín hiệu gian lận rất yếu (low-signal)** — không có một quy tắc đơn lẻ nào
   đủ để kết luận. Phải tích lũy nhiều tín hiệu yếu qua thời gian.
3. **Quy mô dữ liệu vượt khả năng xử lý tuần tự** — cần xử lý song song,
   phân vùng theo thời gian để có thể tính lại (rebuild) theo ngày.
4. **Rủi ro "false positive" (báo động giả)** — một hệ thống báo động sai nhiều
   sẽ bị bỏ qua, mất niềm tin, thậm chí đánh cầu người chơi oan.
5. **Tính truy nguyên (auditability)** — mỗi kết luận phải truy được về bằng
   chứng cụ thể, có thể tái lập, để con người review.

### 1.3 Yêu cầu giải pháp

Hệ thống cần đáp ứng đồng thời:

| # | Yêu cầu | Bắt buộc? |
|---|---|---|
| R1 | Nhận event với độ trễ thấp, không mất event | ✅ |
| R2 | Giữ bằng chứng gốc bất biến (immutable) để điều tra | ✅ |
| R3 | Chất lượng dữ liệu được kiểm tra tự động, lỗi bị cô lập | ✅ |
| R4 | Tính feature ở nhiều độ mịn (match / daily / rolling) | ✅ |
| R5 | So sánh hành vi với baseline của peer group phù hợp | ✅ |
| R6 | Cho điểm rủi ro **có giải thích**, không phải quyết định đen hộp | ✅ |
| R7 | Tạo case điều tra để con người quyết định | ✅ |
| R8 | Hệ thống tự học từ feedback của người review | ⭐ Mở rộng |
| R9 | Chạy lại được một ngày dữ liệu bất cứ lúc nào (idempotent) | ✅ |

### 1.4 Ranh giới (Boundary)

> Nền tảng này **phát hiện bất thường hành vi và tạo case điều tra**.
> Nó **không** triển khai, phân phối hay hướng dẫn phần mềm gian lận.
> Toàn bộ telemetry là **dữ liệu tổng hợp (synthetic)**.
> Điểm rủi ro là **quyết định hỗ trợ (decision support)**, không phải phán quyết.

---

## 2. Kiến trúc tổng thể

```
┌──────────────────────────────────────────────────────────────────┐
│                    GAME CLIENT / GAME SERVER                      │
└─────────────────────────────┬────────────────────────────────────┘
                              │ telemetry
                              ▼
┌──────────────────────────────────────────────────────────────────┐
│  event_collector (FastAPI)  ── validate schema/contract         │
└─────────────────────────────┬────────────────────────────────────┘
                              ▼
┌──────────────────────────────────────────────────────────────────┐
│  KAFKA  game.events.raw / .combat / .session / .system / .report│
└──────┬───────────────────────────────┬───────────────────────────┘
       │ realtime                       │ batch
       ▼                               ▼
┌────────────────────┐    ┌──────────────────────────────────────┐
│ Spark Streaming    │    │ bronze_ingest → MinIO (S3 Parquet)   │
│ (detection)        │    │   partitioned: ingestion_date/hour   │
└─────────┬──────────┘    └──────────────┬───────────────────────┘
          │                              ▼
          │                   ┌──────────────────────────────────┐
          │                   │ silver_transform (Spark Batch)    │
          │                   │  validate · dedup · normalize    │
          │                   └──────────────┬───────────────────┘
          │                                  ▼
          │                   ┌──────────────────────────────────┐
          │                   │ gold_model (Spark → PostgreSQL)  │
          │                   │  fact_match_player / daily /     │
          │                   │  rolling  + dim_*                │
          │                   └──────────────┬───────────────────┘
          ▼                                  ▼
┌────────────────────────────────┐   ┌─────────────────────────────┐
│ detection_engine                │   │ ClickHouse (real-time OLAP)  │
│  rules · statistical ·          │   │  + Grafana dashboards        │
│  baselines · Isolation Forest   │   └─────────────────────────────┘
│         ▼ risk scorer           │
│  AlertService → Kafka game.alerts│
│         ▼                       │
│  case_management (FastAPI)      │
│  evidence · lifecycle · feedback│
└─────────────────────────────────┘

         ORCHESTRATION: Apache Airflow (daily_gameguard_pipeline)
```

---

## 3. Từng công cụ (tool) được áp dụng — dùng để làm nhiệm vụ gì

### 3.1 Apache Kafka — **hàng đợi sự kiện (event bus)**

| | |
|---|---|
| **Bài toán giải quyết** | R1 — Nhận event với độ trễ thấp, không mất event |
| **Cơ chế** | Topic phân theo loại event (`game.events.raw`, `.combat`, `.session`, `.system`, `.report`), partition theo `match_id` để giữ thứ tự trong 1 trận, consumer group cho phép scale ngang |
| **Tại sao chọn** | Tách producer (game server) khỏi consumer (Spark). Buffer bù giúp chịu được lúc downstream chậm hoặc restart mà không mất event. Đây là backbone của kiến trúc event-driven |
| **Cấu hình** | KRaft mode (không cần ZooKeeper) — xem `infra/kafka/topics.md` |

### 3.2 FastAPI (`event_collector`) — **cổng vào & hợp đồng dữ liệu**

| | |
|---|---|
| **Bài toán giải quyết** | R1, R3 — Validate contract trước khi dữ liệu đi vào hệ thống |
| **Cơ chế** | Validate theo JSON Schema (`schemas/*.json`), parse theo version (`v1`/`v2` tương thích ngược), số đo invalid/quarantine rồi publish Kafka |
| **Tại sao chọn** | Chặn rác ở biên hệ thống càng sớm càng rẻ. Downstream (Spark) không phải lo kiểm tra lại lần nữa → tiết kiệm tài nguyên. FastAPI cho async I/O + auto-generated OpenAPI docs |
| **Kết quả** | Event hỏng bị từ chối ở cửa, đồng thời tăng bộ đếm `invalid_event_rate` |

### 3.3 Apache Spark (Structured Streaming + Batch) — **xương sống xử lý**

| | |
|---|---|
| **Bài toán giải quyết** | R1, R2, R4, R9 — Xử lý khối lượng lớn, chia tải, tính lại được theo ngày |
| **Cơ chế — Streaming** | `readStream` từ Kafka → watermark theo event-time → `foreachBatch` ghi Bronze/Silver theo partition ngày/giờ. Chịu được event đến trễ (late events) |
| **Cơ chế — Batch** | Đọc Parquet phân vùng → transform → ghi idempotent (`overwrite` theo ngày) |
| **Tại sao chọn** | Một engine duy nhất xử lý cả hai chế độ → ít code hơn, cùng ngữ nghĩa dữ liệu. Hỗ trợ **partition pruning** (đọc đúng 1 ngày thay vì toàn bộ) và **structured APIs** giúp giảm lỗi |
| **Tối ưu đã áp dụng** | `--driver-memory 3g`, `spark.sql.files.maxConcurrentFiles=2`, `openCostInBytes=16MB`, `shuffle.partitions=8`, persist `MEMORY_AND_DISK` (chi tiết ở §6) |

### 3.4 MinIO (S3-compatible Object Storage) — **data lake Bronze/Silver**

| | |
|---|---|
| **Bài toán giải quyết** | R2, R9 — Lưu trữ bằng chứng gốc bất biến, giá rẻ, scale ngang |
| **Cơ chế** | Parquet phân vùng `ingestion_date=YYYY-MM-DD/ingestion_hour=HH`. Bronze append-only (bằng chứng gốc). Silver ghi đè theo partition khi rebuild |
| **Tại sao chọn** | Tương thích S3 của AWS → chuyển đổi sang Cloudflare R2 / S3 thật chỉ cần đổi endpoint. Rẻ hơn S3, chạy local. Parquet = columnar, nén, schema evolution-friendly |
| **Trade-off đã xử lý** | Hàng nghìn file Parquet nhỏ gây *file fragmentation* → giảm hiệu năng đọc. Đã viết `consolidate_bronze.py` gộp file |

### 3.5 PostgreSQL — **kho dữ liệu phân tích (Gold)**

| | |
|---|---|
| **Bài toán giải quyết** | R4 — Tính feature ở nhiều độ mịn, phục vụ BI và truy vấn transactional |
| **Cơ chế** | Bảng fact: `fact_match_player`, `fact_player_daily`, `fact_player_rolling`. Bảng dim: `dim_player`, `dim_weapon`, `dim_map`. Ràng buộc PK (`fact_match_player_pkey`) chống trùng dữ liệu |
| **Tại sao chọn** | Quan hệ chuẩn cho warehouse phân tích: join dễ, transaction ACID, index tốt. Đủ cho workload BI nặng về join |
| **Bài toán đã giải quyết** | *Duplicate key* khi chạy lại → chuyển sang ghi **idempotent** (truncate/overwrite theo ngày) thay vì append |

### 3.6 ClickHouse — **OLAP thời gian thực**

| | |
|---|---|
| **Bài toán giải quyết** | Truy vấn phân tích tổng hợp trên dữ liệu phát sinh liên tục, độ trễ mili-giây |
| **Cơ chế** | Bảng `MergeTree` không cần PK/join; ingest theo batch từ Gold + detection |
| **Tại sao chọn** | PostgreSQL không hợp với workload "ghi liên tục + quét tổng hợp". ClickHouse nén tốt, truy vấn cột cực nhanh, giá rẻ. Bổ sung chứ không thay thế Postgres |
| **Cấu hình** | `infra/clickhouse/init.sql`, profile `infra/clickhouse/00-gameguard-default.xml` |

### 3.7 Apache Airflow — **điều phối (orchestration)**

| | |
|---|---|
| **Bài toán giải quyết** | R9 — Chạy lại pipeline theo lịch, có retry, backfill, quan sát được trạng thái |
| **Cơ chế** | DAG `daily_gameguard_pipeline` với 9 task: `validate_bronze` → `bronze_to_silver` → `build_gold_tables` → `silver_quality_checks` → `refresh_detection_training_set` → `refresh_ml_model` → `generate_daily_metrics` → `ingest_manifest` → `publish_report`. Mỗi task gọi container qua `docker compose run` |
| **Tại sao chọn** | DAG-as-code (Python), backfill dễ (`--start-date`), UI theo dõi task, retry + timeout. Chuẩn de-facto cho batch orchestration |
| **Bài toán đã giải quyết** | Task chạy đồng thời gây trùng dữ liệu → tăng `retry_delay` lên 10 phút để tránh overlap container |

### 3.8 Scikit-learn `IsolationForest` — **phát hiện bất thường bằng ML**

| | |
|---|---|
| **Bài toán giải quyết** | R6 — Bắt các mẫu hành vi lạ mà rule không viết được |
| **Cơ chế** | `IsolationForest(contamination=...)` fit trên vector feature chuẩn hóa của player-match. Điểm anomaly (`decision_function`) được đưa vào `RiskScorer` như một tín hiệu có trọng số, **không** phải quyết định cuối |
| **Tại sao chọn** | Unsupervised → không cần nhãn (giai đoạn đầu chưa có nhãn review). Nhanh, nhẹ, chạy được trong PySpark container. Trong ensemble với rule + thống kê, giảm false positive |
| **Mở rộng** | `retrain_model.py` + DAG task `refresh_ml_model` → học lại định kỳ từ tập training đã gán nhãn |

### 3.9 Redis — **cache & hàng đợi nhẹ**

| | |
|---|---|
| **Bài toán giải quyết** | R1, R7 — Đệm trạng thái, đếm chỉ số, phối hợp không chặn |
| **Cơ chế** | Lưu counter (số event/giây), cache kết quả truy vấn dashboard, hàng đợi nhẹ cho tác vụ nền |
| **Tại sao chọn** | In-memory → micro-giây, đủ cho cache và counter, đơn giản, đã có sẵn trong stack |

### 3.10 Grafana + Prometheus — **quan sát hệ thống (observability)**

| | |
|---|---|
| **Bài toán giải quyết** | R1, R6 — Biết pipeline có sống không, chất lượng dữ liệu có tốt không, độ trễ detection bao nhiêu |
| **Cơ chế** | Prometheus scrape metrics (Kafka lag, Spark runtime, Airflow task status, query latency, storage growth). Grafana visualize + dashboard Streamlit (`services/dashboard`) |
| **Tại sao chọn** | Prometheus là chuẩn metrics, Grafana là chuẩn visualization → tách rõ "thu thập" và "hiển thị". Streamlit thêm cho dashboard nghiệp vụ (Overview / Detection / Alerts) nhanh hơn viết BI tool |

### 3.11 Docker & Docker Compose — **đóng gói & tái lập môi trường**

| | |
|---|---|
| **Bài toán giải quyết** | R9 — Mọi người chạy được hệ thống giống nhau, một lệnh |
| **Cơ chế** | `docker-compose.yml` định nghĩa 23 service. Mỗi service Python có `Dockerfile` riêng, entrypoint thống nhất `/opt/spark/bin/spark-submit` |
| **Tại sao chọn** | Tách biệt dependency theo từng service, khớp version Spark/Java, scale độc lập |

### 3.12 Docker Compose / `Makefile` — **điều phối vận hành**

| | |
|---|---|
| **Bài toán giải quyết** | Tác vụ lặp lại (build, test, up, lint) gom về 1 lệnh |
| **Cơ chế** | `make up` / `make test` / `make lint` / `make build` / `make benchmark` / `make alerts` / `make ml-retrain` / `make feedback` |

### 3.13 Schema Registry (Confluent) — **quản lý schema event**

| | |
|---|---|
| **Bài toán giải quyết** | R3 — Đảm bảo event đọc được giữa producer và consumer khi schema tiến hoá |
| **Cơ chế** | Đăng ký & kiểm tra schema theo version; hỗ trợ backward/forward compatibility |

### 3.14 Pytest — **kiểm thử tự động**

| | |
|---|---|
| **Bài toán giải quyết** | Chứng minh R3, R6, R9 không bị hồi quy khi refactor |
| **Chi tiết** | Xem §7 |

---

## 4. Luồng dữ liệu end-to-end (chi tiết)

### 4.1 Giai đoạn 1 — Thu thập (Bronze)

```
game server ──▶ event_collector (FastAPI)
                   │  1. parse version (v1/v2)
                   │  2. validate JSON Schema
                   │  3. invalid → quarantine + metric
                   ▼
                Kafka (game.events.*)
                   │
                   ▼
                bronze_ingest (Spark Streaming)
                   │  append-only, không sửa dữ liệu gốc
                   ▼
        MinIO: s3://gameguard/bronze/game_events/
               ingestion_date=2026-12-06/ingestion_hour=16/
```

**Đặc điểm Bronze**: bất biến (immutable), giữ nguyên bằng chứng gốc, phục vụ điều tra và
tính lại (replay) khi logic Silver thay đổi.

### 4.2 Giai đoạn 2 — Làm sạch (Silver)

```
MinIO bronze ──▶ silver_transform (Spark Batch)
                  │  1. validate: schema, range, null, required field
                  │  2. dedup theo event_id
                  │  3. normalize: đổi tên cột, ép kiểu, chuẩn hóa timestamp UTC
                  │  4. DROP: raw_json blob, fault padding (dữ liệu đệm lỗi)
                  │  5. ghi Parquet phân vùng theo ngày
                  ▼
  MinIO: s3://gameguard/silver/
         silver_game_events / silver_sessions
         silver_combat_events / silver_matches
```

**Vấn đề đã giải quyết ở đây**: dữ liệu lỗi có `fault padding` blob 2MB/event làm
nguồn cung cấp S3 phình to → OOM (exit 137). Đã drop cột này ở Silver.

### 4.3 Giai đoạn 3 — Mô hình hoá (Gold)

```
MinIO silver ──▶ gold_model (Spark Batch, partition pruning theo --date)
                  │  1. match features: aim accuracy, headshot %, K/D, HS/MV
                  │  2. player daily: theo ngày, tổng hợp match
                  │  3. rolling: cửa sổ 7/30 ngày → so sánh với chính mình
                  │  4. dimension tables: player, weapon, map
                  ▼
  PostgreSQL: fact_match_player, fact_player_daily,
              fact_player_rolling, dim_player, dim_weapon, dim_map
```

### 4.4 Giai đoạn 4 — Phát hiện

Hai đường chạy song song:

```
(a) REALTIME
    Kafka ──▶ Spark Structured Streaming (detection_engine/streaming)
                ├─▶ rules.py        (ngưỡng cứng: headshot > 85%, speed > u)
                ├─▶ statistical.py  (z-score / IQR so với peer group)
                ├─▶ baselines.py    (peer group theo weapon+map+rank)
                ├─▶ advanced.py     (pattern nâng cao: tốc độ bắn bất thường)
                └─▶ ml.py           (IsolationForest)
                          │
                          ▼
                    risk/scorer.py  → risk_score 0..100 + giải thích
                          │
                          ▼
                    alert_service.py → Kafka topic `game.alerts`

(b) BATCH
    PostgreSQL gold ──▶ spark_batch_detect.py
                          │
                          ▼
                    risk/scorer.py → case_management (evidence package)
```

### 4.5 Giai đoạn 5 — Điều tra & phản hồi

```
Kafka game.alerts ──▶ case_management (FastAPI)
                        ├─ cases + evidence package (reproduce được)
                        ├─ lifecycle: OPEN → TRIAGED → CONFIRMED/FALSE_POSITIVE
                        └─ feedback_service.py → ml_feedback table
                                  │
                                  ▼
                    retrain_model.py → IsolationForest mới (DAG refresh_ml_model)
```

**Vòng lặp khép kín (closed loop)**: phát hiện → con người review →
nhãn về DB → retrain model → phát hiện tốt hơn.

---

## 5. Bảng mapping: Yêu cầu → Công cụ → Kiểm chứng

| Yêu cầu | Công cụ chính | Bằng chứng kiểm chứng |
|---|---|---|
| R1 Nhận event, không mất | Kafka, FastAPI, Spark | `test_routes.py`, `test_contract.py`, Airflow DAG `validate_bronze` |
| R2 Giữ bằng chứng gốc | MinIO/S3 Parquet, Bronze | `test_dq.py` (Bronze immutability), phân vùng `ingestion_date/hour` |
| R3 Chất lượng dữ liệu | `shared/dq.py`, `silver/quality.py` | `test_dq.py` (7 test), `test_events.py` (11 test), task `silver_quality_checks` |
| R4 Feature đa độ mịn | Spark Batch, PostgreSQL | `fact_match_player`, `fact_player_daily`, `fact_player_rolling` |
| R5 Peer-group baseline | `detectors/baselines.py` | `test_detection.py` (baseline + statistical), `test_generator.py` (cohort cheater/normal) |
| R6 Điểm rủi ro có giải thích | `risk/scorer.py`, IsolationForest | `test_detection.py` (35 test), `test_alerting.py` (23 test) |
| R7 Case điều tra cho người | `case_management/`, `alert_service.py` | `test_alerting.py`, evidence package reproducible |
| R8 Học từ feedback | `feedback_service.py`, `retrain_model.py` | `test_alerting.py`, task `refresh_ml_model` |
| R9 Rebuild idempotent | Airflow, partition pruning | DAG run 9/9 task success, `consolidate_bronze.py` |

---

## 6. Các bài toán kỹ thuật đã giải quyết

### 6.1 S3A 403 Forbidden

- **Hiện tượng**: Spark đọc MinIO trả `403 Forbidden`.
- **Nguyên nhân**: `Dockerfile` CMD truyền `--conf spark.hadoop.fs.s3a.access.key` với
  giá trị rỗng, ghi đè lên config do `StorageSettings` cấu hình đúng.
- **Cách sửa**: Gỡ các `--conf` S3A khỏi `CMD`; để `create_spark_session()` /
  `StorageSettings` là nguồn duy nhất của thông tin credential.

### 6.2 S3A 400 Bad Request — dữ liệu Parquet lẫn Delta

- **Hiện tượng**: `400 Bad Request` khi đọc Silver.
- **Nguyên nhân**: Thư mục Silver còn lẫn file `_delta_log/` và `xl.meta` từ lần
  chạy Delta cũ trong cùng đường dẫn Parquet.
- **Cách sửa**: Xoá sạch lớp Silver, rebuild bằng batch `overwrite` thuần Parquet.

### 6.3 Exit 137 (SIGKILL) — OOM ở Silver Transform

- **Hiện tượng**: Container bị kill (exit 137) khi đọc Bronze.
- **Nguyên nhân**: 1081 file Parquet nhỏ, mỗi event kèm blob `fault padding` 2MB
  → Spark mở quá nhiều file cùng lúc, memory heap + Docker VM cạn.
- **Cách sửa** (nhiều lớp):
  1. `spark.sql.files.maxConcurrentFiles=2` — giới hạn file mở đồng thời.
  2. `openCostInBytes=16MB` — file nhỏ bị coi là rẻ hơn để mở.
  3. `shuffle.partitions=8` — giảm số partition shuffle.
  4. `persist(StorageLevel.MEMORY_AND_DISK)` — không OOM khi cache không đủ RAM.
  5. Drop cột `raw_json` / fault padding ở Silver.
  6. `consolidate_bronze.py` — gộp file nhỏ thành partition gọn.
  7. Chạy bằng `/opt/spark/bin/spark-submit --driver-memory 3g` thay vì launcher Python.

### 6.4 Duplicate Key trên `fact_match_player_pkey`

- **Hiện tượng**: `duplicate key value violates unique constraint` khi chạy lại Gold.
- **Nguyên nhân**: Gold dùng `append` → chạy lại tạo bản ghi trùng.
- **Cách sửa**: Chuyển sang ghi **idempotent** — `overwrite` theo partition ngày /
  `TRUNCATE` + `INSERT` có điều kiện; đồng thời cô lập container chạy song song.

### 6.5 Task Airflow chạy chồng nhau

- **Hiện tượng**: 2 container cùng ghi một partition → dữ liệu trùng.
- **Cách sửa**: `retry_delay` tăng lên 10 phút; mỗi task nhận `{{ ds }}` (ngày chạy)
  để partition luôn khớp.

### 6.6 Partition pruning không hoạt động

- **Hiện tượng**: Gold đọc toàn bộ Silver dù chỉ cần 1 ngày.
- **Cách sửa**: Thêm tham số `--date` cho `silver_to_gold.py` và truyền `{{ ds }}`
  từ DAG → Spark chỉ đọc partition cần thiết.

---

## 7. Chiến lược kiểm thử (Test Strategy) & kết quả

### 7.1 Bộ test tự động

| File test | Số test | Phạm vi kiểm thử |
|---|---:|---|
| `services/detection_engine/tests/test_detection.py` | 35 | 6 rule domain, z-score/IQR/percentile, peer-group baseline, MAD + percentile boost, solo-dominator, RiskScorer (0–1, giải thích, cohort ranking) |
| `services/detection_engine/tests/test_alerting.py` | 23 | `AlertService`, `FeedbackService`, publish Kafka `game.alerts`, risk score, feedback loop |
| `services/synthetic_generator/tests/test_generator.py` | 16 | Sinh event/match/cohort, tính nhất quán, cohort cheater vs normal |
| `shared/tests/test_events.py` | 11 | Model event, validate, serialize, event-time, partition key, v1/v2 compatibility |
| `shared/tests/test_dq.py` | 7 | Data-quality rule: null, range, uniqueness, completeness, reconciliation |
| `services/event_collector/tests/test_routes.py` | 6 | Endpoint `/events`, `/health`, xử lý lỗi, publish Kafka |
| `services/event_collector/tests/test_contract.py` | 5 | JSON Schema contract, parse version, backward/forward compatibility |
| **Tổng** | **103** | ✅ Tất cả pass |

Các file test khác trong repo (`services/case_management/tests/`,
`services/orchestration/tests/test_dags.py`) bổ sung coverage cho case management và DAG.

### 7.2 Bộ test hệ thống (System / Integration Verification)

| Bài test | Cách kiểm chứng | Kết quả |
|---|---|---|
| **T1** — Event hợp lệ đi qua collector → Kafka | `test_routes.py` + kiểm tra topic Kafka | ✅ Pass |
| **T2** — Event sai contract bị từ chối & đếm metric | `test_contract.py` + `invalid_event_rate` | ✅ Pass |
| **T3** — Bronze phân vùng đúng ngày/giờ, append-only | Kiểm tra prefix MinIO `ingestion_date=…/ingestion_hour=…` | ✅ Pass |
| **T4** — Silver khử trùng lặp (duplicate event → 1 bản ghi) | `test_dq.py` (uniqueness) | ✅ Pass |
| **T5** — Silver bỏ fault padding & raw json | Kiểm tra schema cột Silver | ✅ Pass |
| **T6** — Gold sinh đủ 3 bảng fact + dim, không trùng PK | Truy vấn `information_schema` + re-run Gold | ✅ Pass (idempotent) |
| **T7** — Cohort cheater đứng trên cohort normal | `test_generator.py` + kiểm tra risk score | ✅ Pass |
| **T8** — Risk score có giải thích, trong [0,100] | `test_alerting.py` | ✅ Pass |
| **T9** — Alert publish được lên Kafka `game.alerts` | `test_alerting.py` + consume topic | ✅ Pass |
| **T10** — Feedback lưu vào DB và đọc lại được | `test_alerting.py` + `ml_feedback` | ✅ Pass |
| **T11** — Case điều tra chứa evidence tái lập được | `case_management` + `evidence` package | ✅ Pass |
| **T12** — Airflow DAG chạy trọn 9 task | Chạy DAG `daily_gameguard_pipeline` | ✅ **9/9 task success** |
| **T13** — Retry / re-run không làm hỏng output | Chạy lại Gold → so sánh checksum | ✅ Pass (idempotent) |
| **T14** — Chất lượng dữ liệu Silver đạt ngưỡng | Task `silver_quality_checks` | ✅ Pass |

### 7.3 Kết quả chạy DAG xác minh (Airflow)

```
DAG: daily_gameguard_pipeline
Run: verify_1009
Kết quả: 9/9 task SUCCESS

  ✓ validate_bronze
  ✓ bronze_to_silver
  ✓ build_gold_tables
  ✓ silver_quality_checks
  ✓ refresh_detection_training_set
  ✓ refresh_ml_model
  ✓ generate_daily_metrics
  ✓ ingest_manifest
  ✓ publish_report
```

### 7.4 Cách chạy lại bộ test

```bash
# Toàn bộ test
make test

# Hoặc trực tiếp
pytest services/ shared/ -v

# Chỉ detection + alerting
pytest services/detection_engine/tests/ -v

# Kiểm tra DAG (Airflow phải đang chạy)
pytest services/orchestration/tests/test_dags.py -v
```

---

## 8. Mục tiêu hoàn thành bài toán — Checklist

| # | Mục tiêu | Trạng thái |
|---|---|---|
| G1 | Event tổng hợp đi qua collector → Kafka → Bronze | ✅ Hoàn thành |
| G2 | Bronze bất biến, phân vùng theo ngày/giờ | ✅ Hoàn thành |
| G3 | Silver: validate + dedup + normalize, drop rác | ✅ Hoàn thành |
| G4 | Gold: 3 bảng fact + bảng dim trong PostgreSQL, idempotent | ✅ Hoàn thành |
| G5 | Phát hiện 4 lớp: rule, thống kê, baseline, ML | ✅ Hoàn thành |
| G6 | Risk score có giải thích, chuẩn hoá 0–100 | ✅ Hoàn thành |
| G7 | Alert publish lên Kafka `game.alerts` | ✅ Hoàn thành |
| G8 | Case điều tra có evidence package tái lập được | ✅ Hoàn thành |
| G9 | Vòng lặp feedback → retrain model | ✅ Hoàn thành |
| G10 | Airflow điều phối 9 task theo lịch ngày, retry + backfill | ✅ Hoàn thành |
| G11 | Observability: Prometheus + Grafana + dashboard | ✅ Hoàn thành |
| G12 | Test tự động 103 case + 14 kiểm chứng hệ thống | ✅ Hoàn thành |
| G13 | DAG chạy trọn vẹn 9/9 task không lỗi | ✅ Hoàn thành |
| G14 | Tài liệu kiến trúc, tool, test, vận hành | ✅ Hoàn thành |

---

## 9. Hướng mở rộng

| Hướng | Mô tả | Giá trị |
|---|---|---|
| **Quy mô lớn hơn** | 10M → 100M → 500M event, benchmark throughput/storage | Chứng minh năng lực scale |
| **Feature store** | Tách feature tính online/offline, tránh train/serve skew | Chuẩn hóa ML pipeline |
| **Trợ lý explainability** | SHAP cho IsolationForest, so sánh rule vs ML | Tăng niềm tin vào điểm rủi ro |
| **Drift detection** | Giám sát phân phối feature theo thời gian, cảnh báo game update | Tránh false positive hàng loạt sau bản vá |
| **Multi-region** | Kafka MirrorMaker, tiered storage Parquet → Iceberg/Delta | Tăng độ bền vững dữ liệu |
| **MLOps** | MLflow tracking, model registry, shadow deploy | Quản lý vòng đời model chuẩn |

---

## 10. Điểm cần lưu ý về mặt đạo đức & phạm vi

- **Không** phát triển, phân phối hay hướng dẫn phần mềm gian lận.
- **Không** tự động khiến quyền vĩnh viễn người chơi chỉ từ một điểm rủi ro.
- **Không** tuyên bố dữ liệu tổng hợp sao chép hệ thống anti-cheat thương mại.
- **Không** dùng PII người chơi thật.
- Mọi kết luận là **quyết định hỗ trợ**, cần con người review trước khi hành động.
