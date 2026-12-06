# Hướng dẫn sử dụng — GameGuard Data Platform

> Tài liệu dành cho người **dùng hệ thống lần đầu**: cài đặt, chạy thử, xem kết quả,
> xử lý cảnh báo và phản hồi lại cho mô hình.
>
> - Muốn hiểu **kiến trúc & bài toán**? → [`project_overview.md`](project_overview.md)
> - Muốn xử lý **sự cố vận hành**? → [`runbook.md`](runbook.md)
> - Muốn xem **cấu trúc dữ liệu**? → [`data_dictionary.md`](data_dictionary.md)

---

## Mục lục

1. [Bắt đầu trong 5 phút](#1-bắt-đầu-trong-5-phút)
2. [Các địa chỉ dịch vụ](#2-các-địa-chỉ-dịch-vụ)
3. [Luồng sử dụng đầy đủ (3 kịch bản)](#3-luồng-sử-dụng-đầy-đủ-3-kịch-bản)
4. [Gửi event vào hệ thống](#4-gửi-event-vào-hệ-thống)
5. [Chạy pipeline từng lớp](#5-chạy-pipeline-từng-lớp)
6. [Chạy tự động bằng Airflow](#6-chạy-tự-động-bằng-airflow)
7. [Xem kết quả trên Dashboard](#7-xem-kết-quả-trên-dashboard)
8. [Xử lý cảnh báo & đóng case](#8-xử-lý-cảnh-báo--đóng-case)
9. [Phản hồi lại cho mô hình (feedback loop)](#9-phản-hồi-lại-cho-mô-hình-feedback-loop)
10. [Truy vấn dữ liệu trực tiếp](#10-truy-vấn-dữ-liệu-trực-tiếp)
11. [Kiểm thử & chất lượng](#11-kiểm-thử--chất-lượng)
12. [Các lệnh Make thường dùng](#12-các-lệnh-make-thường-dùng)
13. [Xử lý sự cố thường gặp](#13-xử-lý-sự-cố-thường-gặp)
14. [Vệ sinh & dọn dẹp](#14-vệ-sinh--dọn-dẹp)

---

## 1. Bắt đầu trong 5 phút

### Yêu cầu trước khi bắt đầu

| Thành phần | Phiên bản tối thiểu |
|---|---|
| Docker Desktop | 24.x (bật Docker Engine) |
| Docker Compose | v2 (`docker compose`, không phải `docker-compose`) |
| Python | 3.11+ (chỉ cần khi chạy script ngoài container) |
| RAM khuyến nghị | 8 GB trở lên (Spark job nặng) |
| Ổ đĩa | ≥ 10 GB trống (Parquet + images) |

### 3 bước cài đặt

```bash
# 1. Clone + cấu hình biến môi trường
git clone https://github.com/viet-du/GameGuard-Data-Platform.git
cd GameGuard-Data-Platform
cp .env.example .env

# 2. Bootstrap: tải Spark JAR, tạo bucket MinIO, tạo topic Kafka, bật toàn bộ service
bash scripts/bootstrap.sh

# 3. Kiểm tra trạng thái
make ps
```

> `bootstrap.sh` sẽ **tải các JAR phụ trợ cho Spark** (kể cả `aws-java-sdk-bundle` ~280 MB
> không thể commit vào git). Nếu mạng chậm, bạn có thể tải riêng:
> `bash scripts/fetch_spark_jars.sh`

### Kiểm tra mọi thứ đã sẵn sàng

```bash
# Health check các service chính
curl -s http://localhost:8000/health   # event-collector
curl -s http://localhost:8001/health   # case-management
curl -s http://localhost:8002/health   # observability
```

Nếu cả 3 trả `{"status":"healthy", ...}` → hệ thống sẵn sàng.

### Chạy thử nhanh nhất (30 giây)

```bash
# 1 trận đấu với 1 người chơi gian lận ẩn — in bảng tín hiệu phát hiện ra terminal
make gen-live
```

Bạn sẽ thấy battle log, bảng xếp hạng và các tín hiệu phát hiện ngay trong console.

---

## 2. Các địa chỉ dịch vụ

| Dịch vụ | URL | Tài khoản | Dùng để làm gì |
|---|---|---|---|
| **Event Collector** (FastAPI) | http://localhost:8000/docs | — | Gửi event, xem OpenAPI docs |
| **Case Management** | http://localhost:8001/docs | — | Xem & xử lý case điều tra |
| **Observability** | http://localhost:8002/docs | — | Health pipeline, chỉ số DQ |
| **Dashboard** (Streamlit) | http://localhost:8501 | — | Giao diện nghiệp vụ: Overview / Detection / Alerts |
| **Airflow** | http://localhost:8080 | `admin` / `admin123` | Lịch chạy pipeline, theo dõi task |
| **Grafana** | http://localhost:3000 | `admin` / `admin123` | Dashboard hệ thống & chỉ số |
| **Prometheus** | http://localhost:9090 | — | Query metric thô |
| **MinIO Console** | http://localhost:9001 | `minioadmin` / `minioadmin` | Duyệt file Parquet trên data lake |
| **Kafka UI (nccl)** | http://localhost:9101 | — | Xem topic, partition, message |
| **ClickHouse** | http://localhost:8123 | `gameguard` / `gameguard123` | OLAP truy vấn nhanh |
| **PostgreSQL** | `localhost:5432` | `gameguard` / `gameguard123` | Kho dữ liệu Gold |

**Tên bucket trên MinIO:** `gameguard-bronze`, `gameguard-silver`, `gameguard-gold`

**Tên topic trên Kafka:**

| Topic | Partition | Nội dung |
|---|---:|---|
| `game.events.raw` | 12 | System of record — mọi event |
| `game.events.combat` | 12 | Chỉ event combat |
| `game.events.session` | 12 | Chỉ event session |
| `game.events.system` | 6 | Chỉ event system |
| `game.events.report` | 6 | Chỉ event report |
| `game.alerts` | 6 | Cảnh báo từ detection engine |

---

## 3. Luồng sử dụng đầy đủ (3 kịch bản)

### Kịch bản A — Demo nhanh (không cần dữ liệu lớn)

Dành cho xem hệ thống hoạt động trong 5 phút.

```bash
# 1. Chạy 1 trận đấu có 1 người chơi gian lận ẩn
make gen-live

# 2. Mở dashboard
open http://localhost:8501
```

### Kịch bản B — Chạy pipeline đầy đủ với dữ liệu thật

Dành cho kiểm tra end-to-end Bronze → Silver → Gold → Detection.

```bash
# 1. Sinh 1M event tổng hợp vào Kafka
make gen-1m

# 2. Chạy từng lớp pipeline
make bronze     # Kafka → Bronze (MinIO Parquet)
make silver     # Bronze → Silver (validate + dedup + normalize)
make gold       # Silver → Gold (PostgreSQL warehouse)

# 3. Chạy detection
make detect

# 4. Xem kết quả
make alerts          # cảnh báo mới nhất trong DB
make alert-stats     # thống kê theo mức độ nghiêm trọng
```

### Kịch bản C — Vận hành tự động theo lịch (Airflow)

Dành cho mô phỏng môi trường production.

```bash
# 1. Mở Airflow UI
open http://localhost:8080        # admin / admin123

# 2. Chọn DAG "daily_gameguard_pipeline" → Trigger DAG (Run Id tùy ý)

# 3. Theo dõi tiến độ (9 task)
make airflow
```

---

## 4. Gửi event vào hệ thống

### 4.1 Gửi 1 event qua REST API

```bash
curl -X POST http://localhost:8000/api/v1/events \
  -H "Content-Type: application/json" \
  -d '{
    "event_id": "evt_demo001",
    "event_type": "combat",
    "schema_version": 2,
    "player_id": "P001",
    "match_id": "M1001",
    "event_time": "2026-12-06T10:00:00Z",
    "game_version": "1.4.2",
    "server_id": "SEA-17",
    "payload": {
      "weapon": "awp",
      "headshot": true,
      "distance": 142.5,
      "damage": 100.0,
      "outcome": "kill"
    }
  }'
```

**Kết quả mong đợi:** HTTP `202 Accepted`

```json
{"status":"accepted","event_id":"evt_demo001","topic":"game.events.raw"}
```

### 4.2 Các mã lỗi thường gặp

| HTTP | Nguyên nhân | Cách xử lý |
|---|---|---|
| `202` | Thành công | — |
| `422` | `event_time` vượt quá 1 giờ trong tương lai, hoặc thiếu/sai field bắt buộc | Sửa payload; `event_id` phải khớp `^evt_[a-zA-Z0-9_-]+$` |
| `500` | Kafka không sẵn sàng hoặc lỗi publish | `docker compose ps kafka` → `make ps`; xem log: `docker compose logs kafka` |

### 4.3 Gửi hàng loạt (tối đa 1000 event/lần)

```bash
curl -X POST http://localhost:8000/api/v1/events/batch \
  -H "Content-Type: application/json" \
  -d '{"events": [ { ...event 1... }, { ...event 2... } ]}'
```

Response báo rõ `accepted` / `rejected` / `topics` để biết event nào bị loại.

### 4.4 Sinh dữ liệu tổng hợp hàng loạt

```bash
make gen-1m      # 1 triệu event   — cho dev
make gen-10m     # 10 triệu event  — cho benchmark
make gen-100m    # 100 triệu event — stress test
```

Hoặc dùng script demo nhẹ (không cần Kafka):

```bash
python3 scripts/send_demo.py
```

### 4.5 Xem thống kê collector đang nhận

```bash
curl -s http://localhost:8000/api/v1/stats | python3 -m json.tool
```

---

## 5. Chạy pipeline từng lớp

Mỗi lớp chạy trong container riêng qua `docker compose run --rm`.

```bash
# ── BRONZE: Kafka → MinIO (Parquet, append-only) ──
make bronze

# ── SILVER: Bronze → Silver (validate, dedup, normalize) ──
make silver

# ── GOLD: Silver → PostgreSQL (fact + dim) ──
make gold

# ── DETECTION: Gold → risk score + alert ──
make detect
```

### Chạy Silver/Gold cho một ngày cụ thể (partition pruning)

```bash
# Silver — chỉ xử lý partition của 1 ngày
docker compose run --rm silver-transform \
  python jobs/bronze_to_silver.py --date 2026-12-06

# Gold — chỉ đọc partition Silver của ngày đó
docker compose run --rm gold-model \
  python jobs/silver_to_gold.py --date 2026-12-06
```

> **Vì sao quan trọng:** không có `--date`, Spark sẽ đọc **toàn bộ** Silver →
> chậm và dễ hết RAM. Luôn dùng `--date` khi biết trước ngày cần xử lý.

### Gộp lại file Parquet nhỏ của Bronze

Sau khi nhiều lần ingest, Bronze có thể tích tụ hàng nghìn file nhỏ làm chậm đọc:

```bash
docker compose run --rm silver-transform \
  python jobs/consolidate_bronze.py --date 2026-12-06
```

### Kiểm tra dữ liệu trong từng lớp

```bash
# Bronze / Silver — xem trên MinIO Console (http://localhost:9001)
# Cấu trúc: gameguard-bronze/game_events/ingestion_date=2026-12-06/ingestion_hour=16/

# Gold — truy vấn trực tiếp
make pg
# rồi trong psql:
#   \dt fact_*
#   SELECT count(*) FROM fact_match_player;
```

---

## 6. Chạy tự động bằng Airflow

### DAG chính: `daily_gameguard_pipeline`

9 task chạy tuần tự:

```
validate_bronze
      ↓
bronze_to_silver
      ↓
build_gold_tables
      ↓
silver_quality_checks
      ↓
refresh_detection_training_set
      ↓
refresh_ml_model
      ↓
generate_daily_metrics
      ↓
ingest_manifest
      ↓
publish_report
```

### Trigger bằng CLI

```bash
# Trigger với run id tùy chỉnh (tiện để tra cứu sau)
docker compose exec -T airflow-scheduler \
  airflow dags trigger daily_gameguard_pipeline \
  --run-id "manual_$(date +%Y%m%d_%H%M)" \
  --conf '{"force": true}'
```

### Theo dõi trạng thái task

```bash
docker compose exec -T airflow-scheduler \
  airflow tasks states-for-dag-run daily_gameguard_pipeline <run_id>
```

Kết quả mong đợi — cả 9 task `success`:

```
success  validate_bronze
success  bronze_to_silver
success  build_gold_tables
success  silver_quality_checks
success  refresh_detection_training_set
success  refresh_ml_model
success  generate_daily_metrics
success  ingest_manifest
success  publish_report
```

### Backfill một ngày trong quá khứ

```bash
docker compose exec -T airflow-scheduler \
  airflow dags backfill daily_gameguard_pipeline \
  -s 2026-12-01 -e 2026-12-06
```

### DAG phụ: `hourly_streaming_health`

Kiểm tra sức khoẻ luồng streaming theo giờ (Kafka lag, độ trễ, tỷ lệ lỗi).

---

## 7. Xem kết quả trên Dashboard

Mở http://localhost:8501 — giao diện Streamlit gồm 3 trang:

### Trang 1 — 📊 Overview

- Tổng số event đã xử lý, tốc độ event/phút
- Độ trễ pipeline từng lớp (ingest → silver → gold → detection)
- Chỉ số chất lượng dữ liệu (DQ score, tỷ lệ invalid/duplicate/late)
- Tình trạng các service

### Trang 2 — 🚨 Detection

- Phân bố risk score của toàn bộ player
- Danh sách player bị flag, xếp hạng theo mức rủi ro
- **Tín hiệu nào đã kích hoạt** cho từng player (rule nào, z-score bao nhiêu)
- So sánh cohort gian lận với cohort bình thường

### Trang 3 — 🚦 Alerts

- Danh sách cảnh báo mới nhất, lọc theo mức độ
- Chi tiết từng alert: player, match, risk score, tín hiệu ML
- Trạng thái acknowledge / đã review

### Grafana (http://localhost:3000)

Dashboard hệ thống: Kafka lag, Spark runtime, trạng thái task Airflow, độ trễ query DB, dung lượng object storage.

---

## 8. Xử lý cảnh báo & đóng case

### 8.1 Xem cảnh báo

```bash
make alerts        # 20 cảnh báo mới nhất
make alert-stats   # thống kê theo severity + đọc topic game.alerts
```

### 8.2 Lấy cảnh báo trực tiếp từ Kafka

```bash
docker compose exec kafka kafka-console-consumer \
  --bootstrap-server localhost:9092 \
  --topic game.alerts \
  --from-beginning --max-messages 5
```

### 8.3 Xem case điều tra qua API

```bash
# Danh sách case (lọc theo trạng thái)
curl -s "http://localhost:8001/api/v1/cases?limit=20" | python3 -m json.tool

# Chi tiết một case (kèm evidence package)
curl -s http://localhost:8001/api/v1/cases/<case_id> | python3 -m json.tool
```

### 8.4 Cập nhật trạng thái case

```bash
# Xác nhận là gian lận
curl -X PATCH http://localhost:8001/api/v1/cases/<case_id> \
  -H "Content-Type: application/json" \
  -d '{
        "review_status": "CONFIRMED_ABNORMAL",
        "reviewer_id": "analyst_01",
        "reviewer_label": "aimbot_suspected",
        "review_notes": "Headshot rate 0.81 vs peer group 0.24, 3 match liên tiếp"
      }'

# Đánh dấu là báo động giả (false positive)
curl -X PATCH http://localhost:8001/api/v1/cases/<case_id> \
  -H "Content-Type: application/json" \
  -d '{
        "review_status": "FALSE_POSITIVE",
        "reviewer_id": "analyst_01",
        "reviewer_label": "high_skill_normal"
      }'
```

> `reviewer_label` là **nhãn tự do của người review** (mô tả kiểu gian lận nghi ngờ),
> khác với `label` (`positive`/`negative`) do hệ thống tự sinh trong `ml_feedback`.

**Các trạng thái vòng đời case** (`ReviewStatus`):

| Trạng thái | Ý nghĩa |
|---|---|
| `DETECTED` | Mới phát hiện, chưa ai review (mặc định) |
| `TRIAGED` | Đã tiếp nhận, đang phân tích |
| `NEEDS_REVIEW` | Cần thêm thông tin / ý kiến thứ hai |
| `CONFIRMED_ABNORMAL` | Xác nhận là bất thường |
| `FALSE_POSITIVE` | Báo động giả |
| `DISMISSED` | Bỏ qua, không hành động |

Mức rủi ro (`risk_level`): `NORMAL` · `REVIEW` · `HIGH_RISK`

> Chỉ các case ở trạng thái kết luận được (`CONFIRMED_ABNORMAL` / `FALSE_POSITIVE`)
> mới được `FeedbackService` lấy để đưa vào tập huấn luyện ML.

### 8.5 Lọc case theo tiêu chí

```bash
# Chỉ case chưa review
curl -s "http://localhost:8001/api/v1/cases?review_status=DETECTED&limit=50"

# Chỉ case rủi ro cao
curl -s "http://localhost:8001/api/v1/cases?risk_level=HIGH_RISK"

# Phân trang
curl -s "http://localhost:8001/api/v1/cases?limit=20&offset=20"
```

> Endpoint hỗ trợ các tham số: `review_status`, `risk_level`, `limit` (tối đa 100),
> `offset`. Kết quả luôn được sắp xếp theo `risk_score` giảm dần.

### 8.6 Vì sao phải có bước này

Hệ thống **không tự ý ban hành hình phạt**. Điểm rủi ro chỉ là *quyết định hỗ trợ*.
Con người review là bước bắt buộc để:

1. Kiểm soát tỷ lệ báo động giả (false positive)
2. Cung cấp nhãn cho mô hình ML học lại (§9)
3. Giữ vết kiểm toán (audit trail) cho mọi kết luận

---

## 9. Phản hồi lại cho mô hình (feedback loop)

Đây là điểm khác biệt của nền tảng: **vòng lặp khép kín**.

```
Phát hiện → Alert → Reviewer xác nhận → Nhãn vào DB → Retrain model → Phát hiện tốt hơn
```

### 9.1 Đồng bộ phản hồi của reviewer vào tập ML

```bash
make feedback
```

Lệnh này đọc các case đã đóng với kết luận rõ ràng (`CONFIRMED` / `FALSE_POSITIVE`)
từ bảng `fact_case`, rồi ghi vào bảng `ml_feedback` cùng **feature snapshot** tại thời điểm review.

Kiểm tra kết quả:

```bash
make feedback
#   label    | review_status     | n
#   ---------+-------------------+----
#   positive | CONFIRMED_ABNORMAL| 12
#   negative | FALSE_POSITIVE    | 30
```

**Quy tắc gán nhãn** (do `FeedbackService` tự động áp dụng):

| `review_status` của case | → `label` trong `ml_feedback` |
|---|---|
| `CONFIRMED_ABNORMAL` | `positive` (bất thường) |
| `FALSE_POSITIVE` | `negative` (hợp lệ) |

Các trạng thái khác (`DETECTED`, `TRIAGED`, `NEEDS_REVIEW`, `DISMISSED`) **không** được
đưa vào tập huấn luyện — vì chưa có kết luận chắc chắn.

### 9.2 Huấn luyện lại mô hình Isolation Forest

```bash
make ml-retrain
```

Model mới được lưu lại kèm version, và chỉ được dùng làm **một tín hiệu có trọng số**
trong `RiskScorer` — không bao giờ quyết định một mình.

### 9.3 Xem số liệu ML

```bash
docker compose exec -T postgres psql -U gameguard -d gameguard_gold -c \
  "SELECT * FROM ml_feedback ORDER BY created_at DESC LIMIT 10;"
```

### 9.4 Tự động hoá trong Airflow

Hai task `refresh_detection_training_set` và `refresh_ml_model` trong DAG chạy hằng ngày —
nên vòng lặp feedback tự động hoạt động mà không cần thao tác tay.

---

## 10. Truy vấn dữ liệu trực tiếp

### PostgreSQL (kho Gold)

```bash
make pg
```

```sql
-- Bảng có sẵn
\dt fact_*
\dt dim_*

-- Player bị cảnh báo nhiều nhất
SELECT player_id,
       count(*)            AS alerts,
       avg(risk_score)     AS avg_risk,
       max(risk_score)     AS max_risk
FROM fact_alert
GROUP BY player_id
ORDER BY alerts DESC LIMIT 10;

-- Cảnh báo chưa được acknowledge (cần người review)
SELECT alert_id, player_id, severity, risk_score, created_at
FROM fact_alert
WHERE acknowledged_at IS NULL
ORDER BY risk_score DESC LIMIT 20;

-- Feature của 1 player trong 1 match
SELECT match_id, player_id, kills, deaths, headshots,
       accuracy, headshot_rate, score
FROM fact_match_player
WHERE player_id = 'P001'
ORDER BY match_id;

-- So sánh player cùng trình độ (peer group)
SELECT f.player_id, f.kills, f.deaths, f.accuracy, f.headshot_rate,
       d.skill_tier, d.archetype
FROM fact_match_player f
JOIN dim_player d USING (player_id)
WHERE d.skill_tier = 'gold'
ORDER BY f.accuracy DESC
LIMIT 20;

-- Cảnh báo theo mức độ + trạng thái review
SELECT severity,
       count(*)                                  AS total,
       count(*) FILTER (WHERE acknowledged_at IS NULL) AS pending
FROM fact_alert
GROUP BY severity
ORDER BY total DESC;
```

### ClickHouse (OLAP)

```bash
make ch
```

```sql
SHOW TABLES;
SELECT count() FROM events;
```

### Object storage (Parquet)

- **MinIO Console:** http://localhost:9001 → duyệt `gameguard-bronze` / `gameguard-silver` / `gameguard-gold`
- Hoặc đọc bằng Spark trong container:

```bash
docker compose run --rm silver-transform \
  /opt/spark/bin/spark-submit --driver-memory 3g \
  jobs/bronze_to_silver.py --date 2026-12-06
```

### Observability API

```bash
curl -s http://localhost:8002/api/v1/health/pipeline | python3 -m json.tool
curl -s http://localhost:8002/api/v1/metrics/dq     | python3 -m json.tool
curl -s http://localhost:8002/api/v1/metrics/cases  | python3 -m json.tool
```

---

## 11. Kiểm thử & chất lượng

### Chạy toàn bộ test

```bash
make test
```

Kết quả mong đợi: **103 test pass**

| Thư mục test | Số test |
|---|---:|
| `services/detection_engine` | 58 |
| `services/synthetic_generator` | 16 |
| `services/event_collector` | 11 |
| `shared` | 18 |

> **Lưu ý:** mỗi service có `pythonpath` riêng trong `pyproject.toml`, nên **phải `cd` vào
> thư mục service** trước khi chạy `pytest`. Chạy `pytest services/ shared/` từ gốc
> sẽ báo lỗi `ModuleNotFoundError` do trùng tên package `tests`.

```bash
# Cách chạy đúng cho từng service
cd services/detection_engine && pytest tests/ -v
cd shared && pytest tests/ -v
```

### Chạy riêng một nhóm test

```bash
cd services/detection_engine
pytest tests/test_detection.py -v   # rules, statistical, baseline, advanced, scorer
pytest tests/test_alerting.py -v    # alert service, feedback service
```

### Kiểm tra chất lượng dữ liệu

```bash
# Task Airflow chạy DQ check sau mỗi lần build Silver
# Xem kết quả:
docker compose exec -T postgres psql -U gameguard -d gameguard_gold -c \
  "SELECT * FROM dq_audit ORDER BY created_at DESC LIMIT 10;"
```

### Lint

```bash
make lint    # ruff + mypy
```

---

## 12. Các lệnh Make thường dùng

### Hạ tầng

| Lệnh | Tác dụng |
|---|---|
| `make up` | Bật toàn bộ service (build nếu cần) |
| `make down` | Tắt toàn bộ service (giữ dữ liệu) |
| `make restart` | `down` + `up` |
| `make ps` | Xem trạng thái container |
| `make logs` | Theo dõi log tất cả service |
| `make build` | Build lại image |
| `make clean` | **Xoá cả volumes** — mất toàn bộ dữ liệu! |

### Dữ liệu & pipeline

| Lệnh | Tác dụng |
|---|---|
| `make gen-1m` / `gen-10m` / `gen-100m` | Sinh event tổng hợp |
| `make gen-live` | 1 trận đấu có 1 gian lận ẩn (demo nhanh) |
| `make bronze` / `silver` / `gold` / `detect` | Chạy từng lớp pipeline |
| `make ingest` | Bật event collector |

### Cảnh báo & ML

| Lệnh | Tác dụng |
|---|---|
| `make alerts` | 20 cảnh báo mới nhất |
| `make alert-stats` | Thống kê theo severity |
| `make feedback` | Đồng bộ nhãn review → tập ML |
| `make ml-retrain` | Huấn luyện lại Isolation Forest |

### Truy cập nhanh

| Lệnh | Tác dụng |
|---|---|
| `make pg` | psql tới PostgreSQL |
| `make ch` | clickhouse-client |
| `make shell-collector` | Shell trong container event-collector |
| `make shell-spark` | pyspark REPL |
| `make airflow` | In URL + tài khoản Airflow |

### Setup

| Lệnh | Tác dụng |
|---|---|
| `make init-minio` | Tạo 3 bucket (gameguard-bronze/silver/gold) |
| `make setup-kafka` | Tạo 6 topic với partition đúng |
| `make migrate` | Áp dụng migration schema (`002_alerting.sql`) |

> `make migrate` cần chạy khi database **đã có dữ liệu** — `init.sql` chỉ chạy lần đầu
> khi container Postgres khởi tạo.

---

## 13. Xử lý sự cố thường gặp

### Container không khởi động

```bash
make ps                                    # xem trạng thái
docker compose logs <service-name> --tail 50
```

### Kafka lỗi `NoBrokersAvailable`

```bash
make ps                       # đợi kafka healthy
make setup-kafka              # tạo lại topic
docker compose restart kafka
```

### Spark job bị kill (exit code 137 = OOM)

```bash
# 1. Tăng RAM cho driver
docker compose run --rm silver-transform \
  /opt/spark/bin/spark-submit --driver-memory 3g \
  jobs/bronze_to_silver.py --date 2026-12-06

# 2. Nếu vẫn OOM — gộp file Parquet nhỏ trước
docker compose run --rm silver-transform \
  python jobs/consolidate_bronze.py --date 2026-12-06
```

**Nguyên nhân thường gặp:** đọc quá nhiều partition cùng lúc. Luôn truyền `--date`.

### Spark báo `403 Forbidden` khi đọc MinIO

Credential S3A bị ghi đè bởi giá trị rỗng trong `Dockerfile`. Đã sửa bằng cách để
`StorageSettings` là nguồn duy nhất — nếu gặp lại, kiểm tra `CMD` trong
`services/*/Dockerfile` không có `--conf spark.hadoop.fs.s3a.access.key`.

### Spark báo `400 Bad Request` khi đọc Silver

Thư mục Silver bị lẫn file Delta (`_delta_log/`) cũ. Xoá sạch lớp Silver và rebuild
bằng batch `overwrite` thuần Parquet.

### Postgres báo `duplicate key value violates unique constraint`

Gold từng chạy bằng chế độ `append`. Đã chuyển sang ghi idempotent — nếu gặp lại,
kiểm tra có 2 container Gold đang chạy đồng thời không:

```bash
docker compose ps | grep gold
```

### Airflow task bị `queued` mãi không chạy

```bash
docker compose ps airflow-scheduler airflow-worker
docker compose logs airflow-scheduler --tail 50
docker compose restart airflow-scheduler airflow-worker
```

### Dashboard trắng / lỗi kết nối

```bash
curl -s http://localhost:8002/health    # observability còn sống?
docker compose logs dashboard --tail 30
```

### Port đã bị chiếm

```bash
lsof -i :8000 -i :8001 -i :8002 -i :8501
# đổi port trong docker-compose.yml rồi: make restart
```

---

## 14. Vệ sinh & dọn dẹp

### Dừng hệ thống nhưng giữ dữ liệu

```bash
make down
```

### Xoá toàn bộ (cả dữ liệu)

```bash
make clean      # ⚠️ mất hết event, feature, case, feedback
```

### Xoá riêng dữ liệu data lake

```bash
docker compose exec minio mc rm --recursive --force local/gameguard-bronze
docker compose exec minio mc rm --recursive --force local/gameguard-silver
docker compose exec minio mc rm --recursive --force local/gameguard-gold
```

### Xoá dữ liệu trong PostgreSQL (giữ schema)

```bash
make pg
TRUNCATE fact_match_player, fact_player_daily, fact_player_rolling,
         fact_alert, fact_case, ml_feedback;
```

### Xoá topic Kafka

```bash
docker compose exec kafka kafka-topics --bootstrap-server localhost:9092 \
  --delete --topic game.events.raw
make setup-kafka    # tạo lại
```

### Dọn image Docker cũ

```bash
docker system prune -f
docker image prune -f
```

---

## Phụ lục — Tham chiếu nhanh

### Chuỗi curl cho một vòng tròn đầy đủ

```bash
# 1. Gửi event
curl -X POST http://localhost:8000/api/v1/events \
  -H "Content-Type: application/json" \
  -d '{"event_id":"evt_x001","event_type":"combat","schema_version":2,
       "player_id":"P001","match_id":"M1","event_time":"2026-12-06T10:00:00Z",
       "game_version":"1.4.2","server_id":"SEA-17",
       "payload":{"weapon":"awp","headshot":true,"outcome":"kill"}}'

# 2. Chạy pipeline
make bronze && make silver && make gold && make detect

# 3. Xem cảnh báo
make alerts

# 4. Xem dashboard
open http://localhost:8501
```

### Lệnh kiểm tra sức khoẻ toàn diện

```bash
for s in "8000 event-collector" "8001 case-management" "8002 observability"; do
  set -- $s
  printf "%-20s " "$2"
  curl -s -m 5 "http://localhost:$1/health" | head -c 60
  echo
done
echo ""
docker compose ps --format "table {{.Service}}\t{{.Status}}"
```

### Tài liệu liên quan

| Tài liệu | Nội dung |
|---|---|
| [`project_overview.md`](project_overview.md) | Bài toán, kiến trúc, vai trò từng tool, mục tiêu, test |
| [`runbook.md`](runbook.md) | Xử lý sự cố vận hành chi tiết |
| [`architecture.md`](architecture.md) | Sơ đồ kiến trúc, data flow |
| [`data_dictionary.md`](data_dictionary.md) | Mô tả cột mọi bảng Silver/Gold |
| [`api.md`](api.md) | Đặc tả REST API |
| [`database.md`](database.md) | Schema database |
| [`event_taxonomy.md`](event_taxonomy.md) | Phân loại event & JSON schema |
| [`workflow.md`](workflow.md) | DAG & quy trình vận hành |
| [`benchmark.md`](benchmark.md) | Mẫu báo cáo benchmark |
| [`coding_convention.md`](coding_convention.md) | Quy ước viết code |
