# Benchmark & Đánh giá chất lượng phát hiện — GameGuard

> Tài liệu này tổng hợp **hai** nhóm phép đo của dự án:
> 1. **Benchmark hiệu năng** — throughput, latency, storage footprint (`scripts/benchmark.sh`)
> 2. **Đánh giá chất lượng phát hiện** — precision / recall / FPR (`scripts/evaluate_detection.py`)
>
> Toàn bộ số liệu đo trên **máy dev** với dữ liệu **synthetic**.
> Đây là số đo tham khảo định hướng, **không phải SLA production**.

---

## 1. Benchmark hiệu năng

### Cách chạy

```bash
# Full suite (10.000 events, 20 luồng song song)
bash scripts/benchmark.sh

# Tuỳ chọn
bash scripts/benchmark.sh --events 50000 --concurrency 30
bash scripts/benchmark.sh --batch-size 100
```

Báo cáo JSON được ghi vào `reports/benchmark_<timestamp>.json`.

### Kết quả đo được

| Chỉ số | Giá trị | Ghi chú |
|--------|---------|---------|
| **Throughput ingestion** | **392 events/sec** | REST `/api/v1/events/batch` → Kafka |
| Accept rate | 100.00% | 10.000/10.000 event hợp lệ |
| Reject rate | 0.00% | Không event nào bị từ chối |
| Latency p50 | 2.512 ms | Trên batch 50 event |
| Latency p95 | 2.696 ms | |
| Latency p99 | 2.726 ms | |
| Latency max | 2.824 ms | |
| Batch size | 50 events/request | |
| Concurrency | 20 luồng | |

### Dung lượng lưu trữ

| Tầng | Dung lượng | Số object |
|------|-----------|----------|
| MinIO `gameguard-bronze` | 32.3 MiB | 547 |
| MinIO `gameguard-silver` | 64.0 KiB | 8 |
| MinIO `gameguard-gold` | 167.1 MiB | 11.336 |
| PostgreSQL `gameguard_gold` | 13 MB | — |
| ClickHouse `gameguard_olap` | 0.00 B | chưa nạp dữ liệu |

### Phát hiện hiệu năng đã sửa

Benchmark phát hiện một bottleneck thật trong code production:

**Vấn đề:** `KafkaClient.send_event()` gọi `future.get(timeout=10)` — chặn chờ
ack của broker sau **mỗi event**. Endpoint batch gửi event tuần tự nên thời gian
chờ nhân tuyến tính theo số event.

| | Trước | Sau | Cải thiện |
|---|-------|-----|-----------|
| Throughput | 33 events/sec | **392 events/sec** | **12×** |
| Latency p50 | 14.908 ms | 2.512 ms | 5.9× |
| Latency p95 | 17.006 ms | 2.696 ms | 6.3× |
| Latency max | 20.632 ms | 2.824 ms | 7.3× |

**Cách sửa:** thêm `KafkaClient.send_batch()` và `send_batch_multi_topic()` —
enqueue toàn bộ event trước rồi `flush()` **một lần cuối**, tận dụng
`linger_ms` + `batch_size` của producer. Endpoint `/api/v1/events/batch` của
`event_collector` chuyển sang dùng đường này.

> Chi tiết: `shared/gameguard_common/kafka.py`, `services/event_collector/app/api/routes.py`

### Quy mô dữ liệu trong warehouse

| Bảng | Số dòng |
|------|---------|
| `fact_anomaly` | 224 |
| `fact_player_rolling` | 3 |
| `fact_match_player` | 1 |
| `fact_player_daily` | 1 |
| `dim_player` / `dim_match` / `dim_server` / `dim_game_version` | 1 mỗi bảng |
| `fact_alert` | 0 |
| `fact_case` | 0 |

> Số dòng thấp vì stack đang chạy ở trạng thái "đã bootstrap xong nhưng chưa
> chạy full pipeline" — DAG chạy đầy đủ sẽ điền các bảng này.

---

## 2. Đánh giá chất lượng phát hiện

### Cách chạy

```bash
python3 scripts/evaluate_detection.py \
  --players-per-cohort 300 --seed 42 \
  --json-out reports/detection_eval.json \
  --markdown-out docs/detection_evaluation.md
```

### Methodology

Script sinh 5 cohort synthetic và chạy **đầy đủ tầng tín hiệu** của pipeline
production — không chỉ rule:

| # | Tầng tín hiệu | Nguồn code | Đóng góp vào `risk_score` |
|---|---------------|-----------|---------------------------|
| 1 | Statistical (z-score / percentile vs peer baseline) | `detectors/statistical.py` | `weight_statistical_anomaly` |
| 2 | Domain rules (6 quy tắc) | `detectors/rules.py` | `weight_rule_anomaly` |
| 3 | Advanced multi-signal (aimbot/wallhack/smurf) | `detectors/advanced.py` | → behavioral bucket |
| 4 | Behavioral consistency | mô phỏng | `weight_behavioral_consistency` |
| 5 | Persistence (lặp lại qua nhiều match) | mô phỏng | `weight_persistence` |
| 6 | Contextual evidence | mô phỏng | `weight_contextual_evidence` |
| 7 | ML (IsolationForest) | `detectors/ml.py` | `weight_ml_anomaly` |

Sau đó hợp nhất qua `RiskScorer.compute_risk_score()` — đúng công thức
production — rồi đối chiếu với ground truth.

**Cohort:**

| Cohort | Archetype | Ground truth | Vai trò |
|--------|-----------|--------------|--------|
| `normal` | normal | negative | Nhóm đối chứng chính |
| `casual` | casual | negative | Người chơi ít chơi |
| `dormant` | dormant | negative | Người chơi không hoạt động |
| `high_skill` | high_skill | negative | **False-positive khó nhất** — kỹ năng cao hợp lệ |
| `cheater` | anomalous | **positive** | Hành vi gian lận |

Peer-group baseline xây từ 200 mẫu cohort `normal` (đủ ngưỡng tối thiểu cho
z-score có hiệu lực).

### Kết quả chính (300 người/cohort, seed 42, threshold 0.60)

| Metric | Value |
|--------|-------|
| **Precision** | **0.7353** |
| **Recall** | **1.0000** |
| **F1** | **0.8475** |
| **FPR** | **0.0900** |
| Specificity | 0.9100 |
| Accuracy | 0.9280 |

### Theo cohort

| Cohort | Players | Flagged | Flag rate | Mean risk | Max risk |
|--------|---------|---------|-----------|-----------|----------|
| `normal` | 300 | 0 | 0.0% | 0.0890 | 0.2583 |
| `casual` | 300 | 0 | 0.0% | 0.0418 | 0.0887 |
| `dormant` | 300 | 0 | 0.0% | 0.0349 | 0.1369 |
| `high_skill` | 300 | 108 | **36.0%** | 0.5042 | 0.7223 |
| `cheater` | 300 | **300** | **100.0%** | 0.8398 | 0.8753 |

### Đường cong Precision/Recall theo ngưỡng

| Threshold | Precision | Recall | F1 | FPR | TP | FP |
|-----------|-----------|--------|-----|-----|----|----|
| 0.20 | 0.5051 | 1.0000 | 0.6711 | 0.2450 | 300 | 294 |
| 0.30 | 0.5396 | 1.0000 | 0.7009 | 0.2133 | 300 | 256 |
| 0.40 | 0.5576 | 1.0000 | 0.7160 | 0.1983 | 300 | 238 |
| 0.50 | 0.6098 | 1.0000 | 0.7576 | 0.1600 | 300 | 192 |
| **0.60** (mặc định) | 0.7353 | 1.0000 | 0.8475 | 0.0900 | 300 | 108 |
| **0.70** (tối ưu) | **0.8646** | 1.0000 | **0.9274** | **0.0392** | 300 | 47 |
| 0.80 | 1.0000 | 0.8400 | 0.9130 | 0.0000 | 252 | 0 |

**Ngưỡng tối ưu (max F1): `0.70`** → precision 0.8646, recall 1.0000,
F1 0.9274, FPR 0.0392.

### Diễn giải

- **Recall = 1.0** — không bỏ sót cheater nào trong cohort đánh giá. Đây là
  yêu cầu then chốt: một hệ thống trượt "miss" làm tỉ lệ gian lận tăng.
- **Precision = 0.735 @ 0.60** — có nghĩa ~26% cảnh báo là người chơi bình
  thường bị gắn cờ nhầm. Ở ngưỡng 0.70, tỉ lệ này giảm còn ~13.5%.
- **FPR = 0.09 @ 0.60 / 0.039 @ 0.70** — toàn bộ FP đến từ cohort
  `high_skill`. Đây là **điểm cần biết**: hệ thống phân biệt rất tốt giữa
  "gian lận" và "chơi bình thường", nhưng chưa tách được "gian lận" khỏi
  "kỹ năng rất cao". Đây là đánh đổi có chủ ý: ưu tiên không bỏ sót.
- Ngưỡng mặc định `review_queue_threshold = 0.60` **rất nhạy** (recall 1.0,
  FPR 9%). Ngưỡng `0.70` cho F1 tốt hơn 8 điểm và FPR thấp hơn 2.3×.

### Tín hiệu kích hoạt nhiều nhất

| Cohort | Tín hiệu top |
|--------|-------------|
| `cheater` | `accuracy_zscore` (300), `headshot_rate_zscore` (297), `kills_zscore` (291) |
| `high_skill` | `unusual_kd_spike` (174), `kills_zscore` (124), `kd_ratio_zscore` (111) |
| `normal` | `unusual_kd_spike` (7) — dưới ngưỡng, không gắn cờ |

### Giới hạn

1. **Dữ liệu synthetic.** Archetype `anomalous` được thiết kế để rõ ràng:
   accuracy 0.72, headshot 0.65, K/D 25/1. Cheater thực tế tinh vi hơn nhiều,
   nên recall trên dữ liệu thật **sẽ thấp hơn**.
2. **Baseline là peer-group giả định.** Trong pipeline thật, baseline dựng từ
   lịch sử Silver theo skill tier / game mode / region / platform. Ở đây dùng
   cohort `normal` làm đại diện — đơn giản hơn baseline production.
3. **Chưa có ML trong đường chạy.** `ml_signal` là `None` vì không có model
   `IsolationForest` được huấn luyện sẵn trong môi trường đo. Với model đã
   huấn luyện, `weight_ml_anomaly` sẽ nâng recall ở các trường hợp mà rule
   và z-score không đủ.
4. **Một match / một người chơi.** Pipeline thật còn có persistence và
   contextual từ lịch sử nhiều match.

### Kết luận

Hệ thống đạt **recall 1.0** trên tập đánh giá và **F1 0.93** ở ngưỡng 0.70 —
đủ để đưa vào vòng đời điều tra với con người trong loop. Đây là hệ thống
**phát hiện bất thường và tạo case điều tra**, không phải bộ phân loại tự
động kết luận gian lận: quyết định cuối luôn thuộc về con người qua vòng đời
`DETECTED → TRIAGED → CONFIRMED_ABNORMAL / FALSE_POSITIVE`.

---

## 3. Tái lập toàn bộ

```bash
# 1. Bật stack
docker compose up -d

# 2. Benchmark hiệu năng
bash scripts/benchmark.sh --events 10000 --concurrency 20

# 3. Đánh giá chất lượng phát hiện
python3 scripts/evaluate_detection.py \
  --players-per-cohort 300 --seed 42 \
  --json-out reports/detection_eval.json \
  --markdown-out docs/detection_evaluation.md

# 4. Vẽ lại sơ đồ kiến trúc (bản vector dự phòng)
python3 scripts/generate_architecture_diagram.py --force
bash scripts/render_diagram_png.sh
```

> 📌 Sơ đồ chính đang nhúng trong README là
> `image-end-end/end-to-end(artrituech).png` (bản vector tương ứng:
> `image-end-end/gameguard_end_to_end_flow.svg`). Script ở bước 4 tạo bản
> dự phòng — dùng `--out` nếu muốn xuất ra file khác.
