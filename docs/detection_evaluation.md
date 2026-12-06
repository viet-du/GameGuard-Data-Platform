# Đánh giá chất lượng phát hiện — GameGuard

> Tự động sinh bởi `scripts/evaluate_detection.py`. Toàn bộ telemetry là **synthetic**.

## Tham số đánh giá

- Cohort size: **300** người/cohort × 5 cohort
- Random seed: `42`
- Ngưỡng `risk_score`: `0.6` (`review_queue_threshold`)
- Peer-group baseline: 200 mẫu từ cohort `normal`

## Confusion Matrix (cheater vs. toàn bộ non-cheater)

| Metric | Value |
|--------|-------|
| True Positive (cheater bị bắt) | 300 |
| False Negative (cheater bị lọt) | 0 |
| False Positive (normal bị báo động) | 108 |
| True Negative (normal bỏ qua) | 1092 |
| **Precision** | **0.7353** |
| **Recall** | **1.0000** |
| **F1** | **0.8475** |
| **FPR** | **0.0900** |
| Specificity | 0.9100 |
| Accuracy | 0.9280 |

## Theo cohort

| Cohort | Ground truth | Players | Flagged | Flag rate | Mean risk | Max risk |
|--------|--------------|---------|---------|-----------|------------|----------|
| `normal` | normal | 300 | 0 | 0.0% | 0.1110 | 0.5556 |
| `casual` | normal | 300 | 0 | 0.0% | 0.0415 | 0.1433 |
| `dormant` | normal | 300 | 0 | 0.0% | 0.0349 | 0.1369 |
| `high_skill` | normal | 300 | 108 | 36.0% | 0.5042 | 0.7223 |
| `cheater` | cheater | 300 | 300 | 100.0% | 0.8398 | 0.8753 |

## Đường cong Precision / Recall theo ngưỡng

| Threshold | Precision | Recall | F1 | FPR | TP | FP |
|-----------|-----------|--------|-----|-----|----|----|
| 0.20 | 0.5051 | 1.0000 | 0.6711 | 0.2450 | 300 | 294 |
| 0.30 | 0.5396 | 1.0000 | 0.7009 | 0.2133 | 300 | 256 |
| 0.40 | 0.5576 | 1.0000 | 0.7160 | 0.1983 | 300 | 238 |
| 0.50 | 0.6098 | 1.0000 | 0.7576 | 0.1600 | 300 | 192 |
| 0.60 | 0.7353 | 1.0000 | 0.8475 | 0.0900 | 300 | 108 |
| 0.70 | 0.8646 | 1.0000 | 0.9274 | 0.0392 | 300 | 47 |
| 0.80 | 1.0000 | 0.8400 | 0.9130 | 0.0000 | 252 | 0 |
| 0.90 | 0.0000 | 0.0000 | 0.0000 | 0.0000 | 0 | 0 |
| 1.00 | 0.0000 | 0.0000 | 0.0000 | 0.0000 | 0 | 0 |
| 1.10 | 0.0000 | 0.0000 | 0.0000 | 0.0000 | 0 | 0 |
| 1.20 | 0.0000 | 0.0000 | 0.0000 | 0.0000 | 0 | 0 |
| 1.30 | 0.0000 | 0.0000 | 0.0000 | 0.0000 | 0 | 0 |
| 1.40 | 0.0000 | 0.0000 | 0.0000 | 0.0000 | 0 | 0 |
| 1.50 | 0.0000 | 0.0000 | 0.0000 | 0.0000 | 0 | 0 |
| 1.60 | 0.0000 | 0.0000 | 0.0000 | 0.0000 | 0 | 0 |
| 1.70 | 0.0000 | 0.0000 | 0.0000 | 0.0000 | 0 | 0 |
| 1.80 | 0.0000 | 0.0000 | 0.0000 | 0.0000 | 0 | 0 |
| 1.90 | 0.0000 | 0.0000 | 0.0000 | 0.0000 | 0 | 0 |

**Ngưỡng tối ưu (max F1): `0.70`** → precision 0.8646, recall 1.0000, F1 0.9274, FPR 0.0392.

## Cách tái lập

```bash
python3 scripts/evaluate_detection.py \
  --players-per-cohort 300 --seed 42 \
  --json-out reports/detection_eval.json \
  --markdown-out docs/detection_evaluation.md
```

## Diễn giải

- **Recall** = phần cheater thật bị hệ thống gắn cờ.
- **Precision** = phần cảnh báo thực sự là cheater (giảm FP → ít case rác cho reviewer).
- **FPR** = tỉ lệ người chơi bình thường bị báo động nhầm (giảm FPR → không làm mất niềm tin người chơi).
- Cohort `high_skill` là **false-positive khó nhất**: kỹ năng cao hợp lệ nhưng có thể giống hành vi gian lận — tỉ lệ gắn cờ ở cohort này phản ánh khả năng phân biệt của hệ thống.

## Lưu ý

Đây là hệ thống **phát hiện bất thường và tạo case điều tra**, không phải bộ phân loại tự động kết luận gian lận. Quyết định cuối cùng luôn thuộc về con người qua vòng đời `DETECTED → TRIAGED → CONFIRMED_ABNORMAL / FALSE_POSITIVE`.
