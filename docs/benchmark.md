# GameGuard Data Platform — Benchmark

> 📊 **Số đo thực tế đã chạy:** [`docs/benchmark_results.md`](benchmark_results.md)
> — throughput 392 events/sec, latency p95 2.7 ms, precision 0.865 / recall 1.000.
> File này mô tả **methodology** (kế hoạch đo). File kia là **kết quả đo được**.

## Benchmark Methodology

### Scale Tiers

| Tier | Events | Players | Matches | Purpose |
|---|---|---|---|---|
| Development | 1M | 1,000 | ~50,000 | Correctness validation |
| Integration | 10M | 5,000 | ~250,000 | Resource profiling |
| Stress | 100M | 20,000 | ~2,500,000 | Throughput benchmark |
| Stress+ | 500M | 50,000 | ~12,500,000 | Optional stress test |

### Key Metrics

#### Ingestion
- **Throughput**: Events/sec at Kafka producer
- **Latency**: Median and p99 event_time → ingestion_time
- **Error Rate**: Invalid events / total events

#### Storage
- **Write Throughput**: MB/sec to object storage
- **Read Throughput**: Query time for bronze/silver/gold
- **Compression**: Parquet compression ratio

#### Pipeline
- **Bronze Write Latency**: Kafka → S3
- **Silver Transform Time**: Bronze → Silver per partition
- **Gold Build Time**: Silver → Gold per day

#### Detection
- **Detection Latency**: Event time → score available
- **Precision/Recall**: vs. synthetic ground truth
- **False Positive Rate**: Cases flagged vs. ground truth normal

## Running Benchmarks

```bash
# Full benchmark suite
make benchmark

# Individual tiers
./scripts/gen_1m.sh
./scripts/gen_10m.sh
./scripts/gen_100m.sh

# Manual benchmark
python -m generator.main --scale 1m --rate 500 --output kafka
# Then run pipeline and measure timings
```

## Expected Results

### 1M Events (Development)
- Kafka throughput: ~5,000 events/sec sustained
- Bronze write: ~30 seconds
- Silver transform: ~2 minutes
- Gold build: ~3 minutes
- Detection latency: <30 seconds p50

### 10M Events (Integration)
- Kafka throughput: ~8,000 events/sec sustained
- Bronze write: ~5 minutes
- Silver transform: ~15 minutes
- Gold build: ~20 minutes
- Detection latency: <60 seconds p50

### 100M Events (Benchmark)
- Kafka throughput: ~10,000 events/sec sustained
- Bronze write: ~40 minutes
- Silver transform: ~2 hours
- Gold build: ~3 hours
- Detection latency: <120 seconds p50

## Capacity Planning

- **Bronze storage**: ~100 MB per 1M events (gzip Parquet)
- **Silver storage**: ~80 MB per 1M events
- **Gold storage**: ~20 MB per 1M events
- **PostgreSQL**: ~50 MB per 1M distinct players
- **ClickHouse**: ~30 MB per 1M anomaly records
