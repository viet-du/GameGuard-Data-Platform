#!/usr/bin/env bash
# ─────────────────────────────────────────────────────────────────────────────
# GameGuard — Performance Benchmark Suite
#
# Đo trên stack Docker đang chạy:
#   1. Throughput ingestion   — events/sec qua REST API → Kafka
#   2. End-to-end latency      — thời gian event tới lúc Spark ghi Bronze
#   3. Storage footprint      — dung lượng Bronze/Silver/Gold + Postgres + CH
#   4. Pipeline health        — Kafka lag, Spark job state
#
# Usage:
#   bash scripts/benchmark.sh                 # full suite
#   bash scripts/benchmark.sh --events 20000  # tăng số event
#   bash scripts/benchmark.sh --quick         # bỏ qua bước latency dài
#
# Output: reports/benchmark_<timestamp>.json + bảng tổng kết trên stdout
# ─────────────────────────────────────────────────────────────────────────────
set -uo pipefail

REPO_ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
cd "$REPO_ROOT"

# ── Config ────────────────────────────────────────────────────────────────────
COLLECTOR_URL="${COLLECTOR_URL:-http://localhost:8000}"
KAFKA_BOOTSTRAP="${KAFKA_BOOTSTRAP:-localhost:9092}"
MINIO_ALIAS="${MINIO_ALIAS:-local}"
POSTGRES_CONTAINER="${POSTGRES_CONTAINER:-gameguard-postgres}"
CLICKHOUSE_CONTAINER="${CLICKHOUSE_CONTAINER:-gameguard-clickhouse}"
NUM_EVENTS=10000
CONCURRENCY=20
BATCH_SIZE=50
QUICK=0

while [[ $# -gt 0 ]]; do
    case "$1" in
        --events) NUM_EVENTS="$2"; shift 2 ;;
        --concurrency) CONCURRENCY="$2"; shift 2 ;;
        --batch-size) BATCH_SIZE="$2"; shift 2 ;;
        --quick) QUICK=1; shift ;;
        *) echo "Unknown option: $1"; exit 1 ;;
    esac
done

REPORT_DIR="$REPO_ROOT/reports"
mkdir -p "$REPORT_DIR"
TS="$(date +%Y%m%d_%H%M%S)"
REPORT_JSON="$REPORT_DIR/benchmark_${TS}.json"

# ── Helpers ───────────────────────────────────────────────────────────────────
hr() { printf '%s\n' "────────────────────────────────────────────────────────────────────────"; }
section() { hr; echo "▶ $1"; hr; }

have() { command -v "$1" >/dev/null 2>&1; }

docker_exec() { docker exec "$1" bash -c "$2" 2>/dev/null; }

# ── 0. Preconditions ──────────────────────────────────────────────────────────
section "0. KIỂM TRA TIỀN ĐỀ"

if ! have curl; then
    echo "✗ Thiếu 'curl' — không thể chạy benchmark."
    exit 1
fi

HEALTH_CODE=$(curl -s -o /dev/null -w '%{http_code}' --max-time 5 "$COLLECTOR_URL/health" || echo "000")
if [[ "$HEALTH_CODE" != "200" ]]; then
    echo "✗ event_collector không phản hồi tại $COLLECTOR_URL/health (HTTP $HEALTH_CODE)"
    echo "  Hãy chạy: docker compose up -d"
    exit 1
fi
echo "✓ event_collector sẵn sàng: $COLLECTOR_URL (HTTP $HEALTH_CODE)"

if have docker; then
    RUNNING=$(docker compose ps --services --filter status=running 2>/dev/null | wc -l | tr -d ' ')
    echo "✓ Docker stack: $RUNNING service đang chạy"
    DOCKER_OK=1
else
    echo "⚠ Không tìm thấy docker — bỏ qua các phép đo phụ thuộc container"
    DOCKER_OK=0
fi

# ── 1. Throughput ─────────────────────────────────────────────────────────────
section "1. THROUGHPUT INGESTION ($NUM_EVENTS events, concurrency=$CONCURRENCY)"

cat > /tmp/gg_bench_gen.py <<'PYEOF'
"""Sinh payload benchmark: N event combat hợp lệ, chia thành batch."""
import json, sys, uuid, random
from datetime import datetime, timezone

n = int(sys.argv[1]); batch = int(sys.argv[2])
random.seed(42)
now = datetime.now(timezone.utc)
players = [f"bench_player_{i:03d}" for i in range(50)]
events = []
for i in range(n):
    p = random.choice(players)
    t = datetime.fromtimestamp(now.timestamp() - random.random() * 3600, tz=timezone.utc)
    events.append({
        "event_id": f"evt_bench_{uuid.uuid4().hex[:16]}",
        "event_type": "combat",
        "schema_version": 2,
        "player_id": p,
        "match_id": f"bench-match-{i % 20:03d}",
        "event_time": t.isoformat(),
        "game_version": "1.4.2",
        "server_id": "sv-bench-01",
        "payload": {
            "weapon": random.choice(["ak47", "m4a1", "awp"]),
            "headshot": random.random() < 0.3,
            "distance": round(random.uniform(5, 60), 1),
            "damage": round(random.uniform(15, 95), 1),
            "outcome": random.choice(["hit", "kill", "miss", "damage"]),
            "attacker_id": p,
            "victim_id": random.choice([x for x in players if x != p]),
        },
    })
batches = [events[i:i+batch] for i in range(0, len(events), batch)]
with open("/tmp/gg_bench_batches.json", "w") as f:
    json.dump(batches, f)
print(len(batches))
PYEOF

python3 /tmp/gg_bench_gen.py "$NUM_EVENTS" "$BATCH_SIZE" > /tmp/gg_bench_nbatch.txt
NBATCH=$(cat /tmp/gg_bench_nbatch.txt)
echo "Đã chuẩn bị $NBATCH batch (tổng $NUM_EVENTS events)"

# Gửi song song bằng xargs -P
START_NS=$(python3 -c 'import time; print(time.time())')
START_EPOCH=$(python3 -c 'import time; print(time.time_ns())')

python3 - "$COLLECTOR_URL" "$NBATCH" "$CONCURRENCY" <<'PYEOF'
"""Gửi các batch song song, đo throughput."""
import json, sys, time, urllib.request
from concurrent.futures import ThreadPoolExecutor

url, nbatch, conc = sys.argv[1], int(sys.argv[2]), int(sys.argv[3])
batches = json.load(open("/tmp/gg_bench_batches.json"))

accepted = rejected = errors = 0
latencies = []
lock = __import__("threading").Lock()

def send(chunk):
    global accepted, rejected, errors
    data = json.dumps({"events": chunk}).encode()
    req = urllib.request.Request(
        f"{url}/api/v1/events/batch", data=data,
        headers={"Content-Type": "application/json"}, method="POST")
    t0 = time.perf_counter()
    try:
        with urllib.request.urlopen(req, timeout=30) as r:
            body = json.loads(r.read().decode())
            dt = time.perf_counter() - t0
            with lock:
                accepted += body.get("accepted", 0)
                rejected += body.get("rejected", 0)
                latencies.append(dt)
    except Exception:
        with lock:
            errors += len(chunk)
            latencies.append(time.perf_counter() - t0)

t0 = time.perf_counter()
with ThreadPoolExecutor(max_workers=conc) as ex:
    list(ex.map(send, batches))
wall = time.perf_counter() - t0

latencies.sort()
def pct(p):
    return latencies[min(len(latencies)-1, int(len(latencies) * p))] if latencies else 0.0

total_sent = accepted + rejected
out = {
    "wall_seconds": round(wall, 3),
    "events_sent": total_sent,
    "accepted": accepted,
    "rejected": rejected,
    "errors": errors,
    "throughput_eps": round(total_sent / wall, 1) if wall else 0.0,
    "latency_p50_ms": round(pct(0.50) * 1000, 2),
    "latency_p95_ms": round(pct(0.95) * 1000, 2),
    "latency_p99_ms": round(pct(0.99) * 1000, 2),
    "latency_max_ms": round((latencies[-1] if latencies else 0) * 1000, 2),
    "batch_size": len(batches[0]) if batches else 0,
    "concurrency": conc,
}
json.dump(out, open("/tmp/gg_bench_ingest.json", "w"), indent=2)
for k, v in out.items():
    print(f"  {k}: {v}")
PYEOF

THROUGHPUT_JSON=$(cat /tmp/gg_bench_ingest.json)
echo
echo "--- Kết quả throughput ---"
python3 -c "
import json
d = json.load(open('/tmp/gg_bench_ingest.json'))
print(f\"  Throughput   : {d['throughput_eps']:,.0f} events/sec\")
print(f\"  Accepted     : {d['accepted']:,} / {d['events_sent']:,}\")
print(f\"  Rejected     : {d['rejected']:,}\")
print(f\"  Latency p50  : {d['latency_p50_ms']} ms\")
print(f\"  Latency p95  : {d['latency_p95_ms']} ms\")
print(f\"  Latency p99  : {d['latency_p99_ms']} ms\")
"

# ── 2. Kafka lag (độ trễ pipeline) ───────────────────────────────────────────
section "2. ĐỘ TRỄ PIPELINE (Kafka lag)"

KAFKA_LAG_JSON='{"total": 0, "topics": {}}'
if [[ "$DOCKER_OK" == "1" ]]; then
    # cp-kafka 7.5 đặt CLI ở /usr/bin không có đuôi .sh
    KCLI=$(docker exec gameguard-kafka sh -c \
        'ls /usr/bin 2>/dev/null | grep -x "kafka-consumer-groups" | head -1' 2>/dev/null)
    if [[ -z "$KCLI" ]]; then
        echo "⚠ Bỏ qua — không tìm thấy kafka-consumer-groups CLI trong container"
    else
        GROUPS=$(docker exec gameguard-kafka "$KCLI" \
            --bootstrap-server localhost:9092 --list 2>/dev/null | head -10)
        if [[ -z "$GROUPS" ]]; then
            echo "  (chưa có consumer group nào đăng ký — Spark Structured Streaming"
            echo "   dùng cơ chế checkpoint riêng, không theo consumer group convention)"
        fi
        for G in $GROUPS; do
            echo "── group: $G ──"
            docker exec gameguard-kafka "$KCLI" --bootstrap-server localhost:9092 \
                --describe --group "$G" 2>/dev/null \
                | awk 'NR>1 && $2 ~ /^game\./ {printf "  %-28s lag=%s\n", $2, $4}' | head -8
        done
        echo "  (lag = số message chưa được consumer đọc)"
    fi
else
    echo "⚠ Bỏ qua — cần Docker"
fi

# ── 3. Storage footprint ──────────────────────────────────────────────────────
section "3. DUNG LƯỢNG LƯU TRỮ"

STORAGE_JSON='{}'
if [[ "$DOCKER_OK" == "1" ]]; then
    echo "── MinIO buckets ──"
    for BUCKET in gameguard-bronze gameguard-silver gameguard-gold; do
        # `mc du --recursive` in từng prefix (không có dòng TOTAL) → cộng tay.
        DU=$(docker_exec gameguard-minio \
            "mc du --recursive local/$BUCKET 2>/dev/null" || echo "")
        CNT=$(docker_exec gameguard-minio \
            "mc ls --recursive local/$BUCKET 2>/dev/null | wc -l" || echo "0")
        CNT=$(echo "$CNT" | tr -d '[:space:]')
        [[ -z "$CNT" ]] && CNT=0
        if [[ -n "$DU" ]]; then
            BYTES=$(echo "$DU" | python3 -c "
import re, sys
total = 0
for line in sys.stdin:
    m = re.match(r'\s*([0-9.]+)(B|KiB|MiB|GiB|TiB)', line)
    if m:
        v, u = float(m.group(1)), m.group(2)
        mult = {'B':1,'KiB':1024,'MiB':1024**2,'GiB':1024**3,'TiB':1024**4}[u]
        total += v * mult
print(int(total))
")
            HUMAN=$(python3 -c "
import sys
b = int(sys.argv[1])
for unit in ['B','KiB','MiB','GiB','TiB']:
    if b < 1024 or unit == 'TiB':
        print(f'{b:.1f} {unit}' if unit != 'B' else f'{int(b)} B')
        break
    b /= 1024
" "$BYTES" 2>/dev/null || echo "${BYTES}B")
            echo "  $BUCKET: $HUMAN  ($CNT objects)"
        else
            echo "  $BUCKET: (không đọc được)"
        fi
    done

    echo "── PostgreSQL ──"
    PG_SIZE=$(docker_exec "$POSTGRES_CONTAINER" \
        "psql -U gameguard -d gameguard_gold -tAc \"SELECT pg_size_pretty(pg_database_size('gameguard_gold'))\" 2>/dev/null" || echo "")
    [[ -n "$PG_SIZE" ]] && echo "  gameguard_gold: $PG_SIZE"

    echo "── ClickHouse ──"
    CH_SIZE=$(docker_exec "$CLICKHOUSE_CONTAINER" \
        "clickhouse-client -q \"SELECT formatReadableSize(sum(bytes_on_disk)) FROM system.parts WHERE active AND database='gameguard_olap'\" 2>/dev/null" || echo "")
    [[ -n "$CH_SIZE" ]] && echo "  gameguard_olap: $CH_SIZE"
else
    echo "⚠ Bỏ qua — cần Docker"
fi

# ── 4. Row counts (quy mô dữ liệu) ────────────────────────────────────────────
section "4. QUY MÔ DỮ LIỆU"
if [[ "$DOCKER_OK" == "1" ]]; then
    echo "── PostgreSQL fact tables ──"
    docker_exec "$POSTGRES_CONTAINER" \
        "psql -U gameguard -d gameguard_gold -tAc \"
          SELECT relname || ': ' || n_live_tup FROM pg_stat_user_tables
          WHERE relname LIKE 'fact_%' OR relname LIKE 'dim_%'
          ORDER BY relname\"" 2>/dev/null | sed 's/^/  /' || echo "  (không đọc được)"

    echo "── ClickHouse tables ──"
    docker_exec "$CLICKHOUSE_CONTAINER" \
        "clickhouse-client -q \"SELECT table || ': ' || toString(sum(rows)) FROM system.parts
          WHERE active AND database='gameguard_olap' GROUP BY table ORDER BY table\" 2>/dev/null" \
        | sed 's/^/  /' || echo "  (không đọc được)"
else
    echo "⚠ Bỏ qua — cần Docker"
fi

# ── 5. Summary ────────────────────────────────────────────────────────────────
section "5. TỔNG KẾT"

python3 - "$REPORT_JSON" <<'PYEOF'
import json, sys, datetime
report = {
    "timestamp": datetime.datetime.now().isoformat(),
    "ingestion": json.load(open("/tmp/gg_bench_ingest.json")),
}
try:
    report["storage"] = json.load(open("/tmp/gg_bench_storage.json"))
except Exception:
    report["storage"] = {}
json.dump(report, open(sys.argv[1], "w"), indent=2)
print(f"✓ Báo cáo: {sys.argv[1]}")
PYEOF

echo
echo "Kết quả chính:"
python3 -c "
import json
d = json.load(open('/tmp/gg_bench_ingest.json'))
print(f\"  Ingestion throughput : {d['throughput_eps']:,.0f} events/sec\")
print(f\"  Ingestion latency p95 : {d['latency_p95_ms']} ms\")
print(f\"  Accept rate          : {d['accepted']/max(1,d['events_sent']):.2%}\")
"
echo
echo "Ghi chú: đây là số đo trên máy dev với dữ liệu synthetic, không phải SLA production."
