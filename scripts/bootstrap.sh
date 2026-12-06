#!/bin/bash
# Bootstrap script for GameGuard Data Platform
# Initializes MinIO buckets and Kafka topics, then starts services

set -e

SCRIPT_DIR="$(cd "$(dirname "$0")" && pwd)"
PROJECT_DIR="$(dirname "$SCRIPT_DIR")"

echo "=== GameGuard Data Platform Bootstrap ==="
echo ""

# Check Docker
if ! command -v docker &> /dev/null; then
    echo "ERROR: Docker is not installed"
    exit 1
fi

if ! command -v docker compose &> /dev/null; then
    echo "ERROR: Docker Compose is not installed"
    exit 1
fi

echo "✓ Docker and Docker Compose found"

# Fetch Spark helper JARs (S3A / Kafka / PostgreSQL).
# The AWS SDK bundle is >100MB so it is not committed — download it here.
echo ""
echo "=== Fetching Spark JARs ==="
bash "$SCRIPT_DIR/fetch_spark_jars.sh" || {
    echo "WARNING: Không tải được Spark JARs — pipeline Spark có thể chưa chạy được"
}

# Start infrastructure services first
echo ""
echo "=== Starting infrastructure services ==="
cd "$PROJECT_DIR"
docker compose up -d zookeeper kafka postgres clickhouse minio redis

# Wait for Kafka to be ready
echo ""
echo "Waiting for Kafka to be ready..."
for i in {1..30}; do
    if docker compose exec kafka kafka-broker-api-versions --bootstrap-server localhost:9092 &>/dev/null; then
        echo "✓ Kafka is ready"
        break
    fi
    echo "  Waiting... ($i/30)"
    sleep 2
done

# Initialize Kafka topics
echo ""
echo "=== Creating Kafka topics ==="
make setup-kafka || true

# Initialize MinIO buckets
echo ""
echo "=== Creating MinIO buckets ==="
make init-minio || true

# Start remaining services
echo ""
echo "=== Starting application services ==="
docker compose up -d

echo ""
echo "=== Bootstrap complete ==="
echo ""
echo "Service URLs:"
echo "  Event Collector:  http://localhost:8000"
echo "  Case Management: http://localhost:8001"
echo "  Observability:    http://localhost:8002"
echo "  Airflow:          http://localhost:8080 (admin/admin123)"
echo "  Grafana:          http://localhost:3000 (admin/admin123)"
echo "  MinIO Console:    http://localhost:9001 (minioadmin/minioadmin)"
echo ""
