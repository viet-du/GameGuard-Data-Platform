#!/usr/bin/env bash
#
# Wrapper invoked by the Airflow `refresh_detection_training_set` task.
#
# Runs the Spark batch detection script for a given partition date. All
# needed Python modules live inside the image (``/app``), so no host
# bind mounts are required — only network access and env vars.

set -euo pipefail

DATE="${1:-}"
if [[ -z "$DATE" ]]; then
    echo "Usage: $0 YYYY-MM-DD" >&2
    exit 2
fi

docker run --rm \
    --network gameguarddataplatform_gameguard-net \
    --memory "${SPARK_JOB_MEMORY:-6g}" \
    --memory-swap "${SPARK_JOB_MEMORY_SWAP:-8g}" \
    -e "MINIO_ENDPOINT=${MINIO_ENDPOINT:-minio:9000}" \
    -e "MINIO_ACCESS_KEY=${MINIO_ACCESS_KEY:-minioadmin}" \
    -e "MINIO_SECRET_KEY=${MINIO_SECRET_KEY:-minioadmin}" \
    -e "MINIO_BUCKET_BRONZE=${MINIO_BUCKET_BRONZE:-gameguard-bronze}" \
    -e "MINIO_BUCKET_SILVER=${MINIO_BUCKET_SILVER:-gameguard-silver}" \
    -e "MINIO_BUCKET_GOLD=${MINIO_BUCKET_GOLD:-gameguard-gold}" \
    -e "MINIO_REGION=${MINIO_REGION:-us-east-1}" \
    -e "AWS_ACCESS_KEY_ID=${AWS_ACCESS_KEY_ID:-$MINIO_ACCESS_KEY}" \
    -e "AWS_SECRET_ACCESS_KEY=${AWS_SECRET_ACCESS_KEY:-$MINIO_SECRET_KEY}" \
    -e "AWS_DEFAULT_REGION=${AWS_DEFAULT_REGION:-us-east-1}" \
    -e "AWS_ENDPOINT_URL=${AWS_ENDPOINT_URL:-http://minio:9000}" \
    -e "POSTGRES_HOST=${POSTGRES_HOST:-postgres}" \
    -e "POSTGRES_PORT=${POSTGRES_PORT:-5432}" \
    -e "POSTGRES_DB=${POSTGRES_DB:-gameguard_gold}" \
    -e "POSTGRES_USER=${POSTGRES_USER:-gameguard}" \
    -e "POSTGRES_PASSWORD=${POSTGRES_PASSWORD:-gameguard123}" \
    -e "CLICKHOUSE_HOST=${CLICKHOUSE_HOST:-clickhouse}" \
    -e "CLICKHOUSE_PORT=${CLICKHOUSE_PORT:-8123}" \
    -e "CLICKHOUSE_DATABASE=${CLICKHOUSE_DATABASE:-gameguard_olap}" \
    -e "CLICKHOUSE_USER=${CLICKHOUSE_USER:-gameguard}" \
    -e "CLICKHOUSE_PASSWORD=${CLICKHOUSE_PASSWORD:-gameguard123}" \
    -e "SPARK_DRIVER_MEMORY=${SPARK_DRIVER_MEMORY:-3g}" \
    -e "SPARK_DRIVER_MAX_RESULT_SIZE=${SPARK_DRIVER_MAX_RESULT_SIZE:-1g}" \
    gameguarddataplatform-detection-engine:latest \
    sh -c "exec /opt/spark/bin/spark-submit \
        --driver-memory \${SPARK_DRIVER_MEMORY:-3g} \
        --conf spark.driver.maxResultSize=\${SPARK_DRIVER_MAX_RESULT_SIZE:-1g} \
        /app/detection_engine/batch/spark_batch_detect.py --date '$DATE'"
