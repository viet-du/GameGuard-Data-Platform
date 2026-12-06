#!/usr/bin/env bash
#
# Wrapper invoked by the Airflow `bronze_to_silver` task.
#
# Spawns the ``gameguarddataplatform-silver-transform:latest`` container
# with the docker compose network plus the relevant MINIO / Postgres
# environment variables forwarded from the Airflow worker. The job source
# is baked into the image so no host bind mount is required.

set -euo pipefail

# Ngày cần xử lý, truyền từ Airflow task ({{ ds }}).
DATE="${1:-}"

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
    -e "SPARK_DRIVER_MEMORY=${SPARK_DRIVER_MEMORY:-3g}" \
    -e "SPARK_DRIVER_MAX_RESULT_SIZE=${SPARK_DRIVER_MAX_RESULT_SIZE:-1g}" \
    gameguarddataplatform-silver-transform:latest \
    sh -c "exec /opt/spark/bin/spark-submit \
        --driver-memory \${SPARK_DRIVER_MEMORY:-3g} \
        --conf spark.driver.maxResultSize=\${SPARK_DRIVER_MAX_RESULT_SIZE:-1g} \
        jobs/bronze_to_silver.py ${DATE:+--date "$DATE"}"
