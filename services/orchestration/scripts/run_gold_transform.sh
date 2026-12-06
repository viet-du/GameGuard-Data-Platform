#!/usr/bin/env bash
#
# Wrapper invoked by the Airflow gold-build tasks.
#
# Spawns the ``gameguarddataplatform-gold-model:latest`` container,
# truncates the gold warehouse tables (the loader is append-only and
# idempotency wasn't implemented), then runs the silver-to-gold Spark job
# with env vars forwarded from the Airflow worker.
#
# We truncate the warehouse via a one-off ``psql`` invocation rather than
# ``docker compose exec`` because the airflow image does not ship with
# the docker compose CLI plugin.

set -euo pipefail

# Ngày cần xử lý, truyền từ Airflow task ({{ ds }}).
DATE="${1:-}"

echo "[run_gold_transform] truncating gold warehouse tables"

POSTGRES_HOST="${POSTGRES_HOST:-postgres}"
POSTGRES_PORT="${POSTGRES_PORT:-5432}"
POSTGRES_DB="${POSTGRES_DB:-gameguard_gold}"
POSTGRES_USER="${POSTGRES_USER:-gameguard}"
POSTGRES_PASSWORD="${POSTGRES_PASSWORD:-gameguard123}"

docker run --rm \
    --network gameguarddataplatform_gameguard-net \
    -e "PGPASSWORD=${POSTGRES_PASSWORD}" \
    postgres:15-alpine \
    psql -h "${POSTGRES_HOST}" -p "${POSTGRES_PORT}" \
         -U "${POSTGRES_USER}" -d "${POSTGRES_DB}" \
         -c "TRUNCATE dim_player, dim_match, dim_game_version, dim_server, \
              fact_match_player, fact_player_daily, fact_player_rolling \
              RESTART IDENTITY CASCADE;"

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
    -e "POSTGRES_HOST=${POSTGRES_HOST}" \
    -e "POSTGRES_PORT=${POSTGRES_PORT}" \
    -e "POSTGRES_DB=${POSTGRES_DB}" \
    -e "POSTGRES_USER=${POSTGRES_USER}" \
    -e "POSTGRES_PASSWORD=${POSTGRES_PASSWORD}" \
    -e "SPARK_DRIVER_MEMORY=${SPARK_DRIVER_MEMORY:-3g}" \
    -e "SPARK_DRIVER_MAX_RESULT_SIZE=${SPARK_DRIVER_MAX_RESULT_SIZE:-1g}" \
    gameguarddataplatform-gold-model:latest \
    sh -c "exec /opt/spark/bin/spark-submit \
        --driver-memory \${SPARK_DRIVER_MEMORY:-3g} \
        --conf spark.driver.maxResultSize=\${SPARK_DRIVER_MAX_RESULT_SIZE:-1g} \
        --conf spark.driver.extraClassPath=/opt/spark/jars/postgresql-42.7.1.jar \
        jobs/silver_to_gold.py ${DATE:+--date "$DATE"}"