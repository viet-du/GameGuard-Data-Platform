#!/usr/bin/env bash
#
# Wrapper invoked by the Airflow `refresh_ml_model` task.
#
# Syncs reviewer decisions from the case-management workflow into the
# labelled feedback table (ml_feedback) so the Isolation Forest can learn
# from confirmed cheaters and dismissed false positives.
#
# All needed Python modules live inside the image (``/app``), so no host
# bind mounts are required — only network access and env vars.

set -euo pipefail

docker run --rm \
    --network gameguarddataplatform_gameguard-net \
    -e "MINIO_ENDPOINT=${MINIO_ENDPOINT:-minio:9000}" \
    -e "MINIO_ACCESS_KEY=${MINIO_ACCESS_KEY:-minioadmin}" \
    -e "MINIO_SECRET_KEY=${MINIO_SECRET_KEY:-minioadmin}" \
    -e "AWS_ACCESS_KEY_ID=${AWS_ACCESS_KEY_ID:-$MINIO_ACCESS_KEY}" \
    -e "AWS_SECRET_ACCESS_KEY=${AWS_SECRET_ACCESS_KEY:-$MINIO_SECRET_KEY}" \
    -e "POSTGRES_HOST=${POSTGRES_HOST:-postgres}" \
    -e "POSTGRES_PORT=${POSTGRES_PORT:-5432}" \
    -e "POSTGRES_DB=${POSTGRES_DB:-gameguard_gold}" \
    -e "POSTGRES_USER=${POSTGRES_USER:-gameguard}" \
    -e "POSTGRES_PASSWORD=${POSTGRES_PASSWORD:-gameguard123}" \
    -e "ML__ENABLE_ML_SIGNAL=${ML__ENABLE_ML_SIGNAL:-true}" \
    -e "ML__MIN_TRAINING_SAMPLES=${ML__MIN_TRAINING_SAMPLES:-20}" \
    gameguarddataplatform-detection-engine:latest \
    python /app/detection_engine/batch/retrain_model.py
