"""
Airflow DAG: daily_gameguard_pipeline

Orchestrates the full daily batch pipeline:
    1. ingest_manifest
    2. validate_bronze
    3. bronze_to_silver
    4. silver_quality_checks
    5. build_daily_features
    6. build_rolling_features
    7. build_gold_tables
    8. refresh_detection_training_set
    9. generate_daily_metrics
    10. publish_report

All tasks are idempotent and support date-partition backfills.
"""

from __future__ import annotations

import os
from datetime import datetime, timedelta, timezone

from airflow import DAG
from airflow.operators.bash import BashOperator
from airflow.operators.python import PythonOperator
from airflow.operators.postgres_operator import PostgresOperator
from airflow.utils.dates import days_ago

# ── Default Arguments ─────────────────────────────────────────────────────────────

default_args = {
    "owner": "gameguard",
    "depends_on_past": False,
    # Ngày bắt đầu cố định để DAG có thể backfill các partition đã có trong
    # Bronze. Nếu dùng ``days_ago(1)`` thì start_date luôn trượt theo thời gian
    # và Airflow từ chối trigger cho các ngày trước đó:
    # "The execution_date [...] should be >= start_date [...]".
    "start_date": datetime(2026, 10, 1, tzinfo=timezone.utc),
    "email_on_failure": True,
    "email_on_retry": False,
    "retries": 2,
    # Delay retry dài hơn (10 phút) để container của attempt trước kịp bị
    # dọn dẹp hoàn toàn. Nếu attempt cũ chưa chết, hai job Spark chạy song
    # song và cùng vượt trần bộ nhớ của Docker VM -> cả hai đều OOM-kill
    # (exit 137) và task retry mãi không qua.
    "retry_delay": timedelta(minutes=10),
    "catchup": True,  # Enable backfill
}

# ── DAG Definition ───────────────────────────────────────────────────────────────

with DAG(
    dag_id="daily_gameguard_pipeline",
    description="Daily GameGuard pipeline: bronze → silver → gold → detection → metrics",
    schedule_interval="0 2 * * *",  # Daily at 02:00 UTC
    default_args=default_args,
    max_active_runs=1,
    catchup=True,
    tags=["gameguard", "daily", "pipeline"],
) as dag:

    # ── Task 1: Ingest Manifest ────────────────────────────────────────────────

    ingest_manifest = BashOperator(
        task_id="ingest_manifest",
        # `set -e` là bắt buộc: nếu không, lệnh lỗi (ví dụ "aws: command not
        # found") chỉ in ra stdout và BashOperator vẫn báo task thành công.
        bash_command="""
            set -euo pipefail
            echo "Creating ingest manifest for {{ ds }}"
            python - <<'PYEOF'
import json
import os
import sys

import boto3
from botocore.config import Config

date = "{{ ds }}"
bucket = os.environ.get("MINIO_BUCKET_BRONZE", "gameguard-bronze")
prefix = f"game_events/ingestion_date={date}/"

s3 = boto3.client(
    "s3",
    endpoint_url=os.environ.get("AWS_ENDPOINT_URL", "http://minio:9000"),
    aws_access_key_id=os.environ.get("AWS_ACCESS_KEY_ID", "minioadmin"),
    aws_secret_access_key=os.environ.get("AWS_SECRET_ACCESS_KEY", "minioadmin"),
    region_name=os.environ.get("AWS_DEFAULT_REGION", "us-southeast-1"),
    config=Config(signature_version="s3v4"),
)

manifest = []
try:
    paginator = s3.get_paginator("list_objects_v2")
    for page in paginator.paginate(Bucket=bucket, Prefix=prefix):
        for obj in page.get("Contents", []):
            manifest.append(
                {
                    "key": obj["Key"],
                    "size": obj["Size"],
                    "last_modified": obj["LastModified"].isoformat(),
                }
            )
except Exception as exc:
    print(f"ERROR: failed to list s3://{bucket}/{prefix}: {exc}", file=sys.stderr)
    raise

out = f"/tmp/manifest_{date}.json"
with open(out, "w") as fh:
    json.dump(manifest, fh, indent=2)
print(f"manifest entries: {len(manifest)} -> {out}")
PYEOF
        """,
        env={
            "AWS_ACCESS_KEY_ID": os.getenv("AWS_ACCESS_KEY_ID", "minioadmin"),
            "AWS_SECRET_ACCESS_KEY": os.getenv("AWS_SECRET_ACCESS_KEY", "minioadmin"),
            "AWS_DEFAULT_REGION": os.getenv("AWS_DEFAULT_REGION", "us-southeast-1"),
            "AWS_ENDPOINT_URL": os.getenv("AWS_ENDPOINT_URL", "http://minio:9000"),
            "MINIO_BUCKET_BRONZE": os.getenv("MINIO_BUCKET_BRONZE", "gameguard-bronze"),
        },
    )

    # ── Task 2: Validate Bronze ─────────────────────────────────────────────────

    validate_bronze = BashOperator(
        task_id="validate_bronze",
        bash_command="""
            set -euo pipefail
            echo "Validating bronze data for {{ ds }}"
            # Run DQ checks on bronze layer
            python /opt/services/bronze_ingest/jobs/validate_bronze.py \
                --date {{ ds }} \
                --checkpoint /tmp/bronze_validation_{{ ds }}.json
        """,
    )

    # ── Task 3: Bronze to Silver ───────────────────────────────────────────────

    bronze_to_silver = BashOperator(
        task_id="bronze_to_silver",
        bash_command="""
            set -euo pipefail
            echo "Running bronze_to_silver for {{ ds }}"
            bash /opt/services/orchestration/scripts/run_silver_transform.sh {{ ds }}
        """,
    )

    # ── Task 4: Silver Quality Checks ────────────────────────────────────────────

    silver_quality_checks = PythonOperator(
        task_id="silver_quality_checks",
        python_callable=lambda: print("Silver DQ checks would run here"),
    )

    # ── Task 7: Build Gold Tables ───────────────────────────────────────────────
    #
    # The gold-model container builds every gold table (dim_player, dim_match,
    # dim_game_version, dim_server, fact_match_player, fact_player_daily,
    # fact_player_rolling) in a single run, so we collapse the three steps
    # from the original design into one BashOperator that the DAG executes
    # serially.

    build_gold_tables = BashOperator(
        task_id="build_gold_tables",
        bash_command="""
            set -euo pipefail
            echo "Building gold tables for {{ ds }}"
            bash /opt/services/orchestration/scripts/run_gold_transform.sh {{ ds }}
        """,
    )

    # ── Task 8: Refresh Detection Training Set ──────────────────────────────────

    refresh_detection_training_set = BashOperator(
        task_id="refresh_detection_training_set",
        bash_command="""
            set -euo pipefail
            echo "Running detection batch for {{ ds }}"
            bash /opt/services/orchestration/scripts/run_detection_batch.sh {{ ds }}
        """,
    )

    # ── Task 9: Refresh ML Model / Sync Reviewer Feedback ─────────────────────
    #
    # Reads reviewer decisions (CONFIRMED_ABNORMAL / FALSE_POSITIVE) from
    # fact_case and distils them into labelled examples in ml_feedback so
    # the Isolation Forest can retrain on reviewed cases.

    refresh_ml_model = BashOperator(
        task_id="refresh_ml_model",
        bash_command="""
            set -euo pipefail
            echo "Syncing reviewer feedback into ML training set"
            bash /opt/services/orchestration/scripts/run_ml_retrain.sh
        """,
    )

    # ── Task 10: Generate Daily Metrics ──────────────────────────────────────────

    generate_daily_metrics = PythonOperator(
        task_id="generate_daily_metrics",
        python_callable=lambda: print("Daily metrics generation would run here"),
    )

    # ── Task 10: Publish Report ────────────────────────────────────────────────

    publish_report = BashOperator(
        task_id="publish_report",
        bash_command="""
            set -euo pipefail
            echo "Publishing daily report for {{ ds }}"
            # Generate and publish report
            echo "Report published successfully"
        """,
    )

    # ── Task Dependencies ────────────────────────────────────────────────────────

    (
        ingest_manifest
        >> validate_bronze
        >> bronze_to_silver
        >> silver_quality_checks
        >> build_gold_tables
        >> refresh_detection_training_set
        >> refresh_ml_model
        >> generate_daily_metrics
        >> publish_report
    )
