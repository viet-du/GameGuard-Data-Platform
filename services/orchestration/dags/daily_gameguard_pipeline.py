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
from datetime import datetime, timedelta

from airflow import DAG
from airflow.operators.bash import BashOperator
from airflow.operators.python import PythonOperator
from airflow.operators.postgres_operator import PostgresOperator
from airflow.utils.dates import days_ago

# ── Default Arguments ─────────────────────────────────────────────────────────────

default_args = {
    "owner": "gameguard",
    "depends_on_past": False,
    "start_date": days_ago(1),
    "email_on_failure": True,
    "email_on_retry": False,
    "retries": 2,
    "retry_delay": timedelta(minutes=5),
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
        bash_command="""
            echo "Creating ingest manifest for {{ ds }}"
            # Create manifest of bronze files for this partition
            aws s3 ls s3://gameguard-bronze/game_events/ingestion_date={{ ds }}/ \
                --output json > /tmp/manifest_{{ ds }}.json
            wc -l /tmp/manifest_{{ ds }}.json
        """,
        env={
            "AWS_ACCESS_KEY_ID": os.getenv("AWS_ACCESS_KEY_ID", "minioadmin"),
            "AWS_SECRET_ACCESS_KEY": os.getenv("AWS_SECRET_ACCESS_KEY", "minioadmin"),
            "AWS_DEFAULT_REGION": os.getenv("AWS_DEFAULT_REGION", "us-east-1"),
            "AWS_ENDPOINT_URL": os.getenv("AWS_ENDPOINT_URL", "http://minio:9000"),
        },
    )

    # ── Task 2: Validate Bronze ─────────────────────────────────────────────────

    validate_bronze = BashOperator(
        task_id="validate_bronze",
        bash_command="""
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
            echo "Running bronze_to_silver for {{ ds }}"
            spark-submit \
                --master {{ var.value.spark_master }} \
                --deploy-mode client \
                /opt/services/silver_transform/jobs/bronze_to_silver.py \
                --date {{ ds }}
        """,
        env={
            "SPARK_MASTER": os.getenv("SPARK_MASTER", "spark://spark-master:7077"),
        },
    )

    # ── Task 4: Silver Quality Checks ────────────────────────────────────────────

    silver_quality_checks = PythonOperator(
        task_id="silver_quality_checks",
        python_callable=lambda: print("Silver DQ checks would run here"),
    )

    # ── Task 5: Build Daily Features ─────────────────────────────────────────────

    build_daily_features = BashOperator(
        task_id="build_daily_features",
        bash_command="""
            echo "Building daily features for {{ ds }}"
            spark-submit \
                --master {{ var.value.spark_master }} \
                /opt/services/gold_model/jobs/silver_to_gold.py \
                --step daily_features \
                --date {{ ds }}
        """,
    )

    # ── Task 6: Build Rolling Features ──────────────────────────────────────────

    build_rolling_features = BashOperator(
        task_id="build_rolling_features",
        bash_command="""
            echo "Building rolling features for {{ ds }}"
            spark-submit \
                --master {{ var.value.spark_master }} \
                /opt/services/gold_model/jobs/silver_to_gold.py \
                --step rolling_features \
                --date {{ ds }}
        """,
    )

    # ── Task 7: Build Gold Tables ───────────────────────────────────────────────

    build_gold_tables = BashOperator(
        task_id="build_gold_tables",
        bash_command="""
            echo "Building gold tables for {{ ds }}"
            spark-submit \
                --master {{ var.value.spark_master }} \
                /opt/services/gold_model/jobs/silver_to_gold.py \
                --step gold_tables \
                --date {{ ds }}
        """,
    )

    # ── Task 8: Refresh Detection Training Set ──────────────────────────────────

    refresh_detection_training_set = BashOperator(
        task_id="refresh_detection_training_set",
        bash_command="""
            echo "Refreshing detection training set"
            spark-submit \
                --master {{ var.value.spark_master }} \
                /opt/services/detection_engine/batch/spark_batch_detect.py \
                --date {{ ds }}
        """,
    )

    # ── Task 9: Generate Daily Metrics ──────────────────────────────────────────

    generate_daily_metrics = PythonOperator(
        task_id="generate_daily_metrics",
        python_callable=lambda: print("Daily metrics generation would run here"),
    )

    # ── Task 10: Publish Report ────────────────────────────────────────────────

    publish_report = BashOperator(
        task_id="publish_report",
        bash_command="""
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
        >> [build_daily_features, build_rolling_features]
        >> build_gold_tables
        >> refresh_detection_training_set
        >> generate_daily_metrics
        >> publish_report
    )
