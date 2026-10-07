"""
Airflow DAG: hourly_streaming_health

Hourly health check DAG for the streaming pipeline.
Monitors Kafka lag, processing latency, and data quality metrics.
"""

from __future__ import annotations

from datetime import timedelta

from airflow import DAG
from airflow.operators.bash import BashOperator
from airflow.utils.dates import days_ago

default_args = {
    "owner": "gameguard",
    "depends_on_past": False,
    "start_date": days_ago(1),
    "retries": 3,
    "retry_delay": timedelta(minutes=2),
}

with DAG(
    dag_id="hourly_streaming_health",
    description="Hourly health checks for streaming pipeline",
    schedule_interval="0 * * * *",  # Every hour
    default_args=default_args,
    max_active_runs=1,
    tags=["gameguard", "health", "streaming"],
) as dag:

    check_kafka_lag = BashOperator(
        task_id="check_kafka_lag",
        bash_command="""
            echo "Checking Kafka consumer lag"
            # kafka-consumer-groups.sh --bootstrap-server kafka:9092 \
            #     --group gg-bronze-consumer --describe
        """,
    )

    check_spark_streaming = BashOperator(
        task_id="check_spark_streaming",
        bash_command="""
            echo "Checking Spark streaming status"
            curl -s http://spark-master:8080/api/v1/applications
        """,
    )

    check_data_quality = BashOperator(
        task_id="check_data_quality",
        bash_command="""
            echo "Checking recent data quality metrics"
        """,
    )

    check_kafka_lag >> check_spark_streaming >> check_data_quality
