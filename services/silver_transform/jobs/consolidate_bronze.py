"""
Consolidate the Bronze layer into a single set of Parquet files per partition.

Why this exists
---------------
``bronze_ingest`` uses Spark Structured Streaming with a 30-second trigger.
Every micro-batch writes its own set of ``part-*.parquet`` files, so a single
``ingestion_date`` partition accumulates over a thousand small files. Reading
that partition back is extremely I/O and CPU heavy: on a machine whose Docker
Desktop VM is already CPU saturated, Spark gets SIGKILLed (exit 137) long
before it can finish.

Rewriting the partition into a handful of large files removes the fan-out
permanently. Run this once after a backfill; the streaming ingest keeps
appending new (small) files afterwards, and the next consolidation will fold
them in again.

Usage (from the host)::

    docker run --rm --network gameguarddataplatform_gameguard-net \
        -v "$PWD/services/silver_transform/jobs:/app/jobs" \
        -e MINIO_ENDPOINT=minio:9000 -e MINIO_ACCESS_KEY=minioadmin \
        -e MINIO_SECRET_KEY=minioadmin -e MINIO_BUCKET_BRONZE=gameguard-bronze \
        -e MINIO_REGION=us-east-1 \
        gameguarddataplatform-silver-transform:latest \
        sh -c "/opt/spark/bin/spark-submit --driver-memory 2g \
                jobs/consolidate_bronze.py --date 2026-11-29"
"""

from __future__ import annotations

import argparse
import logging
import os
import sys

from pyspark.sql import SparkSession
from pyspark.sql.functions import col

sys.path.insert(0, os.path.join(os.path.dirname(__file__), "..", "..", "shared"))

from gameguard_common.config import get_settings  # noqa: E402
from gameguard_common.logging import configure_logging, get_logger  # noqa: E402

logger = get_logger(__name__)


def create_spark_session(settings) -> SparkSession:
    storage = settings.storage
    builder = (
        SparkSession.builder.appName("consolidate-bronze")
        .config("spark.hadoop.fs.s3a.endpoint", f"http://{storage.endpoint}")
        .config("spark.hadoop.fs.s3a.access.key", storage.access_key)
        .config("spark.hadoop.fs.s3a.secret.key", storage.secret_key)
        .config("spark.hadoop.fs.s3a.path.style.access", "true")
        .config("spark.sql.shuffle.partitions", "8")
        .config("spark.sql.adaptive.enabled", "true")
        .config("spark.sql.adaptive.coalescePartitions.enabled", "true")
        # Gộp nhiều file nhỏ thành một partition lớn: đây chính là mục tiêu
        # của script này.
        .config("spark.sql.files.maxPartitionBytes", str(256 * 1024 * 1024))
        .config("spark.sql.files.openCostInBytes", str(64 * 1024 * 1024))
        .config("spark.sql.files.maxConcurrentFiles", "4")
    )
    return builder.getOrCreate()


def main() -> None:
    configure_logging()
    settings = get_settings()
    storage = settings.storage

    parser = argparse.ArgumentParser()
    parser.add_argument("--date", required=True, help="ingestion_date cần gộp")
    args = parser.parse_args()

    spark = create_spark_session(settings)

    root = f"s3a://{storage.bucket_bronze}/game_events"
    partition_path = f"{root}/ingestion_date={args.date}"

    logger.info("consolidate_bronze_start", date=args.date, path=partition_path)

    df = spark.read.parquet(root).where(col("ingestion_date") == args.date)

    files_before = len(df.inputFiles())
    rows = df.count()
    logger.info("consolidate_bronze_read", files=files_before, rows=rows)

    if files_before <= 4:
        logger.info("consolidate_bronze_skip", files=files_before)
        spark.stop()
        return

    # Ghi ra thư mục tạm rồi mới thay thế thư mục partition gốc. Ghi thẳng
    # vào partition cũ trong khi vẫn còn đọc nó sẽ tạo ra các tệp lẗn
    # chồng (Spark không tự dọn dẹp file cũ).
    staging_path = f"{root}/_consolidating/{args.date}"

    # Chỉ partition theo ``ingestion_hour``. Cột ``ingestion_date`` đã là
    # partition column của đường dẫn nguồn; nếu partition lại theo nó, Spark
    # tạo ra cấu trúc lồng nhau
    # ``ingestion_date=X/ingestion_date=X/...`` và việc đọc lại sẽ không
    # suy ra được cột partition.
    (
        df.coalesce(4)
        .write.mode("overwrite")
        .option("mergeSchema", "true")
        .partitionBy("ingestion_hour")
        .parquet(staging_path)
    )

    files_after = len(spark.read.parquet(staging_path).inputFiles())
    logger.info("consolidate_bronze_written", staging=staging_path, files=files_after)

    # Xác nhận số dòng khớp trước khi thay thế dữ liệu gốc.
    rows_after = spark.read.parquet(staging_path).count()
    if rows_after != rows:
        logger.error(
            "consolidate_bronze_row_mismatch",
            rows_before=rows,
            rows_after=rows_after,
        )
        spark.stop()
        raise SystemExit(1)

    logger.info("consolidate_bronze_swap_ready", date=args.date)

    # Việc đổi chỗ thư mục partition được thực hiện bằng move/delete từ
    # bên ngoài (xem Makefile / tài liệu vận hành), vì Spark không có API
    # đổi tên thư mục trên S3.
    spark.stop()


if __name__ == "__main__":
    main()
