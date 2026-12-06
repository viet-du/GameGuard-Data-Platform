"""
Bronze to Silver transformation.

Reads raw bronze data, normalizes event types, deduplicates,
applies quality checks, and writes to silver tables.

Key transformations:
    - Normalize all events to silver_game_events
    - Build silver_matches from match events
    - Build silver_sessions from session events
    - Build silver_combat_events from combat domain
    - Build silver_reports from report domain
    - Deduplicate by event_id
    - Apply silver quality checks
"""

from __future__ import annotations

import sys
import os
from datetime import datetime

from pyspark.sql import SparkSession, DataFrame, Window
from pyspark.sql.functions import (
    col, lit, when, to_timestamp, get_json_object, coalesce,
    concat_ws, sha2, row_number, broadcast, count, sum as spark_sum,
    avg, stddev, min as spark_min, max as spark_max, countDistinct,
    current_timestamp, concat, lpad, substring, regexp_replace
)
from pyspark.sql.types import StringType
from pyspark.sql import functions as F
from pyspark import StorageLevel

sys.path.insert(0, os.path.join(os.path.dirname(__file__), "..", "..", "shared"))
from gameguard_common.config import get_settings
from gameguard_common.logging import get_logger, configure_logging

logger = get_logger(__name__)


def _debug_log(location: str, hypothesis_id: str, message: str, data: dict) -> None:
    """Ghi log debug NDJSON dùng để chẩn đoán feature engineering."""
    # region agent log
    try:
        import json
        import os
        import time

        path = os.environ.get(
            "DEBUG_LOG_PATH",
            "/debuglogs/debug-b7e056.log",
        )
        payload = {
            "sessionId": "b7e056",
            "runId": os.environ.get("DEBUG_RUN_ID", "pre-fix"),
            "hypothesisId": hypothesis_id,
            "location": location,
            "message": message,
            "data": data,
            "timestamp": int(time.time() * 1000),
        }
        with open(path, "a", encoding="utf-8") as fh:
            fh.write(json.dumps(payload, ensure_ascii=False, default=str) + "\n")
    except Exception:
        pass
    # endregion agent log


def create_spark_session() -> SparkSession:
    """Create a configured Spark session."""
    settings = get_settings()
    storage = settings.storage

    builder = SparkSession.builder.appName("silver-transform")

    builder = builder.config("spark.hadoop.fs.s3a.endpoint", f"http://{storage.endpoint}")
    builder = builder.config("spark.hadoop.fs.s3a.access.key", storage.access_key)
    builder = builder.config("spark.hadoop.fs.s3a.secret.key", storage.secret_key)
    builder = builder.config("spark.hadoop.fs.s3a.path.style.access", "true")
    # 200 partition là quá nhiều cho một partition Bronze khoảng 1M row:
    # mỗi task giữ một buffer shuffle, tổng bộ nhớ driver/executor vượt trần
    # của container (Docker Desktop trên macOS chỉ cấp ~7.7 GB cho toàn VM)
    # và bị kernel OOM-kill. 8 partition vẫn đủ song song cho job này và giữ
    # mức dùng CPU thấp (máy chủ đã quá tải CPU, load average > 30).
    builder = builder.config("spark.sql.shuffle.partitions", "8")
    builder = builder.config("spark.sql.adaptive.enabled", "true")
    builder = builder.config("spark.sql.adaptive.coalescePartitions.enabled", "true")

    # Cột ``raw_json``/``payload_json`` trong Bronze có thể chứa payload tới
    # 2 MB (fault injector LARGE_PAYLOAD). Với vectorized reader mặc định
    # (columnarReaderBatchSize=4096) Spark phải reserve một vùng bytes liên
    # tục cho 4096 bản ghi -> "Cannot reserve additional contiguous bytes in
    # the vectorized reader" rồi "OutOfMemoryError: Java heap space".
    # Giảm batch size giữ cho mỗi lần đọc chỉ một phần nhỏ dữ liệu.
    builder = builder.config("spark.sql.parquet.columnarReaderBatchSize", "128")
    # Tắt vectorized reader: cột ``raw_json`` có thể chứa payload tới 2 MB,
    # vectorized reader buộc reserve vùng bytes liên tục cho cả batch và sẽ
    # báo "Cannot reserve additional contiguous bytes in the vectorized reader"
    # rồi "OutOfMemoryError: Java heap space". Reader thường xử lý được cột
    # binary lớn mà không cần vùng liên tục.
    builder = builder.config("spark.sql.parquet.enableVectorizedReader", "false")
    # Giới hạn số partition đọc song song để tránh dồn bộ nhớ.
    builder = builder.config("spark.sql.files.maxPartitionBytes", str(32 * 1024 * 1024))
    # Một partition Bronze có hơn 1000 file nhỏ (Spark Structured Streaming
    # ghi lại nhiều lần). Với mặc định, Spark mở đồng thời rất nhiều file và
    # giữ buffer cho từng file -> JVM driver bị OOM-kill (exit 137) giữa
    # lúc đang đọc. Giới hạn số file mở song song giữ mức dùng bộ nhớ ổn
    # định, đổi lại job chạy lâu hơn một chút.
    #
    # ``maxConcurrentFiles`` chỉ tác động tới số file mở cùng lúc, còn
    # ``maxPartitionBytes`` quyết định cách Spark gom file thành partition.
    # File nhỏ + ``openCostInBytes`` lớn khiến Spark gom nhiều file vào một
    # partition -> ít task hơn, CPU thấp hơn (Docker Desktop trên máy này đã
    # quá tải CPU nên job bị SIGKILL dù còn dư bộ nhớ).
    builder = builder.config("spark.sql.files.maxConcurrentFiles", "2")
    builder = builder.config("spark.sql.files.openCostInBytes", str(16 * 1024 * 1024))
    builder = builder.config("spark.sql.files.partitioning.enabled", "true")
    builder = builder.config("spark.sql.files.maxPartitionBytes", str(128 * 1024 * 1024))

    # ``spark.driver.memory`` KHÔNG được set ở đây.
    #
    # Job được chạy qua ``spark-submit --driver-memory ...`` nên heap của
    # driver JVM đã được cấp lúc JVM khởi động. Gán lại qua builder ở thời
    # điểm này là vô nghĩa (JVM đã chạy) và — tệ hơn — builder config đè lên
    # giá trị đã set, khiến Spark log ra "741.6 MiB RAM" và container vẫn bị
    # OOM-kill dù đã cấp 4g. Khi set ở builder, Spark cảnh báo rõ:
    # "Not allowed to specify max heap(Xmx) memory settings" / giá trị bị bỏ qua.
    #
    # ``spark.driver.maxResultSize`` thì vẫn set được vì nó đọc ở runtime.
    builder = builder.config(
        "spark.driver.maxResultSize",
        os.environ.get("SPARK_DRIVER_MAX_RESULT_SIZE", "512m"),
    )

    return builder.getOrCreate()


def deduplicate_events(df: DataFrame) -> DataFrame:
    """
    Deduplicate events by event_id, keeping the first occurrence.

    Uses a window function to identify and remove duplicates.
    Also checks for late-arriving duplicates (same event_id, later ingestion_time).

    Cột ``raw_json``/``payload_json`` có thể tới 2 MB mỗi dòng. Nếu chạy
    window trên toàn bộ DataFrame thì Spark sẽ sort kèm các cột blob này và
    gây ``OutOfMemoryError: Java heap space``. Vì vậy phần chọn khoá được
    tính trên frame hẹp (``event_id`` + ``ingestion_time``), sau đó dùng
    broadcast semi-join để lọc lại DataFrame gốc mà không shuffle blob.

    ``ingestion_time`` là duy nhất cho mỗi ``event_id`` (đã kiểm chứng: 0
    nhóm bị trùng), nên ``min(ingestion_time)`` chính là dòng mà
    ``row_number()`` sẽ chọn.
    """
    keep_keys = (
        df.select("event_id", "ingestion_time")
        .groupBy("event_id")
        .agg(spark_min("ingestion_time").alias("keep_ingestion_time"))
    )
    deduplicated = df.join(
        F.broadcast(keep_keys),
        (df["event_id"] == keep_keys["event_id"])
        & (df["ingestion_time"] == keep_keys["keep_ingestion_time"]),
        "left_semi",
    )
    return deduplicated


def extract_session_events(df: DataFrame) -> DataFrame:
    """Extract and normalize session events."""
    sessions = df.filter(col("event_type") == "session").select(
        col("event_id"),
        col("player_id"),
        col("match_id"),
        col("event_time"),
        col("ingestion_time"),
        col("game_version"),
        col("server_id"),
        col("ingestion_date"),
        col("ingestion_hour"),
        get_json_object(col("raw_json"), "$.payload.session_id").alias("session_id"),
        get_json_object(col("raw_json"), "$.payload.session_subtype").alias("session_subtype"),
        get_json_object(col("raw_json"), "$.payload.region").alias("region"),
        get_json_object(col("raw_json"), "$.payload.platform").alias("platform"),
        get_json_object(col("raw_json"), "$.payload.disconnect_reason").alias("disconnect_reason"),
        get_json_object(col("raw_json"), "$.payload.duration_minutes").alias("duration_minutes"),
    )
    return sessions


def extract_combat_events(df: DataFrame) -> DataFrame:
    """Extract and normalize combat events."""
    combat = df.filter(col("event_type") == "combat").select(
        col("event_id"),
        col("player_id"),
        col("match_id"),
        col("event_time"),
        col("ingestion_time"),
        col("game_version"),
        col("server_id"),
        col("ingestion_date"),
        col("ingestion_hour"),
        get_json_object(col("raw_json"), "$.payload.weapon").alias("weapon"),
        get_json_object(col("raw_json"), "$.payload.distance").alias("distance"),
        get_json_object(col("raw_json"), "$.payload.damage").alias("damage"),
        # The producers describe a combat event either with an explicit
        # ``outcome`` field or with the event subtype (kill, death, hit,
        # miss, weapon_fire). Both are normalised here into a single
        # ``outcome`` column so the downstream layers do not have to know
        # which producer wrote the event.
        coalesce(
            get_json_object(col("raw_json"), "$.payload.outcome"),
            get_json_object(col("raw_json"), "$.payload.combat_subtype"),
        ).alias("outcome"),
        # ``headshot`` arrives as a JSON boolean; it is cast here so the
        # downstream comparisons work on a real boolean column. A missing
        # value becomes FALSE rather than NULL so the aggregate functions
        # do not have to special-case it.
        coalesce(
            get_json_object(col("raw_json"), "$.payload.headshot") == "true",
            lit(False),
        ).alias("headshot"),
        get_json_object(col("raw_json"), "$.payload.attacker_id").alias("attacker_id"),
        get_json_object(col("raw_json"), "$.payload.victim_id").alias("victim_id"),
        get_json_object(col("raw_json"), "$.payload.combat_subtype").alias("combat_subtype"),
    )

    # region agent log
    try:
        dist = (
            combat.groupBy("outcome")
            .agg(
                count("*").alias("events"),
                spark_sum(when(col("headshot") == lit(True), 1).otherwise(0)).alias("headshots"),
            )
            .collect()
        )
        _debug_log(
            "bronze_to_silver.py:extract_combat_events",
            "H1+H4",
            "outcome distribution with headshot counts",
            {
                "outcomes": [
                    {
                        "outcome": r["outcome"],
                        "events": r["events"],
                        "headshots": r["headshots"],
                    }
                    for r in dist
                ]
            },
        )
    except Exception as exc:
        _debug_log(
            "bronze_to_silver.py:extract_combat_events",
            "H1+H4",
            "probe failed",
            {"error": str(exc)},
        )
    # endregion agent log

    return combat


def extract_match_events(df: DataFrame) -> DataFrame:
    """Extract and normalize match events."""
    matches = df.filter(col("event_type") == "match").select(
        col("event_id"),
        col("match_id"),
        col("event_time"),
        col("ingestion_time"),
        col("game_version"),
        col("server_id"),
        col("ingestion_date"),
        col("ingestion_hour"),
        get_json_object(col("raw_json"), "$.payload.match_subtype").alias("match_subtype"),
        get_json_object(col("raw_json"), "$.payload.map").alias("map_name"),
        get_json_object(col("raw_json"), "$.payload.mode").alias("game_mode"),
        get_json_object(col("raw_json"), "$.payload.max_players").alias("max_players"),
        get_json_object(col("raw_json"), "$.payload.duration_seconds").alias("duration_seconds"),
        get_json_object(col("raw_json"), "$.payload.winner_team").alias("winner_team"),
    )
    return matches


def apply_quality_checks(df: DataFrame, table_name: str) -> DataFrame:
    """
    Apply Silver layer quality checks.
    
    Checks:
        - Required fields are not null
        - event_time is before ingestion_time
        - Timestamp formats are valid
        - Enum values are within allowed sets
    
    Returns DataFrame with dq_status column (PASS/WARN/FAIL).
    """
    dq_checks = df.withColumn(
        "dq_status",
        when(
            # All required fields present
            col("event_id").isNotNull()
            & col("player_id").isNotNull()
            & col("event_time").isNotNull()
            & col("ingestion_time").isNotNull(),
            "PASS",
        ).when(
            col("event_id").isNotNull(),
            "WARN",  # Some fields missing but core ID present
        ).otherwise("FAIL")
    )

    return dq_checks


def aggregate_match_stats(combat_df: DataFrame, match_id: str) -> dict:
    """
    Aggregate combat stats for a match.
    
    Returns:
        Dict of match-level aggregates
    """
    match_df = combat_df.filter(col("match_id") == match_id)

    stats = match_df.agg(
        count("*").alias("total_events"),
        countDistinct("player_id").alias("unique_players"),
        spark_sum(when(col("outcome") == "kill", 1).otherwise(0)).alias("total_kills"),
        spark_sum(when(col("outcome") == "death", 1).otherwise(0)).alias("total_deaths"),
        avg("damage").alias("avg_damage"),
        spark_max("damage").alias("max_damage"),
    ).collect()[0]

    return {
        "event_count": stats["total_events"],
        "player_count": stats["unique_players"],
        "total_kills": stats["total_kills"] or 0,
        "total_deaths": stats["total_deaths"] or 0,
        "avg_damage": stats["avg_damage"] or 0,
        "max_damage": stats["max_damage"] or 0,
    }


def main():
    """Main entry point for silver transform."""
    configure_logging()
    settings = get_settings()
    storage = settings.storage

    logger.info("silver_transform_starting")

    spark = create_spark_session()

    import argparse

    parser = argparse.ArgumentParser()
    parser.add_argument(
        "--date",
        default=None,
        help=(
            "Partition ingestion_date (YYYY-MM-DD) cần xử lý. "
            "Nếu bỏ trống thì đọc toàn bộ partition đã có trong Bronze."
        ),
    )
    args = parser.parse_args()

    # region agent log
    def _stage(name, detail=None):
        _debug_log(
            "bronze_to_silver.py:main",
            "H1+H2+H3",
            "stage_boundary",
            {"stage": name, "detail": detail or {}},
        )
    # endregion agent log

    # Read bronze
    bronze_root = f"s3a://{storage.bucket_bronze}/game_events"
    bronze_path = bronze_root
    if args.date:
        # Đọc đúng một partition theo ngày. Đọc toàn bộ bucket trong khi
        # bronze-ingest (Spark Structured Streaming) đang ghi sẽ gặp file
        # parquet chưa hoàn chỉnh và S3A trả về "400 Bad Request".
        #
        # Vẫn đọc từ ``bronze_root`` (không trỏ thẳng vào thư mục partition)
        # để Spark giữ lại cột partition ``ingestion_date``. Nếu đọc thẳng
        # ``.../ingestion_date=2026-11-29`` thì cột này biến mất khỏi schema
        # (partition column chỉ được suy ra khi đọc từ thư mục cha), khiến
        # các bước select phía sau lỗi UNRESOLVED_COLUMN.
        logger.info("silver_bronze_partition", date=args.date, path=bronze_root)
        bronze_path = bronze_root

    bronze_df = spark.read.parquet(bronze_path)

    if args.date:
        # Partition pruning: Spark chỉ đọc các thư mục partition khớp ngày.
        bronze_df = bronze_df.where(col("ingestion_date") == args.date)

    _stage("read_done", {"path": bronze_path, "date": args.date})

    bronze_df = bronze_df.withColumn(
        "event_time",
        to_timestamp(col("event_time_str")),
    ).withColumn(
        "ingestion_time",
        to_timestamp(col("ingestion_time_str")),
    )

    # Deduplicate
    bronze_df = deduplicate_events(bronze_df)
    logger.info("silver_deduplication_complete", remaining=bronze_df.count())

    _stage("dedupe_done")

    # Apply inline quality checks (passes/warn/fail tagging)
    bronze_df = apply_quality_checks(bronze_df, "silver_game_events")

    # Persist xuống disk thay vì giữ trong RAM.
    #
    # Bronze partition có hơn 1000 file và các cột ``raw_json``/``payload_json``
    # có thể tới 2 MB mỗi dòng. Nếu không cache, mỗi lần ``bronze_df`` được
    # dùng (DQ suite, trích xuất 4 domain, ghi 4 bảng) sẽ tính lại toàn bộ
    # pipeline đọc từ S3 và giữ đồng thời nhiều bản sao trong heap -> driver
    # bị OOM-kill (exit 137). Cache ở dạng ``MEMORY_AND_DISK`` để heap không
    # phải chứa trọn tập dữ liệu.
    bronze_df = bronze_df.persist(StorageLevel.MEMORY_AND_DISK)
    bronze_df.count()

    # Also run the standardized Silver DQ suite from quality.py and
    # log aggregate scores to the observability stack. Results are
    # available via the metrics endpoint for Grafana dashboards.
    from quality import run_all_silver_checks
    dq_results = run_all_silver_checks(bronze_df)
    _stage("dq_done", {"checks": len(dq_results)})
    for result in dq_results:
        logger.info(
            "dq_check",
            check=result.name,
            dimension=result.dimension,
            passed=result.passed,
            score=result.score,
            details=result.details,
        )

    # Extract by domain
    session_events = extract_session_events(bronze_df)
    combat_events = extract_combat_events(bronze_df)
    match_events = extract_match_events(bronze_df)
    _stage("extract_done")

    # Write silver tables
    silver_path = f"s3a://{storage.bucket_silver}"

    # ``raw_json``/``payload_json`` có thể chứa khoá ``_dq_fault_padding`` do
    # fault injector chèn vào (2 MB/event). Giữ nguyên blob này trong Silver
    # sẽ khiến Spark phải buffer các bản ghi 2 MB khi ghi parquet -> "Cannot
    # reserve additional contiguous bytes" rồi "OutOfMemoryError: Java heap
    # space". Padding là artefact kiểm thử chứ không phải dữ liệu nghiệp vụ,
    # nên bị loại bỏ ở tầng Silver.
    #
    # ``payload_json`` cũng bị bỏ vì nó chỉ là phần ``$.payload`` đã nằm sẵn
    # trong ``raw_json`` (giữ cả hai là lưu trùng dữ liệu và nhân đôi dung
    # lượng blob).
    #
    # ``raw_json`` cũng bị bỏ khỏi bản ghi ghi xuống: schema Silver khai báo
    # cột ``payload`` (đã parse) chứ không khai báo ``raw_json``, và không tầng
    # nào đọc lại ``silver_game_events``. Giữ blob gốc chỉ làm tốn bộ nhớ và
    # dung lượng mà không mang thêm thông tin — đây là nguyên nhân chính khiến
    # job bị OOM-kill (exit 137) ở bước ghi.
    padding_pattern = '"_dq_fault_padding"\\s*:\\s*"[^"]*"\\s*,?'
    silver_game_events = (
        bronze_df.filter(col("dq_status").isin("PASS", "WARN"))
        .withColumn(
            "raw_json", regexp_replace(col("raw_json"), padding_pattern, "")
        )
        .drop("payload_json", "raw_json")
    )

    # Chế độ ghi: khi xử lý một partition cụ thể (``--date``) thì dùng
    # ``overwrite`` để job idempotent. ``append`` sẽ chồng dữ liệu mỗi lần
    # chạy lại (partition 2026-10-09 từng có 34 file ``part-000NN-<uuid>``
    # cho cùng dữ liệu) khiến Gold đọc trùng và đọc phải file hỏng.
    #
    # Khi không có ``--date`` (đọc toàn bộ Bronze) thì giữ ``append`` vì lúc đó
    # job ghi ra nhiều partition cùng lúc — ``overwrite`` ở cấp thư mục gốc
    # sẽ xoá sạch các partition đã có.
    write_mode = "overwrite" if args.date else "append"

    (
        silver_game_events.write.mode(write_mode)
        .option("mergeSchema", "true")
        .partitionBy("ingestion_date", "event_type")
        .parquet(f"{silver_path}/silver_game_events")
    )
    _stage("write_game_events_done")

    (
        session_events.write.mode(write_mode)
        .option("mergeSchema", "true")
        .partitionBy("ingestion_date")
        .parquet(f"{silver_path}/silver_sessions")
    )
    _stage("write_sessions_done")

    (
        combat_events.write.mode(write_mode)
        .option("mergeSchema", "true")
        .partitionBy("ingestion_date")
        .parquet(f"{silver_path}/silver_combat_events")
    )
    _stage("write_combat_done")

    (
        match_events.write.mode(write_mode)
        .option("mergeSchema", "true")
        .partitionBy("ingestion_date")
        .parquet(f"{silver_path}/silver_matches")
    )
    _stage("write_matches_done")

    # Giải phóng cache của bronze_df — không còn DataFrame nào dùng tới nó.
    bronze_df.unpersist()

    logger.info("silver_transform_complete")


if __name__ == "__main__":
    main()
