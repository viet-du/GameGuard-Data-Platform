"""
Spark Structured Streaming detection job.

Reads combat events from Kafka, computes per-player features over
a 5-minute tumbling window, applies the same detection logic as
the batch job (statistical + rule + advanced), and writes
real-time anomaly scores to ClickHouse.

Key design choices:
  - Tumbling window of 5 minutes (matches game match length)
  - 10-minute watermark (handles late events gracefully)
  - foreachBatch writer: applies full detection logic per window
  - ClickHouse table: anomaly_streaming_realtime
"""

from __future__ import annotations

import sys
import os
import json
from datetime import datetime, timezone

sys.path.insert(0, os.path.join(os.path.dirname(__file__), "..", "..", "shared"))

from pyspark.sql import SparkSession
from pyspark.sql.functions import (
    col, from_json, get_json_object, window, count, when, avg, max as spark_max,
    min as spark_min, to_timestamp, current_timestamp, sum as spark_sum,
)
from pyspark.sql.types import StructType, StructField, StringType, BooleanType, DoubleType

from gameguard_common.config import get_settings
from gameguard_common.logging import get_logger, configure_logging
from detection_engine.detectors.statistical import StatisticalDetector
from detection_engine.detectors.rules import DetectionRules
from detection_engine.detectors.advanced import (
    MADDetector, PercentileBoostDetector, MultiSignalAggregator,
)
from detection_engine.risk.scorer import RiskScorer

logger = get_logger(__name__)

# Schema for combat events from Kafka
COMBAT_SCHEMA = StructType([
    StructField("event_id", StringType()),
    StructField("event_type", StringType()),
    StructField("schema_version", StringType()),
    StructField("player_id", StringType()),
    StructField("match_id", StringType()),
    StructField("event_time", StringType()),
    StructField("weapon", StringType()),
    StructField("headshot", BooleanType()),
    StructField("distance", DoubleType()),
    StructField("damage", DoubleType()),
    StructField("outcome", StringType()),
    StructField("attacker_id", StringType()),
    StructField("victim_id", StringType()),
])


def create_spark_session() -> SparkSession:
    settings = get_settings()
    storage = settings.storage

    builder = SparkSession.builder.appName("streaming-detection")
    builder = builder.config("spark.hadoop.fs.s3a.endpoint", f"http://{storage.endpoint}")
    builder = builder.config("spark.hadoop.fs.s3a.access.key", storage.access_key)
    builder = builder.config("spark.hadoop.fs.s3a.secret.key", storage.secret_key)
    builder = builder.config("spark.hadoop.fs.s3a.path.style.access", "true")
    builder = builder.config("spark.sql.shuffle.partitions", "8")

    # ``spark.driver.memory`` KHÔNG được set ở đây: job chạy qua
    # ``spark-submit --driver-memory ...`` nên heap driver đã được cấp lúc JVM
    # khởi động. Gán lại qua builder ở thời điểm này bị bỏ qua và đè lên giá
    # trị đúng, khiến container vẫn bị OOM-kill dù đã cấp 4g.
    builder = builder.config(
        "spark.driver.maxResultSize",
        os.environ.get("SPARK_DRIVER_MAX_RESULT_SIZE", "512m"),
    )
    return builder.getOrCreate()


def compute_window_features(events_df):
    """Compute per-player per-window features from combat events."""
    return (
        events_df
        .withColumn("event_time", to_timestamp("event_time"))
        .withWatermark("event_time", "10 minutes")
        .groupBy(
            col("player_id"),
            window(col("event_time"), "5 minutes").alias("window"),
        )
        .agg(
            count("*").alias("combat_events"),
            count(when(col("outcome") == "kill", 1)).alias("kills"),
            count(when(col("outcome") == "death", 1)).alias("deaths"),
            count(when(col("outcome") == "hit", 1)).alias("hits"),
            count(when(col("outcome") == "miss", 1)).alias("misses"),
            count(when(col("headshot") == True, 1)).alias("headshots"),
            spark_sum("damage").alias("damage_dealt"),
            spark_max("damage").alias("max_damage"),
            avg("distance").alias("avg_distance"),
            # Mỗi trigger pull là một phát bắn — mẫu số đúng của accuracy.
            count(when(col("outcome") == "weapon_fire", 1)).alias("shots_fired"),
            # Số phát bắn trúng đích: cả "hit" lẫn "damage".
            count(when(col("outcome").isin("hit", "damage"), 1)).alias("shots_hit"),
            # Chỉ "kill" event mới mang ý nghĩa headshot gắn với một mạng.
            count(
                when((col("outcome") == "kill") & (col("headshot") == True), 1)
            ).alias("headshot_kills"),
        )
        .withColumn(
            "accuracy",
            when(col("shots_fired") > 0,
                 col("shots_hit") / col("shots_fired")).otherwise(0.0),
        )
        .withColumn(
            "kd_ratio",
            when(col("deaths") > 0, col("kills") / col("deaths")).otherwise(col("kills").cast("double")),
        )
        .withColumn(
            "headshot_rate",
            when(col("kills") > 0, col("headshot_kills") / col("kills")).otherwise(0.0),
        )
        .withColumn("match_id", col("window.start").cast("string"))
        .select("player_id", "match_id", "combat_events", "kills", "deaths",
                "hits", "misses", "headshots", "accuracy", "kd_ratio",
                "headshot_rate", "damage_dealt", "shots_fired", "shots_hit",
                "headshot_kills", "avg_distance", "window")
    )


def detect_in_batch(batch_df, batch_id: int):
    """Apply detection logic to a micro-batch of windowed features."""
    # ``batch_df.rdd.isEmpty()`` sẽ materialize toàn bộ micro-batch vào bộ nhớ
    # executor; ``batch_df.isEmpty()`` chạy job limit(1) rẻ hơn nhiều và tránh
    # ``OutOfMemoryError: Java heap space`` khi window lớn.
    if batch_df.isEmpty():
        return

    settings = get_settings()
    stat_det = StatisticalDetector()
    mad_det = MADDetector()
    pct_boost = PercentileBoostDetector()
    multi_sig = MultiSignalAggregator()
    risk_scorer = RiskScorer()

    # Build dynamic baselines from this batch (peer-group)
    all_rows = [r.asDict() for r in batch_df.collect()]
    if not all_rows:
        return
    kill_baseline = [float(r.get("kills", 0)) for r in all_rows]
    hs_baseline = [float(r.get("headshot_rate", 0)) for r in all_rows]
    kd_baseline = [float(r.get("kd_ratio", 0)) for r in all_rows]

    results = []
    for row_dict in all_rows:
        # Statistical
        stat_signals = []
        for metric, baseline, val in [
            ("kills", kill_baseline, row_dict.get("kills", 0)),
            ("headshot_rate", hs_baseline, row_dict.get("headshot_rate", 0)),
            ("kd_ratio", kd_baseline, row_dict.get("kd_ratio", 0)),
        ]:
            sig = stat_det.detect_zscore(value=float(val), baseline=baseline,
                                          signal_name=f"zscore_{metric}")
            if sig.is_anomalous:
                stat_signals.append({
                    "signal_name": sig.signal_name, "value": sig.value,
                    "z_score": sig.z_score, "percentile": sig.percentile,
                })

        # Rule
        rules = DetectionRules.evaluate_all(
            player_stats=row_dict,
            player_baseline={"avg_kills": 3.0, "avg_deaths": 3.0, "avg_accuracy": 0.28},
            player_id=row_dict["player_id"],
        )
        rule_dicts = [{
            "rule_name": s.rule_name, "confidence": s.confidence,
            "severity": s.severity, "weight": s.weight, "details": s.details,
        } for s in rules]

        # Advanced
        adv = []
        for s in [mad_det.detect(float(row_dict.get("kills", 0)), kill_baseline, "mad_kills"),
                  pct_boost.detect(float(row_dict.get("kills", 0)), kill_baseline, "pct_kills")]:
            if s.triggered:
                adv.append({"signal_name": s.signal_name, "score": s.score, "value": s.value,
                            "severity": s.severity, "details": s.details})
        for s in multi_sig.evaluate(row_dict, row_dict["player_id"]):
            if s.triggered:
                adv.append({"signal_name": s.signal_name, "score": s.score, "value": s.value,
                            "severity": s.severity, "details": s.details})
        for s in multi_sig.rank_against_peers(row_dict, all_rows):
            if s.triggered:
                adv.append({"signal_name": s.signal_name, "score": s.score, "value": s.value,
                            "severity": s.severity, "details": s.details})

        adv_risk = sum(s["score"] for s in adv)
        result = risk_scorer.compute_risk_score(
            player_id=row_dict["player_id"],
            match_id=row_dict.get("match_id"),
            statistical_signals=stat_signals,
            rule_signals=rule_dicts,
            behavioral_score=min(1.0, adv_risk * 0.5),
            persistence_score=0.0,
            contextual_score=min(1.0, adv_risk * 0.5),
        )
        results.append((row_dict, result, adv, rule_dicts, stat_signals))

    # Write to ClickHouse
    import urllib.request
    import urllib.parse
    clickhouse_base = f"http://{settings.clickhouse.host}:{settings.clickhouse.port}/"
    table = f"{settings.clickhouse.database}.anomaly_streaming_realtime"
    # Build JSONEachRow payload (NOT nested arrays, just objects)
    json_each_rows = []
    for row_dict, result, adv, rules, stats in results:
        # ClickHouse DateTime needs "YYYY-MM-DD HH:MM:SS" not ISO 8601
        ws = row_dict["window"]["start"]
        we = row_dict["window"]["end"]
        ws_str = ws.strftime("%Y-%m-%d %H:%M:%S") if hasattr(ws, "strftime") else str(ws)
        we_str = we.strftime("%Y-%m-%d %H:%M:%S") if hasattr(we, "strftime") else str(we)
        json_each_rows.append(json.dumps({
            "player_id": result.player_id,
            "window_start": ws_str,
            "window_end": we_str,
            "match_id": str(row_dict.get("match_id", "")),
            "risk_score": round(result.risk_score, 4),
            "risk_level": result.risk_level,
            "kills": int(row_dict.get("kills") or 0),
            "deaths": int(row_dict.get("deaths") or 0),
            "headshots": int(row_dict.get("headshots") or 0),
            "headshot_rate": round(float(row_dict.get("headshot_rate") or 0), 3),
            "kd_ratio": round(float(row_dict.get("kd_ratio") or 0), 3),
            "advanced_signals": json.dumps(adv),
            "rule_signals": json.dumps(rules),
            "stat_signals": json.dumps(stats),
            "scored_at": datetime.now(timezone.utc).strftime("%Y-%m-%d %H:%M:%S"),
        }))
    payload = "\n".join(json_each_rows) + "\n"
    insert_sql = f"INSERT INTO {table} FORMAT JSONEachRow"
    try:
        url = f"{clickhouse_base}?query={urllib.parse.quote(insert_sql)}"
        req = urllib.request.Request(
            url,
            data=payload.encode(),
            headers={
                "Content-Type": "application/x-ndjson",
                "X-ClickHouse-User": settings.clickhouse.user,
                "X-ClickHouse-Key": settings.clickhouse.password,
            },
            method="POST",
        )
        with urllib.request.urlopen(req, timeout=10) as resp:
            logger.info("streaming_detection_batch_written",
                        batch_id=batch_id, n=len(json_each_rows),
                        clickhouse_status=resp.status)
    except Exception as ex:
        logger.warning("streaming_detection_clickhouse_write_failed",
                       batch_id=batch_id, error=str(ex))

    # Log only REVIEW/HIGH_RISK to reduce noise
    for row_dict, result, adv, _, _ in results:
        if result.risk_level in ("REVIEW", "HIGH_RISK"):
            logger.info("streaming_alert",
                        player_id=result.player_id,
                        risk_score=round(result.risk_score, 3),
                        risk_level=result.risk_level,
                        advanced=[s["signal_name"] for s in adv])


def ensure_clickhouse_table(settings):
    """Create the streaming anomaly table if not exists."""
    import urllib.request
    ddl = f"""
    CREATE TABLE IF NOT EXISTS {settings.clickhouse.database}.anomaly_streaming_realtime (
        player_id String,
        window_start DateTime,
        window_end DateTime,
        match_id String,
        risk_score Float32,
        risk_level String,
        kills UInt32,
        deaths UInt32,
        headshots UInt32,
        headshot_rate Float32,
        kd_ratio Float32,
        advanced_signals String,
        rule_signals String,
        stat_signals String,
        scored_at DateTime
    ) ENGINE = MergeTree()
    ORDER BY (window_start, player_id)
    TTL window_start + INTERVAL 7 DAY
    """
    try:
        req = urllib.request.Request(
            f"http://{settings.clickhouse.host}:{settings.clickhouse.port}/",
            data=ddl.encode(),
            headers={"X-ClickHouse-Database": settings.clickhouse.database,
                     "X-ClickHouse-User": settings.clickhouse.user,
                     "X-ClickHouse-Key": settings.clickhouse.password},
            method="POST",
        )
        with urllib.request.urlopen(req, timeout=10) as resp:
            logger.info("clickhouse_table_ready", database=settings.clickhouse.database)
    except Exception as ex:
        logger.warning("clickhouse_ddl_failed", error=str(ex))


def main():
    """Streaming detection entry point."""
    configure_logging()
    settings = get_settings()
    logger.info("streaming_detection_starting", kafka=settings.kafka.bootstrap_servers)

    ensure_clickhouse_table(settings)
    spark = create_spark_session()
    spark.sparkContext.setLogLevel("WARN")

    # Subscribe to combat topic
    raw = spark.readStream.format("kafka") \
        .option("kafka.bootstrap.servers", settings.kafka.bootstrap_servers) \
        .option("subscribe", settings.kafka.topic_events_combat) \
        .option("startingOffsets", "earliest") \
        .option("failOnDataLoss", "false") \
        .load()

    # Parse JSON value column
    parsed = raw.select(
        from_json(col("value").cast("string"), COMBAT_SCHEMA).alias("data")
    ).select("data.*")

    # Filter only combat events
    combat = parsed.filter(col("event_type") == "combat")
    # Apply window aggregation
    windowed = compute_window_features(combat)

    # Run detection per micro-batch and write to ClickHouse
    query = windowed.writeStream \
        .foreachBatch(detect_in_batch) \
        .outputMode("update") \
        .trigger(processingTime="30 seconds") \
        .start()

    logger.info("streaming_detection_running", query_id=query.id)
    query.awaitTermination()


if __name__ == "__main__":
    main()
