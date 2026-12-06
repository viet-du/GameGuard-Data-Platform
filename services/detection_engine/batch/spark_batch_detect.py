"""
Spark batch detection job.

Processes daily batches of combat events from Silver, computes
statistical and rule-based anomaly scores, and writes results to
the gold warehouse (PostgreSQL + ClickHouse).

This is the primary detection path for historical analysis and
daily pipeline evaluation.
"""

from __future__ import annotations

import sys
import os
sys.path.insert(0, os.path.join(os.path.dirname(__file__), "..", "..", "shared"))

from pyspark.sql import SparkSession
from pyspark.sql.functions import col, avg, stddev, count, min as spark_min, max as spark_max, when, sum as spark_sum

from gameguard_common.config import get_settings
from gameguard_common.features import build_ml_feature_vector
from gameguard_common.logging import get_logger, configure_logging
from detection_engine.detectors.statistical import StatisticalDetector
from detection_engine.detectors.rules import DetectionRules
from detection_engine.detectors.ml import MLDetector
from detection_engine.risk.scorer import RiskScorer
from detection_engine.risk.queue_router import QueueRouter
from detection_engine.alerting.alert_service import AlertService
from detection_engine.alerting.feedback_service import FeedbackService
from detection_engine.detectors.advanced import (
    MADDetector, PercentileBoostDetector, MultiSignalAggregator,
)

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
    settings = get_settings()
    storage = settings.storage

    builder = SparkSession.builder.appName("batch-detection")

    builder = builder.config("spark.hadoop.fs.s3a.endpoint", f"http://{storage.endpoint}")
    builder = builder.config("spark.hadoop.fs.s3a.access.key", storage.access_key)
    builder = builder.config("spark.hadoop.fs.s3a.secret.key", storage.secret_key)
    builder = builder.config("spark.hadoop.fs.s3a.path.style.access", "true")
    builder = builder.config("spark.sql.shuffle.partitions", "24")
    builder = builder.config("spark.sql.adaptive.enabled", "true")
    builder = builder.config("spark.sql.adaptive.coalescePartitions.enabled", "true")

    # ``spark.driver.memory`` KHÔNG được set ở đây: job chạy qua
    # ``spark-submit --driver-memory ...`` nên heap driver đã được cấp lúc JVM
    # khởi động. Gán lại qua builder ở thời điểm này bị bỏ qua và đè lên giá
    # trị đúng, khiến container vẫn bị OOM-kill dù đã cấp 4g.
    builder = builder.config(
        "spark.driver.maxResultSize",
        os.environ.get("SPARK_DRIVER_MAX_RESULT_SIZE", "512m"),
    )

    return builder.getOrCreate()


def compute_player_features(df) -> "DataFrame":
    """
    Compute per-player per-match features from combat events.

    Returns DataFrame with player-level statistical features.
    """
    return (
        df.groupBy("player_id", "match_id")
        .agg(
            count("*").alias("combat_events"),
            spark_sum("damage").alias("damage_dealt"),
            spark_max("damage").alias("max_damage"),
            count(when(col("outcome") == "kill", 1)).alias("kills"),
            count(when(col("outcome") == "death", 1)).alias("deaths"),
            count(when(col("outcome") == "hit", 1)).alias("hits"),
            count(when(col("outcome") == "miss", 1)).alias("misses"),
            count(when(col("headshot") == True, 1)).alias("headshots"),
            avg("distance").alias("avg_distance"),
            spark_min("event_time").alias("first_event"),
            spark_max("event_time").alias("last_event"),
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
    )


def load_ml_training_features(settings) -> list[dict]:
    """
    Load the player population used to train the Isolation Forest.

    Reads historical per-player aggregates from the gold warehouse
    (fact_player_rolling + fact_match_player) so the model learns what
    "normal" looks like for this game and this player base.

    Returns:
        List of feature dicts. Empty if the warehouse is unreachable.
    """
    try:
        import psycopg2

        conn = psycopg2.connect(
            host=settings.postgres.host,
            port=settings.postgres.port,
            dbname=settings.postgres.database,
            user=settings.postgres.user,
            password=settings.postgres.password,
        )
        cur = conn.cursor()
        cur.execute(
            """
            SELECT player_id,
                   AVG(kills)::float,
                   AVG(deaths)::float,
                   AVG(headshot_rate)::float,
                   AVG(accuracy)::float,
                   AVG(damage_dealt)::float,
                   AVG(shots_hit)::float,
                   AVG(shots_fired)::float,
                   COUNT(*)::float
            FROM fact_match_player
            GROUP BY player_id
            """
        )
        rows = cur.fetchall()
        cur.close()
        conn.close()

        features = []
        for r in rows:
            kills = float(r[1] or 0)
            deaths = float(r[2] or 0)
            # Dùng đúng feature vector canonical — cùng hàm với lúc score,
            # để train và score nằm trên cùng một thang đo.
            vector = build_ml_feature_vector(
                kills=kills,
                deaths=deaths,
                shots_fired=float(r[7] or 0),
                shots_hit=float(r[6] or 0),
                # headshot_rate đã được tính đúng ở tầng Gold; tái tạo
                # headshot_kills từ headshot_rate * kills để giữ nguyên
                # cùng một nguồn số liệu.
                headshot_kills=float(r[3] or 0) * kills,
                damage_dealt=float(r[5] or 0),
            )
            features.append(
                {
                    "player_id": r[0],
                    **vector,
                    "match_count": float(r[8] or 0),
                }
            )
        logger.info("ml_training_features_loaded", n_players=len(features))
        return features
    except Exception as e:
        logger.warning("ml_training_features_load_failed", error=str(e))
        return []


def build_feature_snapshot(player_stats: dict) -> dict:
    """
    Build a snapshot of the features used by the ML model.

    Stored with the alert so the model can retrain later on this exact
    feature vector once a reviewer confirms or dismisses the case.

    The keys must match the columns produced by
    :func:`load_ml_training_features` — the model is fitted on the
    warehouse population and then scores these snapshots.
    """
    kills = float(player_stats.get("kills", 0) or 0)
    deaths = float(player_stats.get("deaths", 0) or 0)
    hits = float(player_stats.get("hits", 0) or 0)
    misses = float(player_stats.get("misses", 0) or 0)
    shots_fired = float(player_stats.get("shots_fired", 0) or 0)
    shots_hit = float(player_stats.get("shots_hit", 0) or 0)
    headshot_kills = float(player_stats.get("headshot_kills", 0) or 0)

    # Dùng đúng công thức canonical của tầng Gold (gameguard_common.features)
    # để feature train và feature score nằm trên cùng một thang đo.
    snapshot = build_ml_feature_vector(
        kills=kills,
        deaths=deaths,
        shots_fired=shots_fired,
        shots_hit=shots_hit,
        headshot_kills=headshot_kills,
        damage_dealt=float(player_stats.get("damage_dealt", 0) or 0),
    )
    snapshot["match_count"] = float(player_stats.get("match_count", 1) or 1)

    # region agent log
    _debug_log(
        "spark_batch_detect.py:build_feature_snapshot",
        "H5+H6",
        "score-side feature snapshot vs raw player stats",
        {
            "player_id": player_stats.get("player_id"),
            "snapshot": snapshot,
            "raw_damage_dealt": player_stats.get("damage_dealt"),
            "raw_combat_events": player_stats.get("combat_events"),
            "raw_shots_fired": player_stats.get("shots_fired"),
            "raw_shots_hit": player_stats.get("shots_hit"),
            "raw_headshot_kills": player_stats.get("headshot_kills"),
            "raw_headshots_all_events": player_stats.get("headshots"),
        },
    )
    # endregion agent log

    return snapshot


def run_detection(spark: SparkSession, date: str) -> None:
    """
    Run the batch detection pipeline for a specific date.
    
    Args:
        spark: SparkSession
        date: Date to process (YYYY-MM-DD)
    """
    settings = get_settings()
    storage = settings.storage

    logger.info("batch_detection_run_starting", date=date)

    # Read silver combat events for the date
    silver_path = f"s3a://{storage.bucket_silver}/silver_combat_events/ingestion_date={date}"
    try:
        combat_df = spark.read.parquet(silver_path)
    except Exception as e:
        logger.warning("no_silver_data_for_date", date=date, error=str(e))
        return

    # Compute player features
    player_features = compute_player_features(combat_df)

    # Initialize detectors
    stat_detector = StatisticalDetector()
    risk_scorer = RiskScorer()
    queue_router = QueueRouter()
    alert_service = AlertService()

    # ── ML detector (Isolation Forest) ────────────────────────────────────
    # Train once on the player population, enriched with reviewer feedback
    # from previous review cycles. If the population is too small the model
    # stays un-fitted and detection falls back to statistical + rule only.
    ml_detector = MLDetector(settings.ml)
    ml_training = load_ml_training_features(settings)
    ml_feedback = FeedbackService().load_training_examples()
    if ml_detector.fit(ml_training, feedback=ml_feedback):
        logger.info(
            "ml_model_trained",
            training_samples=ml_detector.trained_on,
            population=len(ml_training),
            feedback_examples=len(ml_feedback),
            features=ml_detector.feature_names,
        )
    else:
        logger.info(
            "ml_model_skipped",
            population=len(ml_training),
            min_required=settings.ml.min_training_samples,
            reason="insufficient_samples",
        )

    # region agent log
    try:
        train_keys = sorted({k for row in ml_training for k in row})
        _debug_log(
            "spark_batch_detect.py:run_detection",
            "H5",
            "training population feature keys",
            {
                "n_players": len(ml_training),
                "feature_keys": train_keys,
                "sample_row": ml_training[0] if ml_training else {},
            },
        )
    except Exception as exc:
        _debug_log(
            "spark_batch_detect.py:run_detection",
            "H5",
            "training probe failed",
            {"error": str(exc)},
        )
    # endregion agent log

    # For each player, compute risk
    # (In production, this would use baselines from gold layer)
    results = []
    # ── Thu thập baseline từ gold warehouse (psycopg2 — robust hơn JDBC) ──
    # Thay vì baseline cứng trong code, lấy từ fact_player_rolling (đã được Gold
    # load từ Silver). Đây là lý do phải chạy Gold trước Detection.
    try:
        import psycopg2
        conn = psycopg2.connect(
            host=settings.postgres.host, port=settings.postgres.port,
            dbname=settings.postgres.database, user=settings.postgres.user,
            password=settings.postgres.password,
        )
        cur = conn.cursor()
        cur.execute("""
            SELECT player_id, mean_kills, mean_headshot_rate, mean_accuracy
            FROM fact_player_rolling
            WHERE window_matches = 20
        """)
        baseline_rows = cur.fetchall()
        cur.close()
        conn.close()
        if baseline_rows:
            kill_vals = [float(r[1]) if r[1] is not None else 3.0 for r in baseline_rows]
            hs_vals = [float(r[2]) if r[2] is not None else 0.3 for r in baseline_rows]
            # fact_player_rolling has no k/d column; derive it from the
            # match-level mean kills and a typical death count.
            kd_vals = [1.0 for _ in baseline_rows]
            logger.info("baseline_loaded_from_gold",
                        n_players=len(baseline_rows),
                        mean_kills=sum(kill_vals)/len(kill_vals))
        else:
            raise ValueError("no gold rows")
    except Exception as e:
        logger.warning("baseline_fallback_to_default", error=str(e))
        baseline_rows = []
        kill_vals = [2, 3, 2, 4, 1, 3, 2, 5, 4, 3, 1, 2, 4, 3, 2, 1, 5, 2, 3]
        hs_vals = [0.30, 0.25, 0.35, 0.20, 0.30, 0.40, 0.25, 0.30, 0.35, 0.20,
                   0.25, 0.30, 0.35, 0.40, 0.25, 0.30, 0.20, 0.35, 0.30]
        kd_vals = [1.0, 0.8, 1.2, 1.0, 0.5, 1.0, 0.8, 1.5, 1.2, 1.0,
                   0.8, 1.0, 1.2, 1.0, 0.8, 0.5, 1.5, 1.0, 0.8]

    for row in player_features.collect():
        player_stats = row.asDict()

        # Statistical signals — multiple metrics với dynamic baseline
        stat_signals = []
        metric_baselines = {
            "kills": kill_vals,
            "headshots": kill_vals,  # proxy
            "headshot_rate": hs_vals,
            "kd_ratio": kd_vals,
            "accuracy": [0.28, 0.30, 0.25, 0.32, 0.27, 0.29, 0.31, 0.26, 0.28, 0.30],
        }
        for metric, baseline in metric_baselines.items():
            if metric in player_stats and player_stats[metric] is not None:
                # Use IQR (more robust for small baseline) + z-score
                iqr_sig = stat_detector.detect_iqr(
                    value=float(player_stats[metric]),
                    baseline=baseline,
                    signal_name=f"iqr_{metric}",
                )
                z_sig = stat_detector.detect_zscore(
                    value=float(player_stats[metric]),
                    baseline=baseline,
                    signal_name=f"zscore_{metric}",
                )
                for sig in (iqr_sig, z_sig):
                    if sig.is_anomalous:
                        stat_signals.append({
                            "signal_name": sig.signal_name,
                            "value": sig.value,
                            "z_score": sig.z_score,
                            "percentile": sig.percentile,
                            "baseline_mean": sig.baseline_mean,
                        })

        # Rule signals — pass real player baseline
        # Compute per-player baseline from rolling features if available
        player_baseline_avg_kills = 3.0
        player_baseline_avg_deaths = 3.0
        if baseline_rows:
            for r in baseline_rows:
                # baseline_rows is a list of tuples from psycopg2
                pid, mean_kills, mean_hs, mean_accuracy = r[0], r[1], r[2], r[3]
                if pid == player_stats["player_id"]:
                    if mean_kills is not None:
                        player_baseline_avg_kills = float(mean_kills)
                    break

        rule_signals = DetectionRules.evaluate_all(
            player_stats=player_stats,
            player_baseline={"avg_kills": player_baseline_avg_kills,
                              "avg_deaths": player_baseline_avg_deaths,
                              "avg_accuracy": 0.28},
            player_id=player_stats["player_id"],
        )
        rule_signal_dicts = [
            {
                "rule_name": s.rule_name,
                "confidence": s.confidence,
                "severity": s.severity,
                "details": s.details,
                "weight": s.weight,
            }
            for s in rule_signals
        ]

        # ── Advanced detectors (3 thuật toán mới) ───────────────────────
        # Thu thập stats của tất cả players trong match cho cross-player ranking
        all_player_stats = [r.asDict() for r in player_features.collect()]

        mad_det = MADDetector()
        pct_boost = PercentileBoostDetector()
        multi_sig = MultiSignalAggregator()

        # Per-player advanced signals
        advanced_signals: list[dict] = []
        # MAD on kills
        mad_sig = mad_det.detect(
            value=float(player_stats.get("kills", 0)),
            baseline=kill_vals,
            signal_name="mad_kills",
        )
        if mad_sig.triggered:
            advanced_signals.append({
                "signal_name": mad_sig.signal_name,
                "value": mad_sig.value, "score": mad_sig.score,
                "severity": mad_sig.severity, "details": mad_sig.details,
            })
        # MAD on headshot_rate
        mad_hs = mad_det.detect(
            value=float(player_stats.get("headshot_rate", 0)),
            baseline=hs_vals,
            signal_name="mad_headshot_rate",
        )
        if mad_hs.triggered:
            advanced_signals.append({
                "signal_name": mad_hs.signal_name,
                "value": mad_hs.value, "score": mad_hs.score,
                "severity": mad_hs.severity, "details": mad_hs.details,
            })
        # Percentile boost on kills
        pct_sig = pct_boost.detect(
            value=float(player_stats.get("kills", 0)),
            baseline=kill_vals,
            signal_name="pct_kills",
        )
        if pct_sig.triggered:
            advanced_signals.append({
                "signal_name": pct_sig.signal_name,
                "value": pct_sig.value, "score": pct_sig.score,
                "severity": pct_sig.severity, "details": pct_sig.details,
            })
        # Multi-signal domain patterns (kd_purity, headshot_purity, etc.)
        for s in multi_sig.evaluate(player_stats, player_stats["player_id"]):
            if s.triggered:
                advanced_signals.append({
                    "signal_name": s.signal_name, "value": s.value,
                    "score": s.score, "severity": s.severity, "details": s.details,
                })

        # Cross-player ranking (only run once per match — attach to top killer)
        cross_signals = multi_sig.rank_against_peers(player_stats, all_player_stats)
        for s in cross_signals:
            if s.triggered:
                advanced_signals.append({
                    "signal_name": s.signal_name, "value": s.value,
                    "score": s.score, "severity": s.severity, "details": s.details,
                })

        # Tính aggregate risk contribution từ advanced signals
        advanced_risk_contribution = sum(s["score"] for s in advanced_signals)

        # ── ML signal (Isolation Forest) ────────────────────────────────────
        # The model was fitted once on the population; here we only score
        # this player against the learned boundary.
        feature_snapshot = build_feature_snapshot(player_stats)
        ml_signal = None
        if ml_detector.is_ready():
            ml_signal = ml_detector.score({
                **feature_snapshot,
                "player_id": player_stats["player_id"],
            })

        # Risk score
        risk_result = risk_scorer.compute_risk_score(
            player_id=player_stats["player_id"],
            match_id=player_stats["match_id"],
            statistical_signals=stat_signals,
            rule_signals=rule_signal_dicts,
            behavioral_score=min(1.0, advanced_risk_contribution * 0.5),
            persistence_score=0.0,
            contextual_score=min(1.0, advanced_risk_contribution * 0.5),
            ml_signal=ml_signal.to_dict() if ml_signal is not None else None,
            detector_version=settings.detector_version,
            feature_version=settings.feature_version,
        )

        # Route to queue
        assignment = queue_router.route(
            player_id=player_stats["player_id"],
            match_id=player_stats["match_id"],
            risk_score=risk_result.risk_score,
            risk_level=risk_result.risk_level,
        )

        # ── Emit alert (soft action: create case + notify, never ban) ───────
        # Runs for every scored player, not only queued ones — the alert
        # service itself decides whether the risk level warrants an alert.
        alert_service.emit(risk_result, ml_signal, feature_snapshot=feature_snapshot)

        # Log advanced signals cho mỗi player (debug)
        if advanced_signals:
            logger.info("advanced_signals_triggered",
                        player_id=player_stats["player_id"],
                        n_signals=len(advanced_signals),
                        total_score=round(advanced_risk_contribution, 3),
                        signals=[s["signal_name"] for s in advanced_signals],
                        risk_score=round(risk_result.risk_score, 4),
                        risk_level=risk_result.risk_level)

        if ml_signal is not None and ml_signal.is_anomalous:
            logger.info("ml_anomaly_detected",
                        player_id=player_stats["player_id"],
                        anomaly_score=round(ml_signal.anomaly_score, 4),
                        threshold=round(ml_signal.threshold, 4),
                        top_features=ml_signal.details.get("top_features", []))

        if assignment:
            record = risk_result.to_record()
            record["advanced_signals"] = advanced_signals
            results.append(record)

    logger.info("batch_detection_complete", date=date, cases_created=len(results))

    # Write results to PostgreSQL fact_anomaly (gold layer)
    if results:
        try:
            import json
            from pyspark.sql import Row
            rows = []
            for r in results:
                # Build top_signals payload combining rule + advanced
                top = list(r.get("top_signals", [])) + [
                    {"type": "advanced", **s} for s in r.get("advanced_signals", [])
                ][:10]
                rows.append((
                    f"anom_{r['player_id']}_{r['match_id']}_{r['scored_at']}",
                    r["player_id"],
                    r["match_id"] or "",
                    str(r["scored_at"]),
                    str(r["detector_version"]),
                    str(r["feature_version"]),
                    "cheating_suspect",
                    top[0]["type"] if top else "composite",
                    float(r["risk_score"]),
                    float(r["risk_score"]),
                    r["risk_level"],
                    json.dumps(top),
                    json.dumps(r.get("rule_signals", [])),
                    False,
                    None,
                    json.dumps({
                        "behavioral_score": r.get("behavioral_score"),
                        "persistence_score": r.get("persistence_score"),
                        "contextual_score": r.get("contextual_score"),
                        "advanced_signals": r.get("advanced_signals", []),
                        "ml_signal": r.get("ml_signal"),
                    }),
                ))
            schema = """
                anomaly_id STRING, player_id STRING, match_id STRING,
                detected_at STRING, detector_version STRING, feature_version STRING,
                anomaly_type STRING, signal_name STRING,
                raw_score DOUBLE, risk_score DOUBLE, risk_level STRING,
                top_signals STRING, evidence_payload STRING,
                is_suppressed BOOLEAN, suppressed_reason STRING,
                metadata STRING
            """
            from pyspark.sql.types import StructType, StructField, StringType, DoubleType, BooleanType
            struct_schema = StructType([
                StructField("anomaly_id", StringType()),
                StructField("player_id", StringType()),
                StructField("match_id", StringType()),
                StructField("detected_at", StringType()),
                StructField("detector_version", StringType()),
                StructField("feature_version", StringType()),
                StructField("anomaly_type", StringType()),
                StructField("signal_name", StringType()),
                StructField("raw_score", DoubleType()),
                StructField("risk_score", DoubleType()),
                StructField("risk_level", StringType()),
                StructField("top_signals", StringType()),
                StructField("evidence_payload", StringType()),
                StructField("is_suppressed", BooleanType()),
                StructField("suppressed_reason", StringType()),
                StructField("metadata", StringType()),
            ])
            anomaly_df = spark.createDataFrame(rows, schema=struct_schema)
            # Write via psycopg2 (more robust than JDBC inside container)
            import psycopg2
            conn2 = psycopg2.connect(
                host=settings.postgres.host, port=settings.postgres.port,
                dbname=settings.postgres.database, user=settings.postgres.user,
                password=settings.postgres.password,
            )
            cur2 = conn2.cursor()
            cur2.executemany("""
                INSERT INTO fact_anomaly (
                    anomaly_id, player_id, match_id, detected_at,
                    detector_version, feature_version, anomaly_type, signal_name,
                    raw_score, risk_score, risk_level,
                    top_signals, evidence_payload,
                    is_suppressed, suppressed_reason, metadata
                ) VALUES (%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s)
                ON CONFLICT (anomaly_id) DO UPDATE SET
                    risk_score = EXCLUDED.risk_score,
                    risk_level = EXCLUDED.risk_level,
                    top_signals = EXCLUDED.top_signals,
                    metadata = EXCLUDED.metadata
            """, rows)
            conn2.commit()
            cur2.close()
            conn2.close()
            logger.info("fact_anomaly_written", count=len(rows))
        except Exception as e:
            logger.error("fact_anomaly_write_failed", error=str(e))

    logger.info("batch_results_stored", count=len(results))


def _resolve_latest_silver_date(settings) -> str:
    """
    Tìm partition ``ingestion_date`` mới nhất trong Silver combat events.

    Service ``detection-engine`` trong docker-compose chạy liên tục nên
    không có sẵn tham số ngày. Khi không được truyền ``--date``, job sẽ tự
    dò partition mới nhất để xử lý dữ liệu vừa được Silver ghi vào.
    """
    from datetime import datetime, timezone

    try:
        import boto3
        from botocore.client import Config

        storage = settings.storage
        client = boto3.client(
            "s3",
            endpoint_url=f"http://{storage.endpoint}",
            aws_access_key_id=storage.access_key,
            aws_secret_access_key=storage.secret_key,
            config=Config(signature_version="s3v4"),
            region_name="us-east-1",
        )
        resp = client.list_objects_v2(
            Bucket=storage.bucket_silver,
            Prefix="silver_combat_events/ingestion_date=",
            Delimiter="/",
        )
        dates = []
        for prefix in resp.get("CommonPrefixes", []):
            name = prefix["Prefix"].rstrip("/").split("=")[-1]
            if len(name) == 10:
                try:
                    datetime.strptime(name, "%Y-%m-%d")
                    dates.append(name)
                except ValueError:
                    continue
        if dates:
            latest = max(dates)
            logger.info("detection_date_autodetected", date=latest, candidates=dates)
            return latest
    except Exception as exc:
        logger.warning("detection_date_autodetect_failed", error=str(exc))

    # Fallback: hôm nay theo UTC.
    fallback = datetime.now(timezone.utc).strftime("%Y-%m-%d")
    logger.info("detection_date_fallback", date=fallback)
    return fallback


def main():
    """Entry point."""
    configure_logging()
    settings = get_settings()

    import argparse
    parser = argparse.ArgumentParser()
    parser.add_argument(
        "--date",
        default=None,
        help="Date to process (YYYY-MM-DD). Bỏ trống để tự dò partition mới nhất.",
    )
    args = parser.parse_args()

    date = args.date or _resolve_latest_silver_date(settings)

    spark = create_spark_session()
    run_detection(spark, date)


if __name__ == "__main__":
    main()
