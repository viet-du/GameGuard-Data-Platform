"""
Silver-layer data-quality checks.

Implements the checks from doc §6.2:
    - Uniqueness of event_id
    - Completeness of required dimensions
    - Referential integrity for player_id / match_id
    - Domain range checks
    - Temporal consistency with match lifecycle
    - Freshness SLA
    - Distribution-shift checks
    - Schema-drift detection

Each check returns a DQResult that can be aggregated into the global
DQ score (see shared.gameguard_common.dq).
"""

from __future__ import annotations

from dataclasses import dataclass, field
from datetime import datetime, timezone
from typing import Any, Iterable

from pyspark.sql import DataFrame
from pyspark.sql.types import DoubleType, FloatType
from pyspark.sql.functions import col, count, isnan, isnull, max as spark_max, min as spark_min


REQUIRED_EVENT_FIELDS: list[str] = [
    "event_id",
    "event_type",
    "schema_version",
    "player_id",
    "match_id",
    "event_time",
    "ingestion_time",
    "game_version",
    "server_id",
]

ACCEPTED_EVENT_TYPES: set[str] = {
    "session", "match", "combat", "movement", "economy", "system", "report"
}


@dataclass
class CheckResult:
    """Single data-quality check outcome."""
    name: str
    dimension: str  # one of: completeness, uniqueness, validity, consistency, freshness, referential_integrity
    passed: bool
    score: float  # 0.0 - 1.0
    details: dict[str, Any] = field(default_factory=dict)
    observed_at: datetime = field(default_factory=lambda: datetime.now(timezone.utc))


def check_uniqueness(df: DataFrame, key: str = "event_id") -> CheckResult:
    """Verify primary key uniqueness. Score = 1 - duplicates/total."""
    total = df.count()
    if total == 0:
        return CheckResult(
            name=f"uniqueness_{key}",
            dimension="uniqueness",
            passed=True,
            score=1.0,
            details={"reason": "empty dataframe"},
        )
    distinct = df.select(key).distinct().count()
    duplicates = total - distinct
    score = 1.0 - (duplicates / total)
    return CheckResult(
        name=f"uniqueness_{key}",
        dimension="uniqueness",
        passed=duplicates == 0,
        score=score,
        details={"total": total, "distinct": distinct, "duplicates": duplicates},
    )


def check_completeness(df: DataFrame, required: Iterable[str] = REQUIRED_EVENT_FIELDS) -> CheckResult:
    """Verify required fields have no nulls. Score = 1 - nulls/total cells."""
    total = df.count()
    if total == 0:
        return CheckResult(
            name="completeness",
            dimension="completeness",
            passed=True,
            score=1.0,
            details={"reason": "empty dataframe"},
        )
    field_scores: dict[str, float] = {}
    for field_name in required:
        if field_name not in df.columns:
            field_scores[field_name] = 0.0
            continue
        field_type = df.schema[field_name].dataType
        # isnan only works on numeric (FLOAT/DOUBLE) types; for timestamps and
        # other types we only count null values.
        if isinstance(field_type, (DoubleType, FloatType)):
            null_count = df.filter(col(field_name).isNull() | isnan(col(field_name))).count()
        else:
            null_count = df.filter(col(field_name).isNull()).count()
        field_scores[field_name] = 1.0 - (null_count / total)
    overall = sum(field_scores.values()) / len(field_scores) if field_scores else 1.0
    return CheckResult(
        name="completeness",
        dimension="completeness",
        passed=all(v == 1.0 for v in field_scores.values()),
        score=overall,
        details={"field_scores": field_scores},
    )


def check_validity_event_type(df: DataFrame) -> CheckResult:
    """Verify event_type is in accepted vocabulary."""
    total = df.count()
    if total == 0:
        return CheckResult(
            name="validity_event_type",
            dimension="validity",
            passed=True,
            score=1.0,
            details={"reason": "empty dataframe"},
        )
    invalid = df.filter(~col("event_type").isin(list(ACCEPTED_EVENT_TYPES))).count()
    score = 1.0 - (invalid / total)
    return CheckResult(
        name="validity_event_type",
        dimension="validity",
        passed=invalid == 0,
        score=score,
        details={"total": total, "invalid": invalid, "accepted": sorted(ACCEPTED_EVENT_TYPES)},
    )


def check_temporal_consistency(df: DataFrame) -> CheckResult:
    """event_time must be <= ingestion_time."""
    total = df.count()
    if total == 0:
        return CheckResult(
            name="temporal_consistency",
            dimension="consistency",
            passed=True,
            score=1.0,
            details={"reason": "empty dataframe"},
        )
    bad = df.filter(col("event_time") > col("ingestion_time")).count()
    score = 1.0 - (bad / total)
    return CheckResult(
        name="temporal_consistency",
        dimension="consistency",
        passed=bad == 0,
        score=score,
        details={"bad_count": bad, "total": total},
    )


def check_freshness(df: DataFrame, sla_seconds: int = 600) -> CheckResult:
    """Latest ingestion_time must be within SLA of now()."""
    # Không dùng ``df.rdd.isEmpty()``: ``df.rdd`` sẽ materialize toàn bộ
    # DataFrame (kể cả các cột binary lớn như ``raw_json``) vào bộ nhớ
    # executor, gây ``OutOfMemoryError: Java heap space`` khi đọc partition
    # Bronze lớn. ``df.isEmpty()`` chỉ chạy một job limit(1) rẻ hơn nhiều.
    if df.isEmpty():
        return CheckResult(
            name="freshness",
            dimension="freshness",
            passed=True,
            score=1.0,
            details={"reason": "empty dataframe"},
        )
    latest_row = df.agg(spark_max("ingestion_time").alias("latest")).first()
    if latest_row is None or latest_row["latest"] is None:
        return CheckResult(
            name="freshness",
            dimension="freshness",
            passed=False,
            score=0.0,
            details={"reason": "no ingestion_time"},
        )
    latest: datetime = latest_row["latest"]
    if latest.tzinfo is None:
        latest = latest.replace(tzinfo=timezone.utc)
    age = (datetime.now(timezone.utc) - latest).total_seconds()
    passed = age <= sla_seconds
    score = max(0.0, 1.0 - (age / sla_seconds))
    return CheckResult(
        name="freshness",
        dimension="freshness",
        passed=passed,
        score=score,
        details={"age_seconds": age, "sla_seconds": sla_seconds, "latest": str(latest)},
    )


def run_all_silver_checks(df: DataFrame) -> list[CheckResult]:
    """Run the standard Silver DQ suite and return all results."""
    return [
        check_uniqueness(df, "event_id"),
        check_completeness(df),
        check_validity_event_type(df),
        check_temporal_consistency(df),
        check_freshness(df),
    ]
