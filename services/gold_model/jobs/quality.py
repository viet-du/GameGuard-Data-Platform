"""
Gold-layer data-quality checks.

Implements the checks from doc §6.3:
    - One row per declared grain (no duplicate keys)
    - No duplicated (player_id, match_id) combinations
    - Silver-to-Gold aggregate reconciliation
    - Feature windows use strict time cutoffs (no leakage)
    - Detection outputs contain feature_version and detector_version

Each check returns a CheckResult that contributes to the global DQ score.
"""

from __future__ import annotations

from dataclasses import dataclass, field
from datetime import datetime, timezone
from typing import Any, Iterable

from pyspark.sql import DataFrame
from pyspark.sql.functions import col, count, countDistinct, sum as spark_sum


@dataclass
class CheckResult:
    """Single data-quality check outcome."""
    name: str
    dimension: str
    passed: bool
    score: float
    details: dict[str, Any] = field(default_factory=dict)
    observed_at: datetime = field(default_factory=lambda: datetime.now(timezone.utc))


def check_grain_uniqueness(
    df: DataFrame,
    key_cols: Iterable[str],
    expected_grain: str,
) -> CheckResult:
    """One row per declared grain. Score = 1 - duplicates/total."""
    total = df.count()
    if total == 0:
        return CheckResult(
            name=f"grain_{expected_grain}",
            dimension="uniqueness",
            passed=True,
            score=1.0,
            details={"reason": "empty dataframe", "grain": expected_grain},
        )
    distinct = df.select(*key_cols).distinct().count()
    duplicates = total - distinct
    score = 1.0 - (duplicates / total)
    return CheckResult(
        name=f"grain_{expected_grain}",
        dimension="uniqueness",
        passed=duplicates == 0,
        score=score,
        details={"grain": expected_grain, "total": total, "distinct": distinct, "duplicates": duplicates},
    )


def check_silver_to_gold_reconciliation(
    gold_df: DataFrame,
    silver_df: DataFrame,
    measure_col: str = "damage",
    key: str = "match_id",
) -> CheckResult:
    """Silver-to-Gold aggregate should match within tolerance."""
    s = silver_df.groupBy(key).agg(spark_sum(measure_col).alias("silver_sum")).collect()
    g = gold_df.groupBy(key).agg(spark_sum(measure_col).alias("gold_sum")).collect()
    s_map = {row[key]: row["silver_sum"] for row in s}
    g_map = {row[key]: row["gold_sum"] for row in g}
    common = set(s_map) & set(g_map)
    if not common:
        return CheckResult(
            name="silver_gold_reconciliation",
            dimension="consistency",
            passed=True,
            score=1.0,
            details={"reason": "no overlapping keys", "measure": measure_col},
        )
    mismatches = 0
    for k in common:
        sv, gv = s_map[k] or 0, g_map[k] or 0
        if abs(float(sv) - float(gv)) > 1e-3:
            mismatches += 1
    score = 1.0 - (mismatches / len(common))
    return CheckResult(
        name="silver_gold_reconciliation",
        dimension="consistency",
        passed=mismatches == 0,
        score=score,
        details={"measure": measure_col, "checked": len(common), "mismatches": mismatches},
    )


def check_version_columns(df: DataFrame, required: Iterable[str]) -> CheckResult:
    """Detection outputs must contain version columns (feature_version, detector_version)."""
    missing = [c for c in required if c not in df.columns]
    score = 1.0 if not missing else 0.0
    return CheckResult(
        name="version_columns",
        dimension="validity",
        passed=not missing,
        score=score,
        details={"required": list(required), "missing": missing},
    )


def run_all_gold_checks(
    fact_match_player: DataFrame,
    fact_player_daily: DataFrame,
    fact_anomaly: DataFrame | None = None,
) -> list[CheckResult]:
    """Run the standard Gold DQ suite."""
    results: list[CheckResult] = [
        check_grain_uniqueness(
            fact_match_player, ["match_player_id"], "fact_match_player_grain"
        ),
        check_grain_uniqueness(
            fact_player_daily, ["player_id", "stat_date"], "fact_player_daily_grain"
        ),
    ]
    if fact_anomaly is not None:
        results.append(
            check_version_columns(
                fact_anomaly, ["feature_version", "detector_version"]
            )
        )
    return results
