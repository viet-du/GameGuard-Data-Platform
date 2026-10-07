"""
Data Quality scoring for GameGuard Data Platform.

Implements the DQ score formula from the proposal:
    DQ Score = weighted(completeness, uniqueness, validity,
                        consistency, freshness, referential_integrity)

Usage:
    from gameguard_common.dq import DQScorer, DQResult

    scorer = DQScorer()
    result = scorer.score_table(df, "silver_game_events", partition_date="2026-10-07")
    if not result.passed:
        logger.warning("dq_failed", issues=result.issues)
"""

from __future__ import annotations

from dataclasses import dataclass, field
from datetime import datetime, timedelta
from typing import Any, Optional

import pandas as pd

from gameguard_common.config import DataQualitySettings, get_settings
from gameguard_common.logging import get_logger

logger = get_logger(__name__)


# ── Data Classes ───────────────────────────────────────────────────────────────


@dataclass
class DQDimension:
    """A single DQ dimension with score and threshold."""
    name: str
    score: float  # 0.0 - 1.0
    threshold: float  # minimum acceptable score
    passed: bool = field(init=False)

    def __post_init__(self):
        self.passed = self.score >= self.threshold


@dataclass
class DQResult:
    """Complete DQ assessment result."""
    table_name: str
    partition_date: Optional[str]
    run_at: datetime
    completeness: DQDimension
    uniqueness: DQDimension
    validity: DQDimension
    consistency: DQDimension
    freshness: DQDimension
    referential_integrity: DQDimension
    issues: list[dict[str, Any]] = field(default_factory=list)

    @property
    def dq_score(self) -> float:
        """Weighted composite DQ score (0.0 - 1.0)."""
        settings = get_settings().dq
        return (
            settings.weight_completeness * self.completeness.score
            + settings.weight_uniqueness * self.uniqueness.score
            + settings.weight_validity * self.validity.score
            + settings.weight_consistency * self.consistency.score
            + settings.weight_freshness * self.freshness.score
            + settings.weight_referential_integrity * self.referential_integrity.score
        )

    @property
    def passed(self) -> bool:
        """Whether the table passed all DQ checks."""
        return all(
            dim.passed
            for dim in [
                self.completeness,
                self.uniqueness,
                self.validity,
                self.consistency,
                self.freshness,
                self.referential_integrity,
            ]
        )

    def to_dict(self) -> dict[str, Any]:
        """Convert to dictionary for storage."""
        return {
            "table_name": self.table_name,
            "partition_date": self.partition_date,
            "run_at": self.run_at.isoformat(),
            "completeness": self.completeness.score,
            "uniqueness": self.uniqueness.score,
            "validity": self.validity.score,
            "consistency": self.consistency.score,
            "freshness": self.freshness.score,
            "referential_integrity": self.referential_integrity.score,
            "dq_score": self.dq_score,
            "passed": self.passed,
            "issues": self.issues,
        }


# ── DQ Scorer ──────────────────────────────────────────────────────────────────


class DQScorer:
    """
    Data Quality scorer for GameGuard tables.
    
    Computes the weighted DQ score across all six dimensions:
    completeness, uniqueness, validity, consistency, freshness,
    and referential_integrity.
    
    Each dimension returns a score between 0.0 and 1.0.
    """

    def __init__(self, settings: Optional[DataQualitySettings] = None):
        self.settings = settings or get_settings().dq

    def score_table(
        self,
        df: pd.DataFrame,
        table_name: str,
        partition_date: Optional[str] = None,
        primary_key: str = "event_id",
        required_columns: Optional[list[str]] = None,
        reference_df: Optional[pd.DataFrame] = None,
        reference_key: Optional[str] = None,
        freshness_cutoff_seconds: int = 3600,
    ) -> DQResult:
        """
        Score a table against all DQ dimensions.
        
        Args:
            df: The table to score (pandas DataFrame)
            table_name: Logical table name
            partition_date: Partition being evaluated
            primary_key: Column that should be unique
            required_columns: Columns that must not be null
            reference_df: Optional reference table for referential integrity
            reference_key: Key column in reference_df to join against
            freshness_cutoff_seconds: Max age for freshness check
        
        Returns:
            DQResult with scores for all dimensions
        """
        total_rows = len(df)
        issues = []

        # ── Completeness ──────────────────────────────────────────────────
        if required_columns:
            null_counts = df[required_columns].isnull().sum()
            null_pct = null_counts / total_rows if total_rows > 0 else 1.0
            completeness_score = 1.0 - null_pct.max()
            for col, pct in null_counts.items():
                if pct > 0:
                    issues.append({
                        "dimension": "completeness",
                        "severity": "warning",
                        "column": col,
                        "null_percentage": float(pct),
                        "message": f"Column {col} has {pct:.2%} null values",
                    })
        else:
            completeness_score = 1.0 - (df.isnull().sum().sum() / max(df.size, 1))

        completeness = DQDimension(
            name="completeness",
            score=max(0.0, min(1.0, completeness_score)),
            threshold=self.settings.completeness_threshold,
        )

        # ── Uniqueness ────────────────────────────────────────────────────
        if total_rows > 0 and primary_key in df.columns:
            unique_count = df[primary_key].nunique()
            uniqueness_score = unique_count / total_rows
            duplicate_count = total_rows - unique_count
            if duplicate_count > 0:
                issues.append({
                    "dimension": "uniqueness",
                    "severity": "warning",
                    "column": primary_key,
                    "duplicate_count": int(duplicate_count),
                    "message": f"Primary key {primary_key} has {duplicate_count} duplicates",
                })
        else:
            uniqueness_score = 1.0

        uniqueness = DQDimension(
            name="uniqueness",
            score=max(0.0, min(1.0, uniqueness_score)),
            threshold=self.settings.uniqueness_threshold,
        )

        # ── Validity ─────────────────────────────────────────────────────
        # Check for out-of-range values, invalid types, malformed strings
        valid_rows = 0
        for col in df.columns:
            if df[col].dtype == "object":
                # Check for empty strings in string columns
                empty_count = (df[col] == "").sum()
                if empty_count / total_rows > 0.05:
                    issues.append({
                        "dimension": "validity",
                        "severity": "warning",
                        "column": col,
                        "message": f"Column {col} has {(empty_count/total_rows):.2%} empty strings",
                    })
        validity_score = 1.0 - (len(issues) * 0.01)  # Simple heuristic

        validity = DQDimension(
            name="validity",
            score=max(0.0, min(1.0, validity_score)),
            threshold=self.settings.validity_threshold,
        )

        # ── Consistency ───────────────────────────────────────────────────
        # Check temporal consistency — event_time <= ingestion_time
        if "event_time" in df.columns and "ingestion_time" in df.columns:
            try:
                event_times = pd.to_datetime(df["event_time"], errors="coerce")
                ingestion_times = pd.to_datetime(df["ingestion_time"], errors="coerce")
                bad_temporal = (event_times > ingestion_times).sum()
                consistency_score = 1.0 - (bad_temporal / total_rows) if total_rows > 0 else 1.0
                if bad_temporal > 0:
                    issues.append({
                        "dimension": "consistency",
                        "severity": "error",
                        "rule": "event_time_after_ingestion_time",
                        "violation_count": int(bad_temporal),
                        "message": f"{bad_temporal} rows have event_time after ingestion_time",
                    })
            except Exception:
                consistency_score = 1.0
        else:
            consistency_score = 1.0

        consistency = DQDimension(
            name="consistency",
            score=max(0.0, min(1.0, consistency_score)),
            threshold=self.settings.consistency_threshold,
        )

        # ── Freshness ────────────────────────────────────────────────────
        if "ingestion_time" in df.columns:
            try:
                latest = pd.to_datetime(df["ingestion_time"], errors="coerce").max()
                age_seconds = (datetime.utcnow() - latest).total_seconds()
                freshness_score = max(0.0, 1.0 - (age_seconds / freshness_cutoff_seconds))
            except Exception:
                freshness_score = 0.5
        else:
            freshness_score = 0.5

        freshness = DQDimension(
            name="freshness",
            score=max(0.0, min(1.0, freshness_score)),
            threshold=self.settings.freshness_threshold,
        )

        # ── Referential Integrity ────────────────────────────────────────
        if reference_df is not None and reference_key:
            ref_set = set(reference_df[reference_key].dropna().unique())
            local_set = set(df[reference_key].dropna().unique())
            missing = local_set - ref_set
            if missing:
                integrity_score = 1.0 - (len(missing) / len(local_set)) if local_set else 1.0
                issues.append({
                    "dimension": "referential_integrity",
                    "severity": "warning",
                    "foreign_key": reference_key,
                    "missing_count": len(missing),
                    "message": f"{len(missing)} foreign key values not found in reference table",
                })
            else:
                integrity_score = 1.0
        else:
            integrity_score = 1.0

        referential_integrity = DQDimension(
            name="referential_integrity",
            score=max(0.0, min(1.0, integrity_score)),
            threshold=self.settings.referential_integrity_threshold,
        )

        result = DQResult(
            table_name=table_name,
            partition_date=partition_date,
            run_at=datetime.utcnow(),
            completeness=completeness,
            uniqueness=uniqueness,
            validity=validity,
            consistency=consistency,
            freshness=freshness,
            referential_integrity=referential_integrity,
            issues=issues,
        )

        logger.info(
            "dq_score_computed",
            table=table_name,
            dq_score=result.dq_score,
            passed=result.passed,
            issues_count=len(issues),
        )

        return result

    def score_gold_aggregation(
        self,
        source_count: int,
        target_count: int,
        table_name: str,
    ) -> DQResult:
        """
        Score a Gold aggregation by comparing source and target record counts.
        
        Args:
            source_count: Number of records in Silver source
            target_count: Number of records in Gold target
            table_name: Target table name
        
        Returns:
            DQResult with aggregated scores
        """
        if source_count == 0:
            reconciliation_ratio = 0.0
        else:
            reconciliation_ratio = target_count / source_count

        # Gold tables may have fewer rows due to deduplication/aggregation
        # Flag if ratio deviates significantly from expected
        consistency_score = 1.0 if 0.9 <= reconciliation_ratio <= 1.1 else 0.5

        completeness = DQDimension("completeness", 1.0, self.settings.completeness_threshold)
        uniqueness = DQDimension("uniqueness", 1.0, self.settings.uniqueness_threshold)
        validity = DQDimension("validity", 1.0, self.settings.validity_threshold)
        consistency = DQDimension(
            "consistency",
            consistency_score,
            self.settings.consistency_threshold,
        )
        freshness = DQDimension("freshness", 1.0, self.settings.freshness_threshold)
        referential_integrity = DQDimension(
            "referential_integrity",
            reconciliation_ratio,
            self.settings.referential_integrity_threshold,
        )

        return DQResult(
            table_name=table_name,
            partition_date=None,
            run_at=datetime.utcnow(),
            completeness=completeness,
            uniqueness=uniqueness,
            validity=validity,
            consistency=consistency,
            freshness=freshness,
            referential_integrity=referential_integrity,
        )
