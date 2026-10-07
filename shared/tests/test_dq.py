"""
Tests for Data Quality scoring.
"""

import pytest
import pandas as pd
from datetime import datetime, timedelta

from gameguard_common.dq import DQScorer, DQResult, DQDimension


class TestDQScorer:
    """Tests for the DQScorer class."""

    @pytest.fixture
    def clean_df(self):
        """A clean DataFrame with no DQ issues."""
        return pd.DataFrame({
            "event_id": [f"evt_{i}" for i in range(100)],
            "player_id": [f"P{i % 10}" for i in range(100)],
            "match_id": [f"M{i % 20}" for i in range(100)],
            "event_time": [datetime.utcnow()] * 100,
            "ingestion_time": [datetime.utcnow()] * 100,
            "value": [i * 1.0 for i in range(100)],
        })

    @pytest.fixture
    def dirty_df(self):
        """A DataFrame with multiple DQ issues."""
        df = pd.DataFrame({
            "event_id": [f"evt_{i % 10}" for i in range(100)],  # duplicates
            "player_id": ["P001"] + [None] * 5 + ["P006"] * 94,  # nulls
            "match_id": [f"M{i}" for i in range(100)],
            "event_time": [datetime.utcnow()] * 100,
            "ingestion_time": [datetime.utcnow() - timedelta(hours=2)] * 100,  # stale
            "value": [""] * 10 + [str(i) for i in range(10, 100)],  # empty strings
        })
        return df

    def test_clean_df_passes_all_checks(self, clean_df):
        """A clean DataFrame passes all DQ checks."""
        scorer = DQScorer()
        result = scorer.score_table(
            clean_df,
            "test_table",
            primary_key="event_id",
            required_columns=["event_id", "player_id", "match_id"],
        )
        assert result.passed is True
        assert result.dq_score >= 0.95
        assert result.uniqueness.score >= 0.99

    def test_dirty_df_fails_some_checks(self, dirty_df):
        """A dirty DataFrame fails relevant checks."""
        scorer = DQScorer()
        result = scorer.score_table(
            dirty_df,
            "test_dirty_table",
            primary_key="event_id",
            required_columns=["event_id", "player_id"],
        )
        assert len(result.issues) > 0
        assert result.uniqueness.score < 1.0
        assert result.completeness.score < 1.0

    def test_completeness_threshold(self):
        """Completeness respects the configured threshold."""
        scorer = DQScorer()
        # 10% null rate
        df = pd.DataFrame({
            "event_id": [f"evt_{i}" for i in range(100)],
            "player_id": ["P001"] * 90 + [None] * 10,
            "match_id": [f"M{i}" for i in range(100)],
            "event_time": [datetime.utcnow()] * 100,
            "ingestion_time": [datetime.utcnow()] * 100,
        })
        result = scorer.score_table(df, "test", required_columns=["player_id"])
        assert result.completeness.score == pytest.approx(0.90, abs=0.01)

    def test_dq_score_weighted(self):
        """DQ score uses configured weights."""
        scorer = DQScorer()
        df = pd.DataFrame({
            "event_id": [f"evt_{i}" for i in range(100)],
            "player_id": [f"P{i}" for i in range(100)],
            "match_id": [f"M{i}" for i in range(100)],
            "event_time": [datetime.utcnow()] * 100,
            "ingestion_time": [datetime.utcnow()] * 100,
        })
        result = scorer.score_table(
            df,
            "test",
            primary_key="event_id",
            required_columns=["player_id"],
        )
        # All dimensions should be at perfect score
        assert result.dq_score == pytest.approx(1.0, abs=0.01)

    def test_gold_aggregation_reconciliation(self):
        """Gold aggregation reconciliation works."""
        scorer = DQScorer()
        result = scorer.score_gold_aggregation(
            source_count=1000,
            target_count=980,
            table_name="fact_player_daily",
        )
        # Within 10% tolerance
        assert result.consistency.score >= 0.9
        assert result.dq_score >= 0.8


class TestDQDimension:
    """Tests for DQDimension dataclass."""

    def test_passed_when_above_threshold(self):
        """Dimension passes when score >= threshold."""
        dim = DQDimension(name="completeness", score=0.96, threshold=0.95)
        assert dim.passed is True

    def test_failed_when_below_threshold(self):
        """Dimension fails when score < threshold."""
        dim = DQDimension(name="uniqueness", score=0.97, threshold=0.99)
        assert dim.passed is False
