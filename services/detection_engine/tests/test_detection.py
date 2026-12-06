"""
Tests for the detection engine: rule-based, statistical, peer-group baseline,
advanced (MAD / percentile) detectors, và RiskScorer.

Mục tiêu: chứng minh lớp phát hiện bất thường hoạt động đúng, có giải thích,
và cohort gian lận luôn được xếp hạng cao hơn cohort bình thường.
"""

from __future__ import annotations

import os
import sys

import pytest

sys.path.insert(0, os.path.join(os.path.dirname(__file__), "..", "..", "..", "shared"))

from detection_engine.detectors.rules import DetectionRules
from detection_engine.detectors.statistical import StatisticalDetector
from detection_engine.detectors.baselines import BaselineBuilder
from detection_engine.detectors.advanced import (
    MADDetector,
    PercentileBoostDetector,
    MultiSignalAggregator,
)
from detection_engine.risk.scorer import RiskScorer


# ── Helpers ───────────────────────────────────────────────────────────────────

def _peer_baseline(n: int = 100, mean: float = 0.30, std: float = 0.08) -> list[float]:
    """Baseline của peer group bình thường — phân phối xấp xỉ chuẩn quanh mean."""
    import random
    rng = random.Random(42)  # deterministic để test ổn định
    return [mean + rng.gauss(0, std) for _ in range(n)]


def _player_stats(
    kills: int = 10,
    deaths: int = 8,
    hits: int = 60,
    misses: int = 100,
    headshot_kills: int = 12,
    accuracy: float = 0.30,
    headshot_rate: float = 0.20,
) -> dict:
    """Bộ stat tối giản theo đúng key mà aggregator sử dụng."""
    return {
        "kills": kills,
        "deaths": deaths,
        "hits": hits,
        "misses": misses,
        "headshot_kills": headshot_kills,
        "accuracy": accuracy,
        "headshot_rate": headshot_rate,
        "avg_distance": 30.0,
    }


# ── Rule-based detector ───────────────────────────────────────────────────────

class TestDetectionRules:
    """Rule dựa trên kiến thức domain game — phải giải thích được."""

    def test_impossible_accuracy_triggers_on_aimbot_profile(self):
        """Accuracy + headshot rate cực đoan → rule kích hoạt."""
        signal = DetectionRules.check_impossible_accuracy(
            accuracy=0.92,
            headshot_rate=0.78,
            player_id="P_CHEATER",
        )
        assert signal.triggered is True
        assert signal.rule_name == "impossible_accuracy"
        assert signal.confidence > 0
        assert signal.severity in {"HIGH", "CRITICAL"}
        assert signal.weight > 0
        assert signal.details  # phải kèm lý do để người review được

    def test_impossible_accuracy_does_not_trigger_on_normal_player(self):
        """Player bình thường (kỹ năng cao nhưng hợp lý) không bị flag."""
        signal = DetectionRules.check_impossible_accuracy(
            accuracy=0.42,
            headshot_rate=0.28,
            player_id="P_NORMAL",
        )
        assert signal.triggered is False
        assert signal.confidence == 0.0

    def test_unusual_kd_ratio_detects_extreme_kill_death(self):
        """K/D ratio bất thường so với trung bình của player → signal kích hoạt."""
        signal = DetectionRules.check_unusual_kd_ratio(
            kills=250,
            deaths=10,
            player_avg_kills=15.0,
            player_avg_deaths=12.0,
            player_id="P_CHEATER",
        )
        assert signal.triggered is True
        assert signal.rule_name == "unusual_kd_spike"

    def test_unusual_kd_ratio_ignores_ordinary_ratio(self):
        """K/D bình thường không kích hoạt."""
        signal = DetectionRules.check_unusual_kd_ratio(
            kills=15,
            deaths=12,
            player_avg_kills=15.0,
            player_avg_deaths=12.0,
            player_id="P_NORMAL",
        )
        assert signal.triggered is False

    def test_perfect_tracking_flags_unrealistic_precision(self):
        """Tracking hoàn hảo 100% ở tầm xa là bất thực tế."""
        signal = DetectionRules.check_perfect_tracking(
            shots_fired=100,
            shots_hit=100,
            distance=150.0,
            player_id="P_CHEATER",
        )
        assert signal.triggered is True
        assert signal.rule_name == "perfect_tracking"

    def test_perfect_tracking_ignores_short_range(self):
        """Trúng 100% ở cự ly gần không đáng ngờ (số phát bắn quá ít)."""
        signal = DetectionRules.check_perfect_tracking(
            shots_fired=3,
            shots_hit=3,
            distance=20.0,
            player_id="P_NORMAL",
        )
        assert signal.triggered is False

    def test_reaction_time_anomaly_flags_too_fast_reaction(self):
        """Phản xạ dưới 100ms là bất khả thi với con người."""
        signal = DetectionRules.check_reaction_time_anomaly(
            avg_reaction_ms=95.0,
            player_baseline_ms=280.0,
            player_id="P_CHEATER",
        )
        assert signal.triggered is True
        assert signal.rule_name == "impossible_reaction_time"

    def test_reaction_time_anomaly_ignores_normal_reaction(self):
        """Phản xạ bình thường không bị flag."""
        signal = DetectionRules.check_reaction_time_anomaly(
            avg_reaction_ms=265.0,
            player_baseline_ms=280.0,
            player_id="P_NORMAL",
        )
        assert signal.triggered is False

    def test_movement_consistency_flags_robotic_movement(self):
        """Movement hoàn hảo đồng đều bị coi là bot."""
        signal = DetectionRules.check_movement_consistency(
            position_updates=1000,
            movement_std=0.0,
            player_avg_std=4.5,
            player_id="P_BOT",
        )
        assert signal.triggered is True
        assert signal.rule_name == "mechanical_movement"

    def test_session_intensity_flags_sustained_extreme_intensity(self):
        """Cường độ phiên ≥3× trung bình bị flag."""
        signal = DetectionRules.check_session_intensity(
            matches_per_hour=40.0,
            player_avg_matches_per_hour=6.0,
            player_id="P_CHEATER",
        )
        assert signal.triggered is True
        assert signal.rule_name == "session_intensity_anomaly"

    def test_every_rule_signal_is_serialisable_dict(self):
        """Signal phải chuyển được sang dict để đưa vào evidence package."""
        signal = DetectionRules.check_impossible_accuracy(0.95, 0.8, "P_X")
        as_dict = {
            "rule_name": signal.rule_name,
            "rule_type": signal.rule_type,
            "triggered": signal.triggered,
            "confidence": signal.confidence,
            "severity": signal.severity,
            "weight": signal.weight,
        }
        assert set(as_dict) == {
            "rule_name", "rule_type", "triggered",
            "confidence", "severity", "weight",
        }


# ── Statistical detector ──────────────────────────────────────────────────────

class TestStatisticalDetector:
    """Phát hiện bất thường thống kê so với peer group."""

    def test_zscore_flags_extreme_outlier(self):
        """Giá trị vượt xa peer group → z-score lớn, signal kích hoạt."""
        detector = StatisticalDetector()
        signal = detector.detect_zscore(
            value=0.95,
            baseline=_peer_baseline(),
            signal_name="accuracy",
        )
        assert bool(signal.is_anomalous) is True
        assert abs(signal.z_score) > 3
        assert signal.signal_name == "accuracy"

    def test_zscore_does_not_flag_normal_player(self):
        """Giá trị trong phân phối peer group bình thường không bị flag."""
        detector = StatisticalDetector()
        signal = detector.detect_zscore(
            value=0.30,
            baseline=_peer_baseline(),
            signal_name="accuracy",
        )
        assert bool(signal.is_anomalous) is False

    def test_iqr_detects_outlier_beyond_fence(self):
        """IQR fence (Q3 + 1.5*IQR) bắt được giá trị ngoài khoảng."""
        detector = StatisticalDetector()
        signal = detector.detect_iqr(
            value=0.92,
            baseline=_peer_baseline(),
            signal_name="headshot_rate",
        )
        assert bool(signal.is_anomalous) is True

    def test_iqr_ignores_value_inside_fence(self):
        """Giá trị trong khoảng IQR không bị flag."""
        detector = StatisticalDetector()
        signal = detector.detect_iqr(
            value=0.31,
            baseline=_peer_baseline(),
            signal_name="headshot_rate",
        )
        assert bool(signal.is_anomalous) is False

    def test_percentile_flags_top_percentile(self):
        """Giá trị ở percentile cao nhất bị flag."""
        detector = StatisticalDetector()
        signal = detector.detect_percentile(
            value=0.99,
            baseline=_peer_baseline(),
            signal_name="kd_ratio",
        )
        assert bool(signal.is_anomalous) is True

    def test_insufficient_baseline_still_guards_against_false_positive(self):
        """Baseline quá nhỏ → detector dùng MAD robust thay vì kết luận tuyệt đối.

        Với baseline rất nhỏ và giá trị ngay giữa các phần tử, detector
        không được gắn cờ bất thường (tránh false positive do thiếu dữ liệu).
        """
        detector = StatisticalDetector()
        signal = detector.detect_zscore(
            value=0.31,
            baseline=[0.30, 0.31, 0.32],
            signal_name="accuracy",
        )
        assert bool(signal.is_anomalous) is False


# ── Peer-group baseline ───────────────────────────────────────────────────────

class TestBaselineBuilder:
    """Baseline phải được xây từ peer group cùng trình độ / vũ khí / bản đồ."""

    def _cohort(self, n: int = 60) -> list[dict]:
        cohort = []
        for i in range(n):
            cohort.append({
                "player_id": f"P{i:03d}",
                "skill_tier": "gold",
                "game_mode": "ranked",
                "weapon": "rifle",
                "map_name": "dust2",
                "accuracy": 0.25 + (i % 10) * 0.005,
                "kills": 10 + (i % 7),
                "deaths": 8 + (i % 5),
                "headshot_rate": 0.18 + (i % 6) * 0.01,
                "kd_ratio": 1.0 + (i % 9) * 0.1,
            })
        return cohort

    def test_baseline_built_from_sufficient_samples(self):
        """Đủ số mẫu trong group → baseline được xây dựng."""
        builder = BaselineBuilder(min_sample_size=30)
        baselines = builder.build_from_data(
            player_stats=self._cohort(60),
            group_by=["skill_tier", "game_mode"],
        )
        assert baselines
        baseline = next(iter(baselines.values()))
        assert baseline.sample_size == 60
        assert baseline.mean_accuracy > 0

    def test_baseline_rejects_insufficient_samples(self):
        """Group quá ít mẫu → không xây baseline (tránh so sánh với nền không đáng tin)."""
        builder = BaselineBuilder(min_sample_size=30)
        baselines = builder.build_from_data(
            player_stats=self._cohort(5),
            group_by=["skill_tier", "game_mode"],
        )
        assert not baselines

    def test_zscore_computation_against_baseline(self):
        """Z-score tính đúng: (value - mean) / std."""
        builder = BaselineBuilder(min_sample_size=5)
        baselines = builder.build_from_data(
            player_stats=self._cohort(60),
            group_by=["skill_tier", "game_mode"],
        )
        baseline = next(iter(baselines.values()))
        z = builder.compute_zscore(value=0.9, baseline=baseline, metric="accuracy")
        assert isinstance(z, float)
        assert z > 0  # giá trị cao hơn mean của peer group


# ── Advanced detectors (MAD / percentile boost) ───────────────────────────────

class TestAdvancedDetectors:
    """Detector nâng cao: robust median/MAD và percentile boost."""

    def test_mad_detects_extreme_deviation(self):
        """MAD bắt được giá trị lệch mạnh so với median."""
        detector = MADDetector()
        signal = detector.detect(
            value=0.95,
            baseline=_peer_baseline(),
            signal_name="accuracy",
        )
        assert signal.triggered is True
        assert signal.signal_name == "accuracy"

    def test_mad_ignores_normal_value(self):
        """Giá trị gần median không bị flag."""
        detector = MADDetector()
        signal = detector.detect(
            value=0.30,
            baseline=_peer_baseline(),
            signal_name="accuracy",
        )
        assert signal.triggered is False

    def test_percentile_boost_detects_top_performer(self):
        """Người chơi top percentile bị đánh dấu."""
        detector = PercentileBoostDetector()
        signal = detector.detect(
            value=0.97,
            baseline=_peer_baseline(),
            signal_name="kd_ratio",
        )
        assert signal.triggered is True

    def test_aggregator_returns_multiple_signals(self):
        """Aggregator tổng hợp nhiều tín hiệu thành danh sách."""
        aggregator = MultiSignalAggregator()
        signals = aggregator.evaluate(
            player_stats=_player_stats(
                kills=250, deaths=10, hits=980, misses=20,
                headshot_kills=230, accuracy=0.95, headshot_rate=0.82,
            ),
            player_id="P_CHEATER",
        )
        assert isinstance(signals, list)
        assert len(signals) > 0
        assert all(hasattr(s, "signal_name") for s in signals)

    def test_aggregator_ranks_cheater_above_normal(self):
        """Cohort gian lận phải đứng trên cohort bình thường (theo evaluate)."""
        aggregator = MultiSignalAggregator()
        cheater_stats = _player_stats(
            kills=250, deaths=10, hits=980, misses=20,
            headshot_kills=230, accuracy=0.95, headshot_rate=0.82,
        )
        normal_stats = _player_stats(
            kills=12, deaths=10, hits=65, misses=140,
            headshot_kills=14, accuracy=0.30, headshot_rate=0.20,
        )
        cheater_signals = aggregator.evaluate(cheater_stats, "P_CHEATER")
        normal_signals = aggregator.evaluate(normal_stats, "P_NORMAL")
        cheater_score = sum(getattr(s, "score", 0) or 0 for s in cheater_signals)
        normal_score = sum(getattr(s, "score", 0) or 0 for s in normal_signals)
        assert cheater_score > normal_score
        assert any(bool(s.triggered) for s in cheater_signals)

    def test_solo_dominator_flagged_against_peers(self):
        """Player áp đảo (kills > 3× người đứng thứ 2) bị gắn cờ solo_dominator."""
        aggregator = MultiSignalAggregator()
        cheater = _player_stats(kills=300, deaths=10, hits=980, misses=20,
                                headshot_kills=290, accuracy=0.95, headshot_rate=0.85)
        peer_a = _player_stats(kills=20, deaths=10, hits=80, misses=120,
                               headshot_kills=18, accuracy=0.32, headshot_rate=0.22)
        peer_b = _player_stats(kills=18, deaths=12, hits=75, misses=130,
                               headshot_kills=16, accuracy=0.30, headshot_rate=0.21)
        signals = aggregator.rank_against_peers(
            player_stats=cheater,
            all_player_stats=[cheater, peer_a, peer_b],
        )
        assert any(s.signal_name == "solo_dominator" for s in signals)
        assert any(bool(s.triggered) for s in signals)


# ── Risk scorer ───────────────────────────────────────────────────────────────

class TestRiskScorer:
    """Risk score phải chuẩn hoá 0–1 và có giải thích đi kèm."""

    def _score(self, **kwargs):
        scorer = RiskScorer()
        base = {
            "player_id": "P_TEST",
            "match_id": "M_TEST",
            "statistical_signals": [],
            "rule_signals": [],
            "behavioral_score": 0.0,
            "persistence_score": 0.0,
            "contextual_score": 0.0,
        }
        base.update(kwargs)
        return scorer.compute_risk_score(**base)

    def test_clean_player_gets_low_score(self):
        """Player sạch (không tín hiệu) → risk score thấp."""
        result = self._score()
        assert 0.0 <= result.risk_score <= 1.0
        assert result.risk_score < 0.3

    def test_rule_signal_raises_score(self):
        """Rule kích hoạt kéo risk score lên."""
        result = self._score(
            rule_signals=[{
                "rule_name": "impossible_accuracy",
                "confidence": 0.9,
                "weight": 0.30,
            }],
        )
        assert result.risk_score > 0

    def test_statistical_signal_raises_score(self):
        """Statistical signal kích hoạt kéo risk score lên."""
        result = self._score(
            statistical_signals=[{"z_score": 12.0}],
        )
        assert result.risk_score > 0

    def test_ml_signal_contributes_to_score(self):
        """Tín hiệu ML (Isolation Forest) góp phần vào điểm rủi ro."""
        without_ml = self._score()
        with_ml = self._score(
            ml_signal={"anomaly_score": 0.95, "is_anomalous": True},
        )
        assert with_ml.risk_score > without_ml.risk_score

    def test_ml_negative_signal_does_not_dilute_score(self):
        """Model báo bình thường không được làm loãng điểm của tín hiệu khác."""
        result = self._score(
            rule_signals=[{
                "rule_name": "impossible_accuracy",
                "confidence": 0.9,
                "weight": 0.30,
            }],
            ml_signal={"anomaly_score": 0.01, "is_anomalous": False},
        )
        assert result.risk_score > 0

    def test_score_is_bounded_in_range(self):
        """Điểm rủi ro luôn nằm trong [0, 1] dù tín hiệu cực đại."""
        result = self._score(
            statistical_signals=[{"z_score": 999.0}],
            rule_signals=[{
                "rule_name": "impossible_accuracy",
                "confidence": 1.0,
                "weight": 1.0,
            }],
            behavioral_score=1.0,
            persistence_score=1.0,
            contextual_score=1.0,
            ml_signal={"anomaly_score": 1.0, "is_anomalous": True},
        )
        assert 0.0 <= result.risk_score <= 1.0

    def test_result_carries_explanation(self):
        """Kết quả phải có lý do để người review hiểu vì sao bị flag."""
        result = self._score(
            rule_signals=[{
                "rule_name": "impossible_accuracy",
                "confidence": 0.9,
                "weight": 0.30,
            }],
        )
        assert result.top_signals
        assert isinstance(result.top_signals, list)

    def test_result_carries_risk_level(self):
        """Kết quả phải phân loại mức rủi ro để định tuyến case."""
        result = self._score(
            rule_signals=[{
                "rule_name": "impossible_accuracy",
                "confidence": 0.9,
                "weight": 0.30,
            }],
        )
        assert result.risk_level in {"NORMAL", "REVIEW", "HIGH_RISK"}

    def test_cheater_scores_higher_than_clean_player(self):
        """Cohort gian lận luôn có risk score cao hơn người chơi sạch."""
        clean = self._score(player_id="P_CLEAN")
        cheater = self._score(
            player_id="P_CHEATER",
            rule_signals=[{
                "rule_name": "impossible_accuracy",
                "confidence": 0.9,
                "weight": 0.30,
            }],
            statistical_signals=[{"z_score": 15.0}],
            behavioral_score=0.85,
            persistence_score=0.9,
            contextual_score=0.8,
            ml_signal={"anomaly_score": 0.93, "is_anomalous": True},
        )
        assert cheater.risk_score > clean.risk_score
        assert cheater.risk_level != "NORMAL"
