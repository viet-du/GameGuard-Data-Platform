"""Tests for the alerting layer: ML detector, AlertService and RiskScorer ML weight."""

from __future__ import annotations

import sys
import os
from types import SimpleNamespace
from unittest.mock import patch

import pytest

sys.path.insert(0, os.path.join(os.path.dirname(__file__), "..", "..", "..", "shared"))

from gameguard_common.config import AlertSettings, MLDetectionSettings, RiskScoreSettings

from detection_engine.alerting.alert_service import AlertService, RISK_LEVEL_RANK
from detection_engine.detectors.ml import MLDetector, MLSignal
from detection_engine.risk.scorer import RiskScorer


# ── Fixtures ────────────────────────────────────────────────────────────────

def make_risk_result(risk_level: str = "REVIEW", risk_score: float = 0.7):
    """Build a minimal object exposing the RiskScoreResult interface."""
    return SimpleNamespace(
        player_id="P001",
        match_id="M001",
        risk_score=risk_score,
        risk_level=risk_level,
        detector_version="v1.0.0",
        feature_version="v1.0.0",
        statistical_signals=[],
        rule_signals=[],
        behavioral_score=0.0,
        persistence_score=0.0,
        contextual_score=0.0,
        is_new_case=True,
        top_signals=[],
    )


def population(n: int = 40):
    """Build a synthetic population of feature dicts."""
    return [
        {
            "player_id": f"P{i:03d}",
            "kills": 5.0 + (i % 5),
            "deaths": 3.0,
            "headshot_rate": 0.30,
            "kd_ratio": 1.5,
            "accuracy": 0.28,
            "avg_damage": 45.0,
        }
        for i in range(n)
    ]


# ── MLDetector ─────────────────────────────────────────────────────────────

class TestMLDetector:
    def test_fit_returns_false_with_too_few_samples(self):
        detector = MLDetector(MLDetectionSettings(min_training_samples=20))
        assert detector.fit(population(5)) is False
        assert detector.is_ready() is False

    def test_fit_returns_false_with_empty_population(self):
        detector = MLDetector(MLDetectionSettings(min_training_samples=20))
        assert detector.fit([]) is False

    def test_fit_succeeds_with_enough_samples(self):
        detector = MLDetector(MLDetectionSettings(min_training_samples=20))
        assert detector.fit(population(40)) is True
        assert detector.is_ready() is True
        assert detector.trained_on == 40

    def test_fit_disabled_by_config(self):
        detector = MLDetector(MLDetectionSettings(enable_ml_signal=False))
        assert detector.fit(population(40)) is False

    def test_score_without_model_returns_neutral_signal(self):
        detector = MLDetector(MLDetectionSettings())
        signal = detector.score({"kills": 10})
        assert signal.anomaly_score == 0.0
        assert signal.is_anomalous is False
        assert signal.details.get("reason") == "model_not_trained"

    def test_score_returns_contributions(self):
        detector = MLDetector(MLDetectionSettings(min_training_samples=20))
        detector.fit(population(40))
        signal = detector.score(
            {
                "kills": 5.0,
                "deaths": 3.0,
                "headshot_rate": 0.30,
                "kd_ratio": 1.5,
                "accuracy": 0.28,
                "avg_damage": 45.0,
            }
        )
        assert 0.0 <= signal.anomaly_score <= 1.0
        assert signal.model_name == "isolation_forest"
        assert isinstance(signal.feature_contributions, dict)

    def test_outlier_scores_higher_than_normal(self):
        detector = MLDetector(MLDetectionSettings(min_training_samples=20))
        detector.fit(population(40))

        normal = detector.score(
            {"kills": 5.0, "deaths": 3.0, "headshot_rate": 0.30,
             "kd_ratio": 1.5, "accuracy": 0.28, "avg_damage": 45.0}
        )
        outlier = detector.score(
            {"kills": 82.0, "deaths": 0.0, "headshot_rate": 1.02,
             "kd_ratio": 82.0, "accuracy": 0.95, "avg_damage": 300.0}
        )
        assert outlier.anomaly_score > normal.anomaly_score

    def test_fit_with_feedback_merges_snapshot(self):
        detector = MLDetector(MLDetectionSettings(min_training_samples=20))
        feedback = [
            {
                "player_id": "P001",
                "label": "positive",
                "feature_snapshot": {"kills": 99.0},
            }
        ]
        assert detector.fit(population(40), feedback=feedback) is True
        assert detector.is_ready()


# ── AlertService.should_alert ──────────────────────────────────────────────

class TestAlertServiceShouldAlert:
    def test_normal_never_alerts(self):
        service = AlertService(AlertSettings(alert_min_risk_level="REVIEW"))
        assert service.should_alert(make_risk_result("NORMAL")) is False

    def test_review_alerts(self):
        service = AlertService(AlertSettings(alert_min_risk_level="REVIEW"))
        assert service.should_alert(make_risk_result("REVIEW")) is True

    def test_high_risk_alerts(self):
        service = AlertService(AlertSettings(alert_min_risk_level="REVIEW"))
        assert service.should_alert(make_risk_result("HIGH_RISK")) is True

    def test_disabled_service_never_alerts(self):
        service = AlertService(AlertSettings(enabled=False))
        assert service.should_alert(make_risk_result("HIGH_RISK")) is False

    def test_high_threshold_filters_review(self):
        service = AlertService(AlertSettings(alert_min_risk_level="HIGH_RISK"))
        assert service.should_alert(make_risk_result("REVIEW")) is False
        assert service.should_alert(make_risk_result("HIGH_RISK")) is True

    def test_risk_level_rank_ordering(self):
        assert RISK_LEVEL_RANK["NORMAL"] < RISK_LEVEL_RANK["REVIEW"]
        assert RISK_LEVEL_RANK["REVIEW"] < RISK_LEVEL_RANK["HIGH_RISK"]


# ── AlertService.emit ──────────────────────────────────────────────────────

class TestAlertServiceEmit:
    def test_emit_returns_none_below_threshold(self):
        service = AlertService(AlertSettings(alert_min_risk_level="REVIEW"))
        with patch.object(service, "_create_case"), \
             patch.object(service, "_persist_alert") as persist, \
             patch.object(service, "_publish") as publish:
            result = service.emit(make_risk_result("NORMAL"))
        assert result is None
        persist.assert_not_called()
        publish.assert_not_called()

    def test_emit_records_and_publishes(self):
        service = AlertService(AlertSettings(alert_min_risk_level="REVIEW"))
        ml = MLSignal(
            model_name="isolation_forest",
            anomaly_score=0.91,
            is_anomalous=True,
            threshold=0.5,
            feature_contributions={"kills": 0.6},
            weight=0.15,
        )
        with patch.object(service, "_create_case", return_value="case_abc"), \
             patch.object(service, "_persist_alert", return_value="alert_xyz"), \
             patch.object(service, "_publish") as publish:
            result = service.emit(make_risk_result("HIGH_RISK", 0.92), ml)

        assert result is not None
        assert result["case_id"] == "case_abc"
        assert result["alert_id"] == "alert_xyz"
        assert result["severity"] == "HIGH_RISK"
        assert result["model_name"] == "isolation_forest"
        assert result["anomaly_score"] == 0.91
        assert result["action_taken"] == "case_created"
        publish.assert_called_once()

    def test_emit_without_case_still_alerts(self):
        service = AlertService(AlertSettings(alert_min_risk_level="REVIEW"))
        with patch.object(service, "_create_case", return_value=None), \
             patch.object(service, "_persist_alert", return_value="alert_1"), \
             patch.object(service, "_publish"):
            result = service.emit(make_risk_result("REVIEW"))
        assert result is not None
        assert result["case_id"] is None
        assert result["action_taken"] == "alert_only"

    def test_emit_never_raises_when_subsystems_fail(self):
        """A failing dependency must not abort the detection run."""
        import sys
        from types import ModuleType

        # Stub out the kafka module: the real one needs the kafka client
        # library, which is irrelevant to the error-handling behaviour
        # under test.
        fake_kafka = ModuleType("gameguard_common.kafka")

        class _Boom:
            def send_event(self, *args, **kwargs):
                raise OSError("unreachable")

        fake_kafka.KafkaClient = _Boom

        service = AlertService(AlertSettings(alert_min_risk_level="REVIEW"))
        original = sys.modules.get("gameguard_common.kafka")
        sys.modules["gameguard_common.kafka"] = fake_kafka
        try:
            # Patch the *external* dependencies the helpers talk to, so the
            # helpers themselves exercise their own error handling.
            with patch("urllib.request.urlopen", side_effect=OSError("unreachable")), \
                 patch("psycopg2.connect", side_effect=OSError("unreachable")):
                result = service.emit(make_risk_result("HIGH_RISK"))
        finally:
            if original is not None:
                sys.modules["gameguard_common.kafka"] = original
            else:
                sys.modules.pop("gameguard_common.kafka", None)

        # The alert is still emitted (with a locally generated id) even
        # though every downstream system failed.
        assert result is not None
        assert result["severity"] == "HIGH_RISK"


# ── RiskScorer ML weight ───────────────────────────────────────────────────

class TestRiskScorerML:
    def _scorer(self):
        return RiskScorer(RiskScoreSettings())

    def test_ml_signal_increases_risk_score(self):
        scorer = self._scorer()
        base = scorer.compute_risk_score(
            player_id="P001", match_id="M001",
            statistical_signals=[], rule_signals=[],
            behavioral_score=0.5, persistence_score=0.0, contextual_score=0.0,
        )
        with_ml = scorer.compute_risk_score(
            player_id="P001", match_id="M001",
            statistical_signals=[], rule_signals=[],
            behavioral_score=0.5, persistence_score=0.0, contextual_score=0.0,
            ml_signal={"anomaly_score": 0.9, "is_anomalous": True},
        )
        assert with_ml.risk_score > base.risk_score

    def test_ml_signal_appears_in_top_signals(self):
        scorer = self._scorer()
        result = scorer.compute_risk_score(
            player_id="P001", match_id="M001",
            statistical_signals=[], rule_signals=[],
            behavioral_score=0.0, persistence_score=0.0, contextual_score=0.0,
            ml_signal={"anomaly_score": 0.9, "is_anomalous": True},
        )
        types = [s.get("type") for s in result.top_signals]
        assert "ml" in types
        assert result.ml_signal is not None

    def test_non_anomalous_ml_signal_is_damped(self):
        scorer = self._scorer()
        result = scorer.compute_risk_score(
            player_id="P001", match_id="M001",
            statistical_signals=[], rule_signals=[],
            behavioral_score=0.0, persistence_score=0.0, contextual_score=0.0,
            ml_signal={"anomaly_score": 0.9, "is_anomalous": False},
        )
        # 0.9 is capped at 0.25 when the model says the player is fine.
        assert result.risk_score <= 0.25 * scorer.settings.weight_ml_anomaly + 1e-9

    def test_risk_score_stays_within_bounds(self):
        scorer = self._scorer()
        result = scorer.compute_risk_score(
            player_id="P001", match_id="M001",
            statistical_signals=[{"z_score": 99.0}], rule_signals=[],
            behavioral_score=1.0, persistence_score=1.0, contextual_score=1.0,
            ml_signal={"anomaly_score": 1.0, "is_anomalous": True},
        )
        assert 0.0 <= result.risk_score <= 1.0

    def test_ml_signal_in_record(self):
        scorer = self._scorer()
        result = scorer.compute_risk_score(
            player_id="P001", match_id="M001",
            statistical_signals=[], rule_signals=[],
            behavioral_score=0.0, persistence_score=0.0, contextual_score=0.0,
            ml_signal={"anomaly_score": 0.7, "is_anomalous": True},
        )
        record = result.to_record()
        assert "ml_signal" in record
        assert record["ml_signal"]["anomaly_score"] == 0.7


if __name__ == "__main__":
    pytest.main([__file__, "-v"])
