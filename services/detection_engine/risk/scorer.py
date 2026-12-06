"""
Risk scoring engine.

Implements the composite risk score from the proposal:
    risk_score = weighted(
        statistical_anomaly,
        rule_anomaly,
        behavioral_consistency,
        persistence,
        contextual_evidence
    )

Every score includes detector_version and feature_version for auditability.
"""

from __future__ import annotations

from dataclasses import dataclass, field
from typing import Any, Optional
from datetime import datetime

from gameguard_common.config import RiskScoreSettings, get_settings
from gameguard_common.logging import get_logger

logger = get_logger(__name__)


@dataclass
class RiskScoreResult:
    """Complete risk scoring result."""
    player_id: str
    match_id: Optional[str]
    risk_score: float  # 0.0 - 1.0
    risk_level: str  # NORMAL, REVIEW, HIGH_RISK
    detector_version: str
    feature_version: str
    statistical_signals: list[dict[str, Any]] = field(default_factory=list)
    rule_signals: list[dict[str, Any]] = field(default_factory=list)
    behavioral_score: float = 0.0
    persistence_score: float = 0.0
    contextual_score: float = 0.0
    ml_signal: Optional[dict[str, Any]] = None
    is_new_case: bool = True
    scored_at: datetime = field(default_factory=datetime.utcnow)
    top_signals: list[dict[str, Any]] = field(default_factory=list)

    def to_record(self) -> dict[str, Any]:
        """Convert to a dictionary for storage."""
        return {
            "player_id": self.player_id,
            "match_id": self.match_id,
            "risk_score": self.risk_score,
            "risk_level": self.risk_level,
            "detector_version": self.detector_version,
            "feature_version": self.feature_version,
            "statistical_signals": self.statistical_signals,
            "rule_signals": self.rule_signals,
            "behavioral_score": self.behavioral_score,
            "persistence_score": self.persistence_score,
            "contextual_score": self.contextual_score,
            "ml_signal": self.ml_signal,
            "top_signals": self.top_signals,
            "is_new_case": self.is_new_case,
            "scored_at": self.scored_at.isoformat(),
        }


class RiskScorer:
    """
    Composite risk scorer for player anomaly investigation.
    
    Combines statistical, rule-based, behavioral, persistence, and contextual
    signals into a single risk score. Designed to prioritize investigation
    queue rather than make automatic decisions.
    
    The risk score is NOT a binary classification — it is a continuous score
    used to rank cases for human review.
    """

    def __init__(self, settings: Optional[RiskScoreSettings] = None):
        self.settings = settings or get_settings().risk

    def compute_risk_score(
        self,
        player_id: str,
        match_id: Optional[str],
        statistical_signals: list[dict[str, Any]],
        rule_signals: list[dict[str, Any]],
        behavioral_score: float,
        persistence_score: float,
        contextual_score: float,
        ml_signal: Optional[dict[str, Any]] = None,
        detector_version: Optional[str] = None,
        feature_version: Optional[str] = None,
        recent_case_count: int = 0,
    ) -> RiskScoreResult:
        """
        Compute the composite risk score.

        Args:
            player_id: Player identifier
            match_id: Match identifier
            statistical_signals: List of statistical anomaly signals
            rule_signals: List of triggered rule signals
            behavioral_score: Score from behavioral consistency check (0-1)
            persistence_score: Score from cross-match recurrence (0-1)
            contextual_score: Score from contextual evidence (0-1)
            ml_signal: Optional ML detector signal (Isolation Forest). Expected
                shape: {"anomaly_score": float, "is_anomalous": bool, ...}
            detector_version: Version of the detection pipeline
            feature_version: Version of the feature pipeline
            recent_case_count: Number of recent cases for this player

        Returns:
            RiskScoreResult with full scoring breakdown
        """
        w = self.settings

        # Aggregate statistical anomaly score (max of signals)
        if statistical_signals:
            stat_score = max(
                (s.get("z_score", 0) / w.weight_statistical_anomaly) if s.get("z_score", 0) > w.weight_statistical_anomaly * 3
                else 0.0
                for s in statistical_signals
            )
            stat_score = min(stat_score, 1.0)
        else:
            stat_score = 0.0

        # Aggregate rule anomaly score (weighted by confidence)
        if rule_signals:
            rule_score = sum(
                s.get("confidence", 0) * s.get("weight", 0.2)
                for s in rule_signals
            )
            rule_score = min(rule_score, 1.0)
        else:
            rule_score = 0.0

        # Aggregate ML anomaly score. Only the anomalous fraction of the
        # model's own score contributes — a model that says everything is
        # fine must not dilute the composite score.
        if ml_signal:
            ml_score = float(ml_signal.get("anomaly_score", 0.0) or 0.0)
            if not ml_signal.get("is_anomalous", False):
                ml_score = min(ml_score, 0.25)
            ml_score = min(max(ml_score, 0.0), 1.0)
        else:
            ml_score = 0.0

        # Compute weighted composite
        risk_score = (
            w.weight_statistical_anomaly * stat_score
            + w.weight_rule_anomaly * rule_score
            + w.weight_behavioral_consistency * behavioral_score
            + w.weight_persistence * persistence_score
            + w.weight_contextual_evidence * contextual_score
            + w.weight_ml_anomaly * ml_score
        )

        risk_score = min(max(risk_score, 0.0), 1.0)

        # Determine risk level
        if risk_score >= w.high_risk_threshold:
            risk_level = "HIGH_RISK"
        elif risk_score >= w.review_queue_threshold:
            risk_level = "REVIEW"
        else:
            risk_level = "NORMAL"

        # Determine if this is a new case
        is_new_case = (
            risk_level in ("REVIEW", "HIGH_RISK")
            and recent_case_count == 0
        )

        # Build top signals (top 5 by contribution)
        all_signals = []
        for s in statistical_signals:
            s_copy = dict(s)
            s_copy["type"] = "statistical"
            s_copy["contribution"] = s.get("z_score", 0) / 3 * w.weight_statistical_anomaly
            all_signals.append(s_copy)
        for s in rule_signals:
            s_copy = dict(s)
            s_copy["type"] = "rule"
            s_copy["contribution"] = s.get("confidence", 0) * s.get("weight", 0.2)
            all_signals.append(s_copy)
        if ml_signal:
            ml_copy = dict(ml_signal)
            ml_copy["type"] = "ml"
            ml_copy["contribution"] = ml_score * w.weight_ml_anomaly
            all_signals.append(ml_copy)

        all_signals.sort(key=lambda x: x.get("contribution", 0), reverse=True)
        top_signals = all_signals[:5]

        logger.info(
            "risk_score_computed",
            player_id=player_id,
            match_id=match_id,
            risk_score=round(risk_score, 4),
            risk_level=risk_level,
            is_new_case=is_new_case,
            signal_count=len(all_signals),
            ml_score=round(ml_score, 4),
        )

        return RiskScoreResult(
            player_id=player_id,
            match_id=match_id,
            risk_score=risk_score,
            risk_level=risk_level,
            detector_version=detector_version or "v1.0.0",
            feature_version=feature_version or "v1.0.0",
            statistical_signals=statistical_signals,
            rule_signals=rule_signals,
            behavioral_score=behavioral_score,
            persistence_score=persistence_score,
            contextual_score=contextual_score,
            ml_signal=ml_signal,
            is_new_case=is_new_case,
            top_signals=top_signals,
        )

    def determine_queue(
        self,
        risk_score: float,
        risk_level: str,
    ) -> str:
        """
        Determine which queue a case should enter.
        
        Returns:
            Queue name: "NORMAL", "REVIEW", "HIGH_RISK"
        """
        return risk_level
