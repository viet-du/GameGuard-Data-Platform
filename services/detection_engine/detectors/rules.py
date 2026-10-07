"""
Rule-based anomaly detection.

Implements deterministic rule checks based on game-domain knowledge.
Rules fire when specific conditions are met (e.g., impossible accuracy, speed hack, etc.).
"""

from __future__ import annotations

from dataclasses import dataclass, field
from typing import Any


@dataclass
class RuleSignal:
    """Result of a rule check."""
    rule_name: str
    rule_type: str
    triggered: bool
    confidence: float  # 0.0 - 1.0
    severity: str  # LOW, MEDIUM, HIGH, CRITICAL
    details: dict[str, Any]
    weight: float


@dataclass
class RuleSet:
    """A collection of rules with shared context."""
    rules: list[callable] = field(default_factory=list)
    signals: list[RuleSignal] = field(default_factory=list)

    def add_signal(self, signal: RuleSignal) -> None:
        self.signals.append(signal)


# ── Detection Rules ─────────────────────────────────────────────────────────────

class DetectionRules:
    """
    Domain-consistency rule checks.
    
    Each rule is a pure function that takes player stats and returns
    a RuleSignal. Rules are designed to be explainable and auditable.
    """

    @staticmethod
    def check_impossible_accuracy(
        accuracy: float,
        headshot_rate: float,
        player_id: str,
    ) -> RuleSignal:
        """
        Check for unrealistically high accuracy combined with headshot rate.
        
        This is a strong indicator of aim assistance.
        Thresholds based on legitimate elite-player benchmarks.
        """
        ACCURACY_THRESHOLD = 0.65
        HEADSHOT_RATE_THRESHOLD = 0.55
        COMBINED_WEIGHT = 0.30

        triggered = accuracy >= ACCURACY_THRESHOLD and headshot_rate >= HEADSHOT_RATE_THRESHOLD

        return RuleSignal(
            rule_name="impossible_accuracy",
            rule_type="domain_consistency",
            triggered=triggered,
            confidence=0.9 if triggered else 0.0,
            severity="CRITICAL" if (accuracy > 0.75 and headshot_rate > 0.65) else "HIGH",
            details={
                "accuracy": accuracy,
                "headshot_rate": headshot_rate,
                "accuracy_threshold": ACCURACY_THRESHOLD,
                "headshot_threshold": HEADSHOT_RATE_THRESHOLD,
            },
            weight=COMBINED_WEIGHT if triggered else 0.0,
        )

    @staticmethod
    def check_unusual_kd_ratio(
        kills: int,
        deaths: int,
        player_avg_kills: float,
        player_avg_deaths: float,
        player_id: str,
    ) -> RuleSignal:
        """
        Check for K/D ratio that significantly exceeds the player's historical average.
        
        A spike in K/D when the player normally has moderate performance is suspicious.
        """
        if deaths == 0:
            kd_ratio = kills * 1.0
        else:
            kd_ratio = kills / deaths

        if player_avg_deaths > 0:
            historical_kd = player_avg_kills / player_avg_deaths
        else:
            historical_kd = player_avg_kills

        # Flag if current K/D is 3x the historical average
        threshold_multiplier = 3.0
        triggered = historical_kd > 0 and kd_ratio >= historical_kd * threshold_multiplier

        return RuleSignal(
            rule_name="unusual_kd_spike",
            rule_type="behavioral_spike",
            triggered=triggered,
            confidence=0.8 if triggered else 0.0,
            severity="HIGH" if kd_ratio > 5 else "MEDIUM",
            details={
                "current_kd": kd_ratio,
                "historical_kd": historical_kd,
                "kills": kills,
                "deaths": deaths,
            },
            weight=0.25 if triggered else 0.0,
        )

    @staticmethod
    def check_perfect_tracking(
        shots_fired: int,
        shots_hit: int,
        distance: float,
        player_id: str,
    ) -> RuleSignal:
        """
        Check for suspiciously perfect accuracy at long distances.
        
        No human can maintain 100% accuracy, especially at range.
        """
        if shots_fired == 0:
            return RuleSignal(
                rule_name="perfect_tracking",
                rule_type="physics_violation",
                triggered=False,
                confidence=0.0,
                severity="LOW",
                details={},
                weight=0.0,
            )

        accuracy = shots_hit / shots_fired

        # Flag 100% accuracy or near-perfect at distance
        triggered = accuracy >= 0.98 and shots_fired >= 5 and distance >= 100

        return RuleSignal(
            rule_name="perfect_tracking",
            rule_type="physics_violation",
            triggered=triggered,
            confidence=0.95 if triggered else 0.0,
            severity="CRITICAL" if accuracy >= 1.0 else "HIGH",
            details={
                "accuracy": accuracy,
                "shots_fired": shots_fired,
                "shots_hit": shots_hit,
                "distance": distance,
            },
            weight=0.35 if triggered else 0.0,
        )

    @staticmethod
    def check_reaction_time_anomaly(
        avg_reaction_ms: float,
        player_baseline_ms: float,
        player_id: str,
    ) -> RuleSignal:
        """
        Check for reaction times that are inhumanly fast.
        
        Human physiological limit is ~150ms for visual reaction.
        Anything below 120ms is highly suspicious.
        """
        HUMAN_MIN_REACTION_MS = 120
        TRIGGER_THRESHOLD_MS = 100

        triggered = avg_reaction_ms < TRIGGER_THRESHOLD_MS

        return RuleSignal(
            rule_name="impossible_reaction_time",
            rule_type="physics_violation",
            triggered=triggered,
            confidence=0.9 if triggered else 0.0,
            severity="CRITICAL" if avg_reaction_ms < HUMAN_MIN_REACTION_MS else "HIGH",
            details={
                "avg_reaction_ms": avg_reaction_ms,
                "player_baseline_ms": player_baseline_ms,
                "human_min_ms": HUMAN_MIN_REACTION_MS,
            },
            weight=0.30 if triggered else 0.0,
        )

    @staticmethod
    def check_movement_consistency(
        position_updates: int,
        movement_std: float,
        player_avg_std: float,
        player_id: str,
    ) -> RuleSignal:
        """
        Check for suspiciously uniform movement patterns.
        
        Bot-assisted players often have unnaturally smooth/constant movement.
        Human movement has natural variance.
        """
        # Flag if movement std is suspiciously low compared to player baseline
        triggered = player_avg_std > 0 and movement_std < player_avg_std * 0.2

        return RuleSignal(
            rule_name="mechanical_movement",
            rule_type="behavioral_pattern",
            triggered=triggered,
            confidence=0.7 if triggered else 0.0,
            severity="MEDIUM",
            details={
                "movement_std": movement_std,
                "player_avg_std": player_avg_std,
                "position_updates": position_updates,
            },
            weight=0.15 if triggered else 0.0,
        )

    @staticmethod
    def check_session_intensity(
        matches_per_hour: float,
        player_avg_matches_per_hour: float,
        player_id: str,
    ) -> RuleSignal:
        """
        Check for unusually high session intensity.
        
        Players running automated tools may play continuously without breaks.
        """
        triggered = (player_avg_matches_per_hour > 0 and
                    matches_per_hour >= player_avg_matches_per_hour * 3)

        return RuleSignal(
            rule_name="session_intensity_anomaly",
            rule_type="behavioral_pattern",
            triggered=triggered,
            confidence=0.6 if triggered else 0.0,
            severity="LOW" if matches_per_hour < 6 else "MEDIUM",
            details={
                "matches_per_hour": matches_per_hour,
                "player_avg": player_avg_matches_per_hour,
            },
            weight=0.10 if triggered else 0.0,
        )

    @staticmethod
    def evaluate_all(
        player_stats: dict[str, Any],
        player_baseline: dict[str, Any],
        player_id: str,
    ) -> list[RuleSignal]:
        """
        Run all rule checks for a player.
        
        Args:
            player_stats: Current match stats
            player_baseline: Player's historical baseline
            player_id: Player identifier
        
        Returns:
            List of triggered RuleSignals
        """
        signals = []

        # Accuracy + headshot check
        accuracy = player_stats.get("accuracy", 0)
        headshot_rate = player_stats.get("headshot_rate", 0)
        signals.append(
            DetectionRules.check_impossible_accuracy(accuracy, headshot_rate, player_id)
        )

        # K/D spike
        kills = player_stats.get("kills", 0)
        deaths = player_stats.get("deaths", 1)
        avg_kills = player_baseline.get("avg_kills", 5.0)
        avg_deaths = player_baseline.get("avg_deaths", 5.0)
        signals.append(
            DetectionRules.check_unusual_kd_ratio(
                kills, deaths, avg_kills, avg_deaths, player_id
            )
        )

        # Perfect tracking
        shots_fired = player_stats.get("shots_fired", 0)
        shots_hit = player_stats.get("shots_hit", 0)
        avg_distance = player_stats.get("avg_distance", 50.0)
        signals.append(
            DetectionRules.check_perfect_tracking(shots_fired, shots_hit, avg_distance, player_id)
        )

        # Session intensity
        matches_per_hour = player_stats.get("matches_per_hour", 0)
        avg_matches_per_hour = player_baseline.get("matches_per_hour", 1.0)
        signals.append(
            DetectionRules.check_session_intensity(
                matches_per_hour, avg_matches_per_hour, player_id
            )
        )

        return [s for s in signals if s.triggered]
