"""
Statistical anomaly detection.

Implements z-score, percentile, IQR, and rolling distribution-based
anomaly detection. Each detector compares a player's value against
a peer-group baseline.
"""

from __future__ import annotations

import numpy as np
from typing import Any, Optional
from dataclasses import dataclass

from gameguard_common.logging import get_logger

logger = get_logger(__name__)


@dataclass
class StatisticalSignal:
    """Result of a statistical anomaly check."""
    signal_name: str
    value: float
    baseline_mean: float
    baseline_std: float
    z_score: float
    percentile: float
    is_anomalous: bool
    threshold: float
    weight: float  # Contribution to risk score


class StatisticalDetector:
    """
    Statistical anomaly detector using z-score and percentile methods.
    
    Compares player metrics against peer-group baselines (skill tier, game mode,
    region, platform, game version).
    """

    def __init__(
        self,
        z_threshold: float = 3.0,
        percentile_threshold: float = 99.0,
        min_baseline_size: int = 30,
    ):
        """
        Initialize the detector.
        
        Args:
            z_threshold: Z-score beyond which a value is anomalous
            percentile_threshold: Percentile beyond which a value is anomalous
            min_baseline_size: Minimum baseline size to compute statistics
        """
        self.z_threshold = z_threshold
        self.percentile_threshold = percentile_threshold
        self.min_baseline_size = min_baseline_size

    def detect_zscore(
        self,
        value: float,
        baseline: list[float],
        signal_name: str,
        weight: float = 0.25,
    ) -> StatisticalSignal:
        """
        Detect anomaly using z-score method.
        
        Args:
            value: Player's value to check
            baseline: List of peer-group values
            signal_name: Name of this signal
            weight: Weight in the overall risk score
        
        Returns:
            StatisticalSignal with detection results
        """
        if len(baseline) < self.min_baseline_size:
            # Small baseline: fall back to MAD-like behavior instead of zero.
            # Compute modified z-score with median + MAD (robust to outliers).
            import statistics
            med = statistics.median(baseline) if baseline else 0.0
            deviations = [abs(x - med) for x in baseline] if baseline else [0.0]
            mad = statistics.median(deviations) if deviations else 0.0
            if mad == 0:
                mad = 1e-6
            modified_z = 0.6745 * (value - med) / mad
            # Threshold: 3.5 = Iglewicz/Hoaglin recommendation
            is_anomalous = abs(modified_z) > 3.5
            # Map modified_z to a pseudo z-score for downstream code compatibility
            return StatisticalSignal(
                signal_name=signal_name,
                value=value,
                baseline_mean=med,
                baseline_std=np.std(baseline) if baseline else 0.0,
                z_score=modified_z,
                percentile=50.0,
                is_anomalous=is_anomalous,
                threshold=self.z_threshold,
                weight=weight,
            )

        mean = np.mean(baseline)
        std = np.std(baseline)

        if std == 0:
            z_score = 0.0 if value == mean else 3.0
        else:
            z_score = (value - mean) / std

        # Percentile
        percentile = float(np.searchsorted(np.sort(baseline), value) / len(baseline) * 100)

        is_anomalous = abs(z_score) > self.z_threshold

        logger.debug(
            "zscore_check",
            signal=signal_name,
            value=value,
            z_score=z_score,
            is_anomalous=is_anomalous,
        )

        return StatisticalSignal(
            signal_name=signal_name,
            value=value,
            baseline_mean=mean,
            baseline_std=std,
            z_score=z_score,
            percentile=percentile,
            is_anomalous=is_anomalous,
            threshold=self.z_threshold,
            weight=weight,
        )

    def detect_iqr(
        self,
        value: float,
        baseline: list[float],
        signal_name: str,
        weight: float = 0.20,
        k: float = 1.5,
    ) -> StatisticalSignal:
        """
        Detect anomaly using IQR (Interquartile Range) method.
        
        Args:
            value: Player's value to check
            baseline: List of peer-group values
            signal_name: Name of this signal
            weight: Weight in the overall risk score
            k: IQR multiplier for outlier threshold (1.5 = moderate, 3.0 = extreme)
        
        Returns:
            StatisticalSignal with detection results
        """
        if len(baseline) < self.min_baseline_size:
            # Small baseline: use IQR with k=1.0 (more sensitive for small N)
            k_eff = 1.0
            import statistics
            med = statistics.median(baseline) if baseline else 0.0
            deviations = sorted([abs(x - med) for x in baseline]) if baseline else [0.0]
            q1 = deviations[len(deviations) // 4] if deviations else 0.0
            q3 = deviations[3 * len(deviations) // 4] if deviations else 0.0
            iqr = q3 - q1
            lower_bound = q1 - k_eff * iqr
            upper_bound = q3 + k_eff * iqr
            value_anomalous = value < lower_bound or value > upper_bound
            return StatisticalSignal(
                signal_name=signal_name,
                value=value,
                baseline_mean=med,
                baseline_std=iqr,
                z_score=0.0,
                percentile=50.0,
                is_anomalous=value_anomalous,
                threshold=upper_bound,
                weight=weight,
            )

        q1 = np.percentile(baseline, 25)
        q3 = np.percentile(baseline, 75)
        iqr = q3 - q1

        lower_bound = q1 - k * iqr
        upper_bound = q3 + k * iqr

        is_anomalous = value < lower_bound or value > upper_bound

        return StatisticalSignal(
            signal_name=signal_name,
            value=value,
            baseline_mean=(q1 + q3) / 2,
            baseline_std=iqr,
            z_score=(value - (q1 + q3) / 2) / iqr if iqr > 0 else 0.0,
            percentile=float(np.searchsorted(np.sort(baseline), value) / len(baseline) * 100),
            is_anomalous=is_anomalous,
            threshold=upper_bound,
            weight=weight,
        )

    def detect_percentile(
        self,
        value: float,
        baseline: list[float],
        signal_name: str,
        weight: float = 0.15,
    ) -> StatisticalSignal:
        """
        Detect anomaly based on percentile rank.
        
        Flags values in the top/bottom percentile threshold.
        """
        if len(baseline) < self.min_baseline_size:
            return StatisticalSignal(
                signal_name=signal_name,
                value=value,
                baseline_mean=0.0,
                baseline_std=0.0,
                z_score=0.0,
                percentile=50.0,
                is_anomalous=False,
                threshold=self.percentile_threshold,
                weight=weight,
            )

        sorted_baseline = np.sort(baseline)
        percentile = float(np.searchsorted(sorted_baseline, value) / len(sorted_baseline) * 100)

        is_anomalous = percentile > self.percentile_threshold or percentile < (100 - self.percentile_threshold)

        return StatisticalSignal(
            signal_name=signal_name,
            value=value,
            baseline_mean=np.mean(baseline),
            baseline_std=np.std(baseline),
            z_score=0.0,
            percentile=percentile,
            is_anomalous=is_anomalous,
            threshold=self.percentile_threshold,
            weight=weight,
        )

    def detect_rolling_distribution(
        self,
        current_value: float,
        recent_values: list[float],
        historical_mean: float,
        historical_std: float,
        signal_name: str,
        weight: float = 0.20,
    ) -> StatisticalSignal:
        """
        Detect anomalies by comparing recent behavior to historical baseline.
        
        Useful for detecting sudden changes in player behavior.
        """
        if len(recent_values) < 5:
            return StatisticalSignal(
                signal_name=signal_name,
                value=current_value,
                baseline_mean=historical_mean,
                baseline_std=historical_std,
                z_score=0.0,
                percentile=50.0,
                is_anomalous=False,
                threshold=2.0,
                weight=weight,
            )

        recent_mean = np.mean(recent_values)
        recent_std = np.std(recent_values)

        # Compare recent behavior to historical
        if historical_std > 0:
            z_score = (recent_mean - historical_mean) / historical_std
        else:
            z_score = 3.0 if recent_mean != historical_mean else 0.0

        is_anomalous = abs(z_score) > 2.0

        return StatisticalSignal(
            signal_name=signal_name,
            value=current_value,
            baseline_mean=historical_mean,
            baseline_std=historical_std,
            z_score=z_score,
            percentile=50.0,
            is_anomalous=is_anomalous,
            threshold=2.0,
            weight=weight,
        )

    def batch_detect(
        self,
        player_value: float,
        baseline: list[float],
        signal_name: str,
        methods: Optional[list[str]] = None,
    ) -> list[StatisticalSignal]:
        """
        Run multiple detection methods and return all signals.
        
        Args:
            player_value: Player's value to check
            baseline: Peer-group baseline values
            signal_name: Signal name
            methods: List of methods to run ["zscore", "iqr", "percentile"]
        
        Returns:
            List of StatisticalSignals
        """
        methods = methods or ["zscore", "iqr"]
        signals = []

        if "zscore" in methods:
            signals.append(self.detect_zscore(player_value, baseline, signal_name))
        if "iqr" in methods:
            signals.append(self.detect_iqr(player_value, baseline, signal_name))
        if "percentile" in methods:
            signals.append(self.detect_percentile(player_value, baseline, signal_name))

        return signals
