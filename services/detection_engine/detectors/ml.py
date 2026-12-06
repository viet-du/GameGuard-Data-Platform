"""
ML-based anomaly detection (optional/advanced).

Provides optional ML-based detection using Isolation Forest.
These are disabled by default and can be enabled via configuration.

This module is intentionally separated from the statistical/rule engines
to allow explainability and fallback if ML dependencies are unavailable.

Note: an ``AutoencoderDetector`` was previously included here but required
TensorFlow, which is not part of the detection-engine image (it adds ~1GB).
Only the unsupervised Isolation Forest is shipped — it is enough to flag
outliers in the player population and trains in seconds on small datasets.
"""

from __future__ import annotations

import numpy as np
from typing import Any, Optional
from dataclasses import dataclass, field

from gameguard_common.config import MLDetectionSettings
from gameguard_common.logging import get_logger

logger = get_logger(__name__)


@dataclass
class MLSignal:
    """Result of an ML anomaly detection."""
    model_name: str
    anomaly_score: float  # 0.0 - 1.0
    is_anomalous: bool
    threshold: float
    feature_contributions: dict[str, float]
    weight: float
    model_version: str = "v1.0.0"
    details: dict[str, Any] = field(default_factory=dict)

    def to_dict(self) -> dict[str, Any]:
        """Convert to a serializable dictionary (for DB / Kafka payloads)."""
        return {
            "type": "ml",
            "model_name": self.model_name,
            "model_version": self.model_version,
            "anomaly_score": round(self.anomaly_score, 4),
            "is_anomalous": self.is_anomalous,
            "threshold": self.threshold,
            "weight": self.weight,
            "feature_contributions": {
                k: round(v, 4) for k, v in self.feature_contributions.items()
            },
            "details": self.details,
        }


class IsolationForestDetector:
    """
    Isolation Forest for unsupervised anomaly detection.

    Trains on the full player population and identifies outliers.
    Best used as a secondary signal alongside statistical and rule-based detection.
    """

    def __init__(
        self,
        contamination: float = 0.05,
        n_estimators: int = 100,
        random_state: int = 42,
        weight: float = 0.15,
    ):
        self.contamination = contamination
        self.n_estimators = n_estimators
        self.random_state = random_state
        self.weight = weight
        self._model = None
        self._feature_names: list[str] = []
        self._baseline_mean: Optional[np.ndarray] = None
        self._baseline_std: Optional[np.ndarray] = None
        self._raw_min: float = -1.0
        self._raw_max: float = 0.0
        self._threshold: float = 0.5

    # ── Training ───────────────────────────────────────────────────────────

    def fit(self, features: list[dict[str, Any]]) -> bool:
        """
        Train the Isolation Forest on a feature matrix.

        Args:
            features: List of feature dictionaries

        Returns:
            True if the model was trained, False if there were not enough
            samples (in which case the detector stays un-fitted and
            ``predict`` returns a neutral signal).
        """
        try:
            from sklearn.ensemble import IsolationForest
        except ImportError:
            raise RuntimeError(
                "scikit-learn is required for ML detection: pip install scikit-learn"
            )

        if not features:
            return False

        self._feature_names = list(features[0].keys())
        X = np.array(
            [[float(f.get(fn, 0) or 0) for fn in self._feature_names] for f in features],
            dtype=float,
        )

        if X.ndim != 2 or X.shape[0] < 2:
            return False

        # Drop zero-variance (constant) features. A feature that never varies
        # carries no signal and makes every tree split on it degenerate —
        # outliers then land in the same leaf as the training data and score
        # identically to normal rows. Constant features are common in real
        # telemetry (e.g. deaths=0 in short matches).
        variances = X.var(axis=0)
        varying = [i for i, v in enumerate(variances) if v > 1e-12]
        if not varying:
            return False

        dropped = [
            name for i, name in enumerate(self._feature_names) if i not in set(varying)
        ]
        if dropped:
            logger.info(
                "ml_detector_dropped_constant_features",
                dropped=dropped,
                kept=[self._feature_names[i] for i in varying],
            )

        self._feature_names = [self._feature_names[i] for i in varying]
        X = X[:, varying]

        self._model = IsolationForest(
            contamination=self.contamination,
            n_estimators=self.n_estimators,
            random_state=self.random_state,
        )
        self._model.fit(X)

        # Baseline statistics for explainability — how far each feature is
        # from the population mean, expressed in standard deviations.
        self._baseline_mean = X.mean(axis=0)
        self._baseline_std = X.std(axis=0) + 1e-8

        # Derive the decision threshold empirically: the contamination
        # quantile of the training scores. This keeps the threshold stable
        # across population sizes instead of hard-coding 0.5.
        raw = self._model.score_samples(X)
        self._raw_min = float(raw.min())
        self._raw_max = float(raw.max())
        self._threshold = float(
            np.quantile(self._normalize_raw(raw), 1 - self.contamination)
        )

        return True

    # ── Scoring ────────────────────────────────────────────────────────────

    def _normalize_raw(self, raw: np.ndarray) -> np.ndarray:
        """
        Map raw ``score_samples`` output into 0-1 within the observed
        training range.

        Isolation Forest returns negative values; more negative = more
        anomalous. Normalising against the *observed* training range
        (instead of the theoretical [-1, 0] bound) keeps the score
        meaningful for small populations.
        """
        span = (self._raw_min - self._raw_max) or -1e-6
        return np.clip((self._raw_min - raw) / span, 0.0, 1.0)

    def _explain(self, X: np.ndarray) -> dict[str, float]:
        """
        Per-feature contribution: absolute z-score deviation from the
        training population mean.

        Isolation Forest has no native feature importance, so this is the
        honest approximation of "which feature made this row unusual".
        """
        if self._baseline_mean is None or self._baseline_std is None:
            return {}
        z = np.abs((X[0] - self._baseline_mean) / self._baseline_std)
        total = float(z.sum()) or 1.0
        return {
            name: float(z[i] / total)
            for i, name in enumerate(self._feature_names)
            if z[i] > 0
        }

    def predict(self, features: dict[str, Any]) -> MLSignal:
        """
        Predict anomaly score for a player.

        Args:
            features: Feature dictionary for a single player

        Returns:
            MLSignal with anomaly detection results
        """
        if self._model is None or not self._feature_names:
            return MLSignal(
                model_name="isolation_forest",
                anomaly_score=0.0,
                is_anomalous=False,
                threshold=0.5,
                feature_contributions={},
                weight=self.weight,
                details={"reason": "model_not_trained"},
            )

        X = np.array(
            [[float(features.get(fn, 0) or 0) for fn in self._feature_names]],
            dtype=float,
        )

        try:
            raw = self._model.score_samples(X)
            prediction = self._model.predict(X)
        except Exception:
            # Any inference failure degrades to a neutral signal rather
            # than taking down the whole detection job.
            return MLSignal(
                model_name="isolation_forest",
                anomaly_score=0.0,
                is_anomalous=False,
                threshold=self._threshold,
                feature_contributions={},
                weight=self.weight,
                details={"reason": "inference_failed"},
            )

        contributions = self._explain(X)

        # ── Blended anomaly score ─────────────────────────────────────────
        #
        # Isolation Forest measures how isolated a point is *within* the
        # observed distribution. That misses the case that matters most
        # for anti-cheat: a player whose kills are absurdly far above the
        # population, which lands on the same leaf as the training
        # maximum and therefore scores like a normal row.
        #
        # We therefore combine two complementary components:
        #   - isolation : normalised forest score (0-1)
        #   - distance  : how many standard deviations the worst feature
        #                 deviates from the population mean (0-1)
        # The maximum of the two is used, so a row is flagged if it is
        # either structurally unusual OR far outside the normal range.
        isolation_score = float(self._normalize_raw(np.array([raw[0]]))[0])
        distance_score = self._distance_score(X)

        anomaly_score = float(max(isolation_score, distance_score))
        is_anomalous = bool(prediction[0] == -1) or anomaly_score >= self._threshold

        return MLSignal(
            model_name="isolation_forest",
            anomaly_score=anomaly_score,
            is_anomalous=is_anomalous,
            threshold=self._threshold,
            feature_contributions=contributions,
            weight=self.weight,
            details={
                "raw_score": float(raw[0]),
                "isolation_score": round(isolation_score, 4),
                "distance_score": round(distance_score, 4),
                "top_features": sorted(
                    contributions.items(), key=lambda kv: kv[1], reverse=True
                )[:3],
            },
        )

    def _distance_score(self, X: np.ndarray) -> float:
        """
        How far the worst feature deviates from the population baseline.

        Uses the maximum absolute z-score across features, scaled so that a
        4-sigma deviation maps to 1.0.
        """
        if self._baseline_mean is None or self._baseline_std is None:
            return 0.0
        z = np.abs((X[0] - self._baseline_mean) / self._baseline_std)
        return float(np.clip(z.max() / 4.0, 0.0, 1.0))

    @property
    def is_ready(self) -> bool:
        """Whether the model has been fitted."""
        return self._model is not None


class MLDetector:
    """
    Train-once / score-many wrapper around :class:`IsolationForestDetector`.

    The model is fitted once on the whole player population (plus any
    reviewer-labelled feedback), then reused for every player in the run.
    If the population is too small the detector stays un-fitted and the
    caller falls back to statistical + rule signals only.
    """

    def __init__(self, settings: Optional[MLDetectionSettings] = None):
        self.settings = settings or MLDetectionSettings()
        self._detector = IsolationForestDetector(
            contamination=self.settings.contamination,
            n_estimators=self.settings.n_estimators,
            random_state=self.settings.random_state,
            weight=self.settings.weight_ml_anomaly,
        )
        self._trained_on = 0

    @property
    def feature_names(self) -> list[str]:
        """Feature names the fitted model expects."""
        return self._detector._feature_names

    def is_ready(self) -> bool:
        """Whether the model is fitted and usable."""
        return self._detector.is_ready

    @property
    def trained_on(self) -> int:
        """Number of samples used for the last fit."""
        return self._trained_on

    def fit(
        self,
        features: list[dict[str, Any]],
        feedback: Optional[list[dict[str, Any]]] = None,
    ) -> bool:
        """
        Fit the model on the population, enriched with labelled feedback.

        Args:
            features: Population feature dictionaries (normal behaviour)
            feedback: Reviewer-labelled examples from ``ml_feedback``. These
                are appended to the training set so reviewed cases influence
                the decision boundary.

        Returns:
            True if the model was fitted successfully.
        """
        if not self.settings.enable_ml_signal:
            return False

        population = [f for f in features if f]
        if len(population) < self.settings.min_training_samples:
            return False

        training = list(population)
        if feedback:
            # Labelled examples replace their population counterpart where
            # available, so a reviewed player is not counted twice.
            by_player = {f.get("player_id"): f for f in training}
            for fb in feedback:
                snap = fb.get("feature_snapshot") or {}
                if not snap:
                    continue
                pid = fb.get("player_id")
                merged = dict(by_player.get(pid) or {})
                merged.update({k: v for k, v in snap.items() if v is not None})
                merged["player_id"] = pid
                if pid in by_player:
                    by_player[pid] = merged
                else:
                    by_player[pid] = merged
            training = list(by_player.values())

        # Keep a stable feature ordering across the whole training set.
        feature_names = sorted({k for row in training for k in row})
        feature_names = [f for f in feature_names if f != "player_id"]
        normalized = [
            {name: row.get(name, 0) for name in feature_names} for row in training
        ]

        fitted = self._detector.fit(normalized)
        self._trained_on = len(normalized) if fitted else 0
        return fitted

    def score(self, features: dict[str, Any]) -> MLSignal:
        """Score a single player. Returns a neutral signal if not fitted."""
        if not self._detector.is_ready:
            return MLSignal(
                model_name=self.settings.model_name,
                anomaly_score=0.0,
                is_anomalous=False,
                threshold=0.5,
                feature_contributions={},
                weight=self.settings.weight_ml_anomaly,
                details={"reason": "model_not_trained"},
            )
        return self._detector.predict(features)
