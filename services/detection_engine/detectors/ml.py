"""
ML-based anomaly detection (optional/advanced).

Provides optional ML-based detection using Isolation Forest and autoencoders.
These are disabled by default and can be enabled via configuration.

This module is intentionally separated from the statistical/rule engines
to allow explainability and fallback if ML dependencies are unavailable.
"""

from __future__ import annotations

import numpy as np
from typing import Any, Optional
from dataclasses import dataclass


@dataclass
class MLSignal:
    """Result of an ML anomaly detection."""
    model_name: str
    anomaly_score: float  # 0.0 - 1.0
    is_anomalous: bool
    threshold: float
    feature_contributions: dict[str, float]
    weight: float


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
    ):
        self.contamination = contamination
        self.n_estimators = n_estimators
        self.random_state = random_state
        self._model = None
        self._feature_names: list[str] = []

    def fit(self, features: list[dict[str, Any]]) -> None:
        """
        Train the Isolation Forest on a feature matrix.
        
        Args:
            features: List of feature dictionaries
        """
        try:
            from sklearn.ensemble import IsolationForest
        except ImportError:
            raise RuntimeError("scikit-learn is required for ML detection: pip install scikit-learn")

        self._feature_names = list(features[0].keys()) if features else []
        X = np.array([[f.get(fn, 0) for fn in self._feature_names] for f in features])

        self._model = IsolationForest(
            contamination=self.contamination,
            n_estimators=self.n_estimators,
            random_state=self.random_state,
        )
        self._model.fit(X)

    def predict(self, features: dict[str, Any]) -> MLSignal:
        """
        Predict anomaly score for a player.
        
        Args:
            features: Feature dictionary for a single player
        
        Returns:
            MLSignal with anomaly detection results
        """
        if self._model is None:
            return MLSignal(
                model_name="isolation_forest",
                anomaly_score=0.0,
                is_anomalous=False,
                threshold=0.5,
                feature_contributions={},
                weight=0.15,
            )

        X = np.array([[features.get(fn, 0) for fn in self._feature_names]])
        score = self._model.score_samples(X)
        prediction = self._model.predict(X)

        # Convert score to 0-1 range (higher = more anomalous)
        anomaly_score = float(np.clip(1 - (score + 2) / 3, 0, 1))
        threshold = 0.5

        return MLSignal(
            model_name="isolation_forest",
            anomaly_score=anomaly_score,
            is_anomalous=bool(prediction[0] == -1),
            threshold=threshold,
            feature_contributions={name: float(features.get(name, 0)) for name in self._feature_names},
            weight=0.15,
        )


class AutoencoderDetector:
    """
    Simple autoencoder for reconstruction-error-based anomaly detection.
    
    Trains on normal player data and flags high reconstruction error
    as potential anomalies.
    """

    def __init__(
        self,
        encoding_dim: int = 8,
        epochs: int = 50,
        batch_size: int = 32,
        threshold_percentile: float = 95.0,
    ):
        self.encoding_dim = encoding_dim
        self.epochs = epochs
        self.batch_size = batch_size
        self.threshold_percentile = threshold_percentile
        self._model = None
        self._threshold = 0.0
        self._feature_names: list[str] = []

    def fit(self, features: list[dict[str, Any]]) -> None:
        """Train the autoencoder on normal player data."""
        try:
            import tensorflow as tf
            from tensorflow import keras
            from keras import layers
        except ImportError:
            raise RuntimeError("TensorFlow is required for autoencoder detection")

        self._feature_names = list(features[0].keys()) if features else []
        X = np.array([[f.get(fn, 0) for fn in self._feature_names] for f in features])

        # Normalize
        self._mean = X.mean(axis=0)
        self._std = X.std(axis=0) + 1e-8
        X_norm = (X - self._mean) / self._std

        input_dim = X_norm.shape[1]

        # Build model
        encoder = keras.Sequential([
            layers.Dense(32, activation="relu", input_shape=(input_dim,)),
            layers.Dense(self.encoding_dim, activation="relu"),
        ])
        decoder = keras.Sequential([
            layers.Dense(32, activation="relu", input_shape=(self.encoding_dim,)),
            layers.Dense(input_dim, activation="linear"),
        ])
        autoencoder = keras.Sequential([encoder, decoder])

        autoencoder.compile(optimizer="adam", loss="mse")
        autoencoder.fit(X_norm, X_norm, epochs=self.epochs, batch_size=self.batch_size, verbose=0)

        self._encoder = encoder
        self._decoder = decoder

        # Set threshold from reconstruction error
        X_pred = autoencoder.predict(X_norm, verbose=0)
        errors = np.mean((X_norm - X_pred) ** 2, axis=1)
        self._threshold = float(np.percentile(errors, self.threshold_percentile))

    def predict(self, features: dict[str, Any]) -> MLSignal:
        """Predict anomaly score."""
        if self._model is None:
            return MLSignal(
                model_name="autoencoder",
                anomaly_score=0.0,
                is_anomalous=False,
                threshold=0.0,
                feature_contributions={},
                weight=0.10,
            )

        import tensorflow as tf

        X = np.array([[features.get(fn, 0) for fn in self._feature_names]])
        X_norm = (X - self._mean) / self._std
        X_encoded = self._encoder.predict(X_norm, verbose=0)
        X_decoded = self._decoder.predict(X_encoded, verbose=0)

        reconstruction_error = float(np.mean((X_norm - X_decoded) ** 2))
        is_anomalous = reconstruction_error > self._threshold

        return MLSignal(
            model_name="autoencoder",
            anomaly_score=min(reconstruction_error / (self._threshold * 2), 1.0),
            is_anomalous=is_anomalous,
            threshold=self._threshold,
            feature_contributions={},
            weight=0.10,
        )
