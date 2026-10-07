"""
Ground truth — labels for the synthetic anomalous cohort.

Ground truth is stored SEPARATELY from the production data and is NOT accessible
to the detection pipeline. It is only used for evaluation and benchmarking.

Ground truth labels are stored as a separate artifact (JSON/Parquet) that is
only loaded by the evaluation script.
"""

from __future__ import annotations

import random
from dataclasses import dataclass, field
from datetime import datetime
from typing import Any


@dataclass
class GroundTruthLabel:
    """Ground truth label for a player or match."""
    player_id: str
    match_id: str | None
    is_anomalous: bool
    anomaly_type: str | None  # e.g., "aimbot", "speed_hack", "teleportation"
    ground_truth_source: str = "synthetic_generator"
    created_at: datetime = field(default_factory=datetime.utcnow)
    metadata: dict[str, Any] = field(default_factory=dict)


class GroundTruthTracker:
    """
    Tracks ground truth labels for the synthetic dataset.
    
    Ground truth is stored privately and is not accessible to the detection
    pipeline. This allows unbiased evaluation of detection accuracy.
    """

    def __init__(self, seed: int = 42):
        self.rng = random.Random(seed)
        self.labels: list[GroundTruthLabel] = []

    def add_label(
        self,
        player_id: str,
        match_id: str | None = None,
        is_anomalous: bool = False,
        anomaly_type: str | None = None,
        metadata: dict[str, Any] | None = None,
    ) -> GroundTruthLabel:
        """
        Add a ground truth label.
        
        Args:
            player_id: Player identifier
            match_id: Optional match identifier
            is_anomalous: Whether this is an anomalous sample
            anomaly_type: Type of anomaly (if anomalous)
            metadata: Additional metadata
        
        Returns:
            The created label
        """
        label = GroundTruthLabel(
            player_id=player_id,
            match_id=match_id,
            is_anomalous=is_anomalous,
            anomaly_type=anomaly_type,
            metadata=metadata or {},
        )
        self.labels.append(label)
        return label

    def to_records(self) -> list[dict[str, Any]]:
        """Export all labels as a list of dictionaries."""
        return [
            {
                "player_id": label.player_id,
                "match_id": label.match_id,
                "is_anomalous": label.is_anomalous,
                "anomaly_type": label.anomaly_type,
                "ground_truth_source": label.ground_truth_source,
                "created_at": label.created_at.isoformat(),
                "metadata": label.metadata,
            }
            for label in self.labels
        ]

    def get_player_label(
        self,
        player_id: str,
        match_id: str | None = None,
    ) -> GroundTruthLabel | None:
        """Get the ground truth label for a specific player/match."""
        for label in reversed(self.labels):
            if label.player_id == player_id:
                if match_id is None or label.match_id == match_id:
                    return label
        return None

    def count(self) -> dict[str, int]:
        """Count labels by type."""
        total = len(self.labels)
        anomalous = sum(1 for l in self.labels if l.is_anomalous)
        normal = total - anomalous
        return {
            "total": total,
            "normal": normal,
            "anomalous": anomalous,
        }
