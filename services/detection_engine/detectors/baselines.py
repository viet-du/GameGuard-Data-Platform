"""
Peer-group baseline computation for contextual comparison.

Players are compared against appropriate baselines segmented by:
- Skill tier
- Game mode
- Region
- Platform
- Game version

This reduces false positives against legitimate high-skill players.
"""

from __future__ import annotations

import numpy as np
from typing import Any, Optional
from dataclasses import dataclass


@dataclass
class PeerBaseline:
    """Statistical baseline for a peer group."""
    group_key: str
    group_description: str
    sample_size: int
    mean_accuracy: float
    std_accuracy: float
    mean_kills: float
    std_kills: float
    mean_headshot_rate: float
    std_headshot_rate: float
    mean_kd_ratio: float
    std_kd_ratio: float
    percentile_95_accuracy: float
    percentile_95_headshot_rate: float


class BaselineBuilder:
    """
    Builds and maintains peer-group baselines.
    
    Baselines are computed from the gold layer and refreshed periodically.
    """

    def __init__(self, min_sample_size: int = 30):
        self.min_sample_size = min_sample_size
        self._baselines: dict[str, PeerBaseline] = {}

    def build_from_data(
        self,
        player_stats: list[dict[str, Any]],
        group_by: list[str],
    ) -> dict[str, PeerBaseline]:
        """
        Build baselines from a list of player stats.
        
        Args:
            player_stats: List of player stat dictionaries
            group_by: Fields to group by (e.g., ["skill_tier", "game_mode"])
        
        Returns:
            Dict of baseline keyed by group key
        """
        from collections import defaultdict

        groups: dict[tuple, list[dict[str, Any]]] = defaultdict(list)
        for stats in player_stats:
            key = tuple(stats.get(g, "unknown") for g in group_by)
            groups[key].append(stats)

        baselines = {}
        for group_key_tuple, group_data in groups.items():
            if len(group_data) < self.min_sample_size:
                continue

            key_str = "|".join(str(k) for k in group_key_tuple)

            baselines[key_str] = PeerBaseline(
                group_key=key_str,
                group_description=f"Group by {group_by}: {group_key_tuple}",
                sample_size=len(group_data),
                mean_accuracy=np.mean([d.get("accuracy", 0) for d in group_data]),
                std_accuracy=np.std([d.get("accuracy", 0) for d in group_data]),
                mean_kills=np.mean([d.get("kills", 0) for d in group_data]),
                std_kills=np.std([d.get("kills", 0) for d in group_data]),
                mean_headshot_rate=np.mean([d.get("headshot_rate", 0) for d in group_data]),
                std_headshot_rate=np.std([d.get("headshot_rate", 0) for d in group_data]),
                mean_kd_ratio=np.mean([d.get("kd_ratio", 0) for d in group_data]),
                std_kd_ratio=np.std([d.get("kd_ratio", 0) for d in group_data]),
                percentile_95_accuracy=np.percentile(
                    [d.get("accuracy", 0) for d in group_data], 95
                ),
                percentile_95_headshot_rate=np.percentile(
                    [d.get("headshot_rate", 0) for d in group_data], 95
                ),
            )

        self._baselines.update(baselines)
        return baselines

    def get_baseline(
        self,
        skill_tier: Optional[str] = None,
        game_mode: Optional[str] = None,
        region: Optional[str] = None,
        platform: Optional[str] = None,
        game_version: Optional[str] = None,
    ) -> Optional[PeerBaseline]:
        """Get the baseline for a specific peer group."""
        # Try to find the most specific match
        candidates = []

        for baseline in self._baselines.values():
            # Match logic based on what's available
            if skill_tier and skill_tier not in baseline.group_key:
                continue
            candidates.append(baseline)

        return candidates[0] if candidates else None

    def compute_zscore(
        self,
        value: float,
        baseline: PeerBaseline,
        metric: str,
    ) -> float:
        """Compute z-score for a metric against a baseline."""
        if metric == "accuracy":
            mean = baseline.mean_accuracy
            std = baseline.std_accuracy
        elif metric == "kills":
            mean = baseline.mean_kills
            std = baseline.std_kills
        elif metric == "headshot_rate":
            mean = baseline.mean_headshot_rate
            std = baseline.std_headshot_rate
        elif metric == "kd_ratio":
            mean = baseline.mean_kd_ratio
            std = baseline.std_kd_ratio
        else:
            return 0.0

        if std == 0:
            return 0.0
        return (value - mean) / std
