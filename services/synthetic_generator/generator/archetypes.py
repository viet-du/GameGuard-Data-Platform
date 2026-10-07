"""
Player archetypes for the synthetic data generator.

Each archetype defines behavioral patterns that distinguish player cohorts.
Anomalous behavior is injected separately from normal patterns to allow
controlled evaluation.
"""

from __future__ import annotations

import random
from dataclasses import dataclass
from typing import Any


@dataclass
class ArchetypeConfig:
    """Configuration for a player archetype."""
    name: str
    # Kill/death ratios
    mean_kills_per_match: float
    std_kills_per_match: float
    mean_deaths_per_match: float
    # Accuracy
    mean_accuracy: float  # 0.0 - 1.0
    std_accuracy: float
    # Headshot rate
    mean_headshot_rate: float
    std_headshot_rate: float
    # Combat frequency (events per match)
    mean_combat_events_per_match: float
    std_combat_events_per_match: float
    # Sessions per day
    mean_sessions_per_day: float
    # Probability of anomalous behavior
    anomaly_probability: float = 0.0
    # Movement activity
    mean_movement_events_per_match: float = 100.0


# ── Archetype Definitions ───────────────────────────────────────────────────────

ARCHETYPES: dict[str, ArchetypeConfig] = {
    "normal": ArchetypeConfig(
        name="normal",
        mean_kills_per_match=8.0,
        std_kills_per_match=4.0,
        mean_deaths_per_match=7.0,
        mean_accuracy=0.28,
        std_accuracy=0.08,
        mean_headshot_rate=0.22,
        std_headshot_rate=0.08,
        mean_combat_events_per_match=60.0,
        std_combat_events_per_match=20.0,
        mean_sessions_per_day=2.0,
        anomaly_probability=0.01,
        mean_movement_events_per_match=100.0,
    ),
    "high_skill": ArchetypeConfig(
        name="high_skill",
        mean_kills_per_match=18.0,
        std_kills_per_match=6.0,
        mean_deaths_per_match=4.0,
        mean_accuracy=0.45,
        std_accuracy=0.10,
        mean_headshot_rate=0.42,
        std_headshot_rate=0.12,
        mean_combat_events_per_match=100.0,
        std_combat_events_per_match=30.0,
        mean_sessions_per_day=3.0,
        anomaly_probability=0.005,  # Very rare — legitimate skill
        mean_movement_events_per_match=150.0,
    ),
    "casual": ArchetypeConfig(
        name="casual",
        mean_kills_per_match=3.0,
        std_kills_per_match=2.5,
        mean_deaths_per_match=8.0,
        mean_accuracy=0.18,
        std_accuracy=0.07,
        mean_headshot_rate=0.10,
        std_headshot_rate=0.06,
        mean_combat_events_per_match=30.0,
        std_combat_events_per_match=15.0,
        mean_sessions_per_day=1.0,
        anomaly_probability=0.02,
        mean_movement_events_per_match=60.0,
    ),
    "dormant": ArchetypeConfig(
        name="dormant",
        mean_kills_per_match=1.0,
        std_kills_per_match=1.5,
        mean_deaths_per_match=5.0,
        mean_accuracy=0.15,
        std_accuracy=0.10,
        mean_headshot_rate=0.08,
        std_headshot_rate=0.07,
        mean_combat_events_per_match=15.0,
        std_combat_events_per_match=10.0,
        mean_sessions_per_day=0.2,  # Very infrequent
        anomaly_probability=0.0,
        mean_movement_events_per_match=30.0,
    ),
    "anomalous": ArchetypeConfig(
        name="anomalous",
        mean_kills_per_match=25.0,  # Suspiciously high
        std_kills_per_match=3.0,
        mean_deaths_per_match=1.0,
        mean_accuracy=0.72,  # Unrealistic accuracy
        std_accuracy=0.05,
        mean_headshot_rate=0.65,  # Very high headshot rate
        std_headshot_rate=0.08,
        mean_combat_events_per_match=150.0,
        std_combat_events_per_match=20.0,
        mean_sessions_per_day=4.0,  # High session frequency
        anomaly_probability=0.0,  # Already anomalous by definition
        mean_movement_events_per_match=80.0,
    ),
}


class PlayerArchetype:
    """
    Generates per-match stats for a player based on their archetype.
    
    Provides methods to draw realistic behavioral samples that can be
    used across sessionizer and event_emitter.
    """

    def __init__(self, archetype_name: str, seed: int = 42):
        self.archetype_name = archetype_name
        self.config = ARCHETYPES.get(archetype_name, ARCHETYPES["normal"])
        self.rng = random.Random(seed)

    def draw_kills(self) -> int:
        """Draw kills for a match."""
        return max(0, int(self.rng.gauss(
            self.config.mean_kills_per_match,
            self.config.std_kills_per_match,
        )))

    def draw_deaths(self) -> int:
        """Draw deaths for a match."""
        return max(0, int(self.rng.gauss(
            self.config.mean_deaths_per_match,
            self.config.std_kills_per_match,
        )))

    def draw_accuracy(self) -> float:
        """Draw accuracy for a match."""
        return max(0.05, min(0.95, self.rng.gauss(
            self.config.mean_accuracy,
            self.config.std_accuracy,
        )))

    def draw_headshot_rate(self) -> float:
        """Draw headshot rate for a match."""
        return max(0.0, min(0.9, self.rng.gauss(
            self.config.mean_headshot_rate,
            self.config.std_headshot_rate,
        )))

    def draw_combat_events(self) -> int:
        """Draw combat event count for a match."""
        return max(5, int(self.rng.gauss(
            self.config.mean_combat_events_per_match,
            self.config.std_combat_events_per_match,
        )))

    def should_exhibit_anomaly(self) -> bool:
        """Determine if this player should exhibit anomalous behavior this match."""
        return self.rng.random() < self.config.anomaly_probability

    def get_anomaly_type(self) -> str:
        """Return a type of anomaly to inject."""
        return self.rng.choice([
            "unrealistic_accuracy",
            "impossible_reaction_time",
            "perfect_tracking",
            "headshot_spike",
            "teleportation",
            "speed_hack",
        ])

    def get_match_stats(self) -> dict[str, Any]:
        """Generate a complete set of match statistics for this archetype."""
        kills = self.draw_kills()
        deaths = self.draw_deaths()
        accuracy = self.draw_accuracy()
        headshots = self.draw_headshot_rate()
        combat_events = self.draw_combat_events()

        return {
            "kills": kills,
            "deaths": deaths,
            "assists": max(0, int(self.rng.gauss(2.0, 1.5))),
            "damage_dealt": int(kills * 30 + self.rng.gauss(100, 50)),
            "damage_taken": int(deaths * 25 + self.rng.gauss(80, 40)),
            "headshots": int(kills * headshots),
            "shots_fired": int(combat_events * 3),
            "shots_hit": int(combat_events * 3 * accuracy),
            "accuracy": accuracy,
            "headshot_rate": headshots,
            "survival_time_sec": max(10, int(self.rng.gauss(180, 60))),
            "anomaly": self.should_exhibit_anomaly(),
        }
