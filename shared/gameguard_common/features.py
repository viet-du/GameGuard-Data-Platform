"""
Canonical combat feature definitions — shared by Gold (train) and Detection (score).

Why this module exists
----------------------
The gold layer trains the Isolation Forest on the player population while the
detection engine scores individual matches. Both sides must describe a match
with *the same* numbers, otherwise the model learns one distribution and is
asked to score a completely different one.

Runtime evidence that motivated this module (session b7e056):

  * ``headshot_rate`` was computed as ``headshots / kills`` where ``headshots``
    counted every combat event carrying ``headshot=true`` (weapon_fire, damage,
    hit *and* kill). 276 of 502 gold rows ended up with a rate above 1.0, the
    maximum reaching 9.0 — physically impossible for a kill-based ratio.
  * ``accuracy`` used ``hits / events_processed`` as its denominator, but
    ``events_processed`` counts *all* combat events (110k) while ``hits`` only
    counts hit events (8k). The resulting ~0.07 ratio had no relation to the
    accuracy the game actually reports.
  * ``shots_fired`` was hard-coded to ``NULL`` in the gold layer, so the model
    trained on a constant zero feature that had to be dropped at fit time.
  * ``damage_dealt`` was a per-match total in gold but a per-event average in
    the detector — a 400x scale mismatch between training and scoring.

The definitions below are the single source of truth for all four services.

Outcome vocabulary
------------------
The telemetry carries a normalised ``outcome`` column with these values:

``weapon_fire``
    One trigger pull. The generator emits one per bullet, so the count of
    these events is the number of shots fired.
``hit`` / ``damage``
    A bullet that connected. ``damage`` events also carry a damage value;
    both count as a shot that hit.
``kill`` / ``death``
    Elimination events. A ``kill`` event is the only place a headshot is
    attributed to a kill, so the headshot rate is measured against kills.
"""

from __future__ import annotations

# ── Outcome vocabulary ─────────────────────────────────────────────────────────

OUTCOME_WEAPON_FIRE = "weapon_fire"
OUTCOME_HIT = "hit"
OUTCOME_DAMAGE = "damage"
OUTCOME_KILL = "kill"
OUTCOME_DEATH = "death"
OUTCOME_MISS = "miss"

#: Outcomes that represent a shot which connected.
SHOT_HIT_OUTCOMES = (OUTCOME_HIT, OUTCOME_DAMAGE)

#: Outcome that represents one trigger pull.
SHOT_FIRED_OUTCOME = OUTCOME_WEAPON_FIRE


def accuracy_from(shots_hit: float, shots_fired: float) -> float:
    """
    Accuracy as the game reports it: connected shots over total shots fired.

    Args:
        shots_hit: Number of shots that connected (hit + damage events).
        shots_fired: Number of trigger pulls (weapon_fire events).

    Returns:
        A ratio in ``[0, 1]``; ``0.0`` when no shot was fired.
    """
    if shots_fired <= 0:
        return 0.0
    return max(0.0, min(1.0, float(shots_hit) / float(shots_fired)))


def headshot_rate_from(headshot_kills: float, kills: float) -> float:
    """
    Headshot rate: the share of kills that were headshots.

    Only ``kill`` events carry an attributable headshot, so the numerator is
    the number of kills flagged as headshots — never the number of *events*
    with a headshot flag, which also includes shots and damage events.

    Args:
        headshot_kills: Number of kill events flagged as headshots.
        kills: Total number of kills.

    Returns:
        A ratio in ``[0, 1]``; ``0.0`` when the player scored no kill.
    """
    if kills <= 0:
        return 0.0
    return max(0.0, min(1.0, float(headshot_kills) / float(kills)))


def kd_ratio_from(kills: float, deaths: float) -> float:
    """
    Kill/death ratio. A player who never died keeps their kill count as the
    ratio, which keeps the feature finite instead of dividing by zero.
    """
    if deaths > 0:
        return float(kills) / float(deaths)
    return float(kills)


# ── Feature vector ────────────────────────────────────────────────────────────

#: The features the Isolation Forest is trained on and scored against.
#: The same list is used by the gold layer (population) and the detection
#: engine (per-match snapshot) so both sides stay on one scale.
ML_FEATURE_NAMES: tuple[str, ...] = (
    "accuracy",
    "damage_dealt",
    "deaths",
    "headshot_rate",
    "kd_ratio",
    "kills",
    "shots_fired",
    "shots_hit",
)

#: Name of the warehouse column holding the per-match total damage dealt.
DAMAGE_DEALT_COLUMN = "damage_dealt"


def build_ml_feature_vector(
    *,
    kills: float,
    deaths: float,
    shots_fired: float,
    shots_hit: float,
    headshot_kills: float,
    damage_dealt: float,
) -> dict[str, float]:
    """
    Build the canonical ML feature vector for one (player, match) pair.

    This is the single function both the gold loader and the detection engine
    call, which guarantees the training population and the scored snapshots
    describe a match in exactly the same way.

    Args:
        kills: Number of kills in the match.
        deaths: Number of deaths in the match.
        shots_fired: Number of trigger pulls (weapon_fire events).
        shots_hit: Number of shots that connected (hit + damage events).
        headshot_kills: Number of kill events flagged as headshots.
        damage_dealt: Total damage dealt in the match.

    Returns:
        A dict keyed by :data:`ML_FEATURE_NAMES`.
    """
    return {
        "accuracy": accuracy_from(shots_hit, shots_fired),
        "damage_dealt": float(damage_dealt),
        "deaths": float(deaths),
        "headshot_rate": headshot_rate_from(headshot_kills, kills),
        "kd_ratio": kd_ratio_from(kills, deaths),
        "kills": float(kills),
        "shots_fired": float(shots_fired),
        "shots_hit": float(shots_hit),
    }
