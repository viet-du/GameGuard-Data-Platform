"""
Event taxonomy — constants and helpers for event type classification.
"""

from __future__ import annotations

from typing import Literal


# ── Event Types ───────────────────────────────────────────────────────────────

EventDomain = Literal[
    "session",
    "match",
    "combat",
    "movement",
    "economy",
    "system",
    "report",
]


# ── Subtypes per domain ───────────────────────────────────────────────────────

EVENT_TYPE_SUBTYPES: dict[EventDomain, list[str]] = {
    "session": ["login", "logout", "session_start", "session_end"],
    "match": ["match_start", "player_joined", "match_end", "disconnect"],
    "combat": ["weapon_fire", "hit", "damage", "kill", "death"],
    "movement": ["position_update", "vehicle_enter", "vehicle_exit"],
    "economy": ["reward", "purchase", "currency_change"],
    "system": ["crash", "latency", "server_error", "game_version"],
    "report": ["player_report"],
}


# ── Kafka topic routing ───────────────────────────────────────────────────────

EVENT_TYPE_TO_TOPIC: dict[EventDomain, str] = {
    "session": "game.events.session",
    "match": "game.events.raw",
    "combat": "game.events.combat",
    "movement": "game.events.raw",
    "economy": "game.events.raw",
    "system": "game.events.system",
    "report": "game.events.report",
}

RAW_TOPIC = "game.events.raw"


def get_topic(event_type: EventDomain) -> str:
    """Get the Kafka topic for a given event type."""
    return EVENT_TYPE_TO_TOPIC.get(event_type, RAW_TOPIC)


def get_partition_key(event_type: EventDomain, player_id: str, match_id: str) -> str:
    """
    Get the Kafka partition key for a given event.
    
    Combat events are partitioned by match_id to co-locate
    combat events within the same match.
    All other events are partitioned by player_id.
    """
    if event_type == "combat":
        return match_id
    return player_id
