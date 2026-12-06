"""
Event parsing and routing utilities for GameGuard Data Platform.

Handles schema version routing (v1/v2), event type classification,
and Pydantic model validation for game events.

Usage:
    from gameguard_common.events import parse_event, EventParser

    event = parse_event(raw_dict)  # Returns validated GameEvent model
    parser = EventParser()
    validated = parser.parse(raw_bytes)
"""

from __future__ import annotations

from datetime import datetime
from typing import Any, Literal, Optional, Union

from pydantic import BaseModel, Field, field_validator, model_validator

from gameguard_common.logging import get_logger

logger = get_logger(__name__)


# ── Event Domain ────────────────────────────────────────────────────────────────

EVENT_TYPES = Literal[
    "session",
    "match",
    "combat",
    "movement",
    "economy",
    "system",
    "report",
]

EVENT_SUBTYPES: dict[EVENT_TYPES, list[str]] = {
    "session": ["login", "logout", "session_start", "session_end"],
    "match": ["match_start", "player_joined", "match_end", "disconnect"],
    "combat": ["weapon_fire", "hit", "damage", "kill", "death"],
    "movement": ["position_update", "vehicle_enter", "vehicle_exit"],
    "economy": ["reward", "purchase", "currency_change"],
    "system": ["crash", "latency", "server_error", "game_version"],
    "report": ["player_report"],
}

# ── Pydantic Models ─────────────────────────────────────────────────────────────


class GameEventPayload(BaseModel):
    """Base payload — extend with specific fields per event type."""
    model_config = {"extra": "allow"}


class CombatPayload(GameEventPayload):
    """Combat event payload."""
    weapon: Optional[str] = None
    distance: Optional[float] = None
    damage: Optional[float] = None
    headshot: bool = False
    outcome: Optional[str] = Field(None, pattern="^(hit|kill|miss|damage)$")
    attacker_id: Optional[str] = None
    victim_id: Optional[str] = None


class SessionPayload(GameEventPayload):
    """Session event payload."""
    session_subtype: Optional[str] = None
    session_id: Optional[str] = None
    region: Optional[str] = None
    platform: Optional[str] = Field(None, pattern="^(PC|console|mobile)$")
    disconnect_reason: Optional[str] = None


class MatchPayload(GameEventPayload):
    """Match event payload."""
    match_subtype: Optional[str] = None
    mode: Optional[str] = Field(None, pattern="^(tdm|ffa|rank|custom|survival)$")
    map: Optional[str] = None
    max_players: Optional[int] = Field(None, ge=1, le=128)
    duration_seconds: Optional[int] = Field(None, ge=0)
    winner_team: Optional[str] = None


class SystemPayload(GameEventPayload):
    """System event payload."""
    severity: Optional[str] = Field(None, pattern="^(info|warning|error|critical)$")
    error_code: Optional[str] = None
    latency_ms: Optional[float] = None
    client_version: Optional[str] = None


class ReportPayload(GameEventPayload):
    """Player report payload."""
    reporter_id: Optional[str] = None
    reported_player_id: Optional[str] = None
    reason: Optional[str] = None
    match_id: Optional[str] = None
    evidence: Optional[dict[str, Any]] = None


PAYLOAD_MODELS = {
    "combat": CombatPayload,
    "session": SessionPayload,
    "match": MatchPayload,
    "system": SystemPayload,
    "report": ReportPayload,
}


class GameEventV2(BaseModel):
    """
    GameGuard Event Contract v2.
    
    This is the canonical event model. All events received by the platform
    are validated against this contract.
    
    Schema version routing:
        - schema_version 1: Legacy format (mapped to v1 parser)
        - schema_version 2: Current format (this model)
    """
    event_id: str = Field(..., pattern=r"^evt_[a-zA-Z0-9_-]+$", max_length=128)
    event_type: EVENT_TYPES
    schema_version: int = Field(..., ge=1, le=10)
    player_id: str = Field(..., min_length=1, max_length=64)
    match_id: str = Field(..., min_length=1, max_length=64)
    event_time: datetime
    ingestion_time: datetime
    game_version: str = Field(..., pattern=r"^\d+\.\d+\.\d+.*$")
    server_id: str = Field(..., min_length=1, max_length=64)
    payload: dict[str, Any] = Field(default_factory=dict)

    @field_validator("event_time", "ingestion_time", mode="before")
    @classmethod
    def parse_datetime(cls, v: Union[str, datetime]) -> datetime:
        if isinstance(v, datetime):
            return v
        if isinstance(v, str):
            # Handle ISO format with or without timezone
            v = v.replace("Z", "+00:00")
            return datetime.fromisoformat(v)
        raise ValueError(f"Cannot parse datetime from {type(v)}")

    @model_validator(mode="after")
    def validate_event_subtype(self) -> "GameEventV2":
        """Validate that event_subtype is valid for the given event_type."""
        subtype = self.payload.get("session_subtype") or self.payload.get(
            "match_subtype"
        )
        if subtype and self.event_type in EVENT_SUBTYPES:
            valid_subtypes = EVENT_SUBTYPES[self.event_type]
            if subtype not in valid_subtypes:
                logger.warning(
                    "event_subtype_invalid",
                    event_type=self.event_type,
                    subtype=subtype,
                    valid_subtypes=valid_subtypes,
                )
        return self

    def to_kafka_record(self) -> dict[str, Any]:
        """
        Serialize the event for Kafka transport.
        
        Returns:
            A dictionary suitable for JSON serialization
        """
        return {
            "event_id": self.event_id,
            "event_type": self.event_type,
            "schema_version": self.schema_version,
            "player_id": self.player_id,
            "match_id": self.match_id,
            "event_time": self.event_time.isoformat(),
            "ingestion_time": self.ingestion_time.isoformat(),
            "game_version": self.game_version,
            "server_id": self.server_id,
            "payload": self.payload,
        }

    def get_partition_key(self) -> str:
        """
        Get the partition key for Kafka routing.
        
        Returns:
            player_id for most events, match_id for combat events
        """
        if self.event_type == "combat":
            return self.match_id
        return self.player_id


class GameEventV1(BaseModel):
    """
    Legacy Event Contract v1.
    
    Maintained for backward compatibility. Routes v1 events to the same
    structure as v2 by adding missing fields with defaults.
    """
    event_id: str
    event_type: str
    player_id: str
    match_id: str
    timestamp: datetime
    game_version: str
    server_id: str
    data: dict[str, Any] = Field(default_factory=dict)

    def to_v2(self) -> GameEventV2:
        """Convert a v1 event to v2 format."""
        return GameEventV2(
            event_id=self.event_id,
            event_type=self.event_type,
            schema_version=1,
            player_id=self.player_id,
            match_id=self.match_id,
            event_time=self.timestamp,
            ingestion_time=datetime.utcnow(),
            game_version=self.game_version,
            server_id=self.server_id,
            payload=self.data,
        )


# ── Event Parser ─────────────────────────────────────────────────────────────────

class EventParser:
    """
    Routes events to the correct schema parser based on schema_version.
    
    Supports v1 (legacy) and v2 (current) event schemas.
    """

    def __init__(self):
        self._v1_model = GameEventV1
        self._v2_model = GameEventV2

    def parse(self, raw_event: dict[str, Any]) -> GameEventV2:
        """
        Parse a raw event dict into a validated GameEventV2.
        
        Automatically routes to the correct schema version parser.
        
        Args:
            raw_event: Raw event dictionary from Kafka/message queue
        
        Returns:
            A validated GameEventV2 instance
        
        Raises:
            ValidationError: If the event fails schema validation
        """
        # Ưu tiên schema_version nếu có; nếu không thì nhận diện v1 theo cấu trúc
        # (event legacy v1 không có field schema_version, dùng timestamp + data).
        if "schema_version" in raw_event:
            schema_version = raw_event["schema_version"]
        elif "timestamp" in raw_event and "data" in raw_event:
            schema_version = 1
        else:
            schema_version = 2

        if schema_version == 1:
            # Parse as v1 and convert to v2
            v1_event = self._v1_model(**raw_event)
            return v1_event.to_v2()
        else:
            # Parse as v2 directly
            return self._v2_model(**raw_event)

    def parse_payload(
        self,
        event: GameEventV2,
    ) -> GameEventPayload:
        """
        Parse the payload portion of an event into its typed model.
        
        Args:
            event: A validated GameEventV2
        
        Returns:
            A typed payload model (CombatPayload, SessionPayload, etc.)
        """
        payload_model = PAYLOAD_MODELS.get(event.event_type, GameEventPayload)
        return payload_model(**event.payload)


def parse_event(raw_event: dict[str, Any]) -> GameEventV2:
    """
    Convenience function for parsing a raw event.
    
    Args:
        raw_event: Raw event dictionary
    
    Returns:
        Validated GameEventV2
    """
    parser = EventParser()
    return parser.parse(raw_event)
