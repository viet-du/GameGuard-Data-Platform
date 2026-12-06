"""
Event contract validation using Pydantic.

Provides strict schema validation for incoming events before they are
accepted and published to Kafka.
"""

from __future__ import annotations

from datetime import datetime
from typing import Any

from pydantic import BaseModel, Field, field_validator, ValidationError

from gameguard_common.events import EVENT_TYPES, EVENT_SUBTYPES
from gameguard_common.logging import get_logger

logger = get_logger(__name__)


class GameEventContract(BaseModel):
    """
    Strict event contract for validation at ingestion.
    
    This is a subset of GameEventV2 focused on the fields that must be
    present and valid at the API boundary.
    """
    model_config = {"extra": "forbid"}

    event_id: str = Field(..., pattern=r"^evt_[a-zA-Z0-9_-]+$", max_length=128)
    event_type: str
    schema_version: int = Field(..., ge=1, le=10)
    player_id: str = Field(..., min_length=1, max_length=64)
    match_id: str = Field(..., min_length=1, max_length=64)
    event_time: datetime
    game_version: str = Field(..., pattern=r"^\d+\.\d+\.\d+.*$")
    server_id: str = Field(..., min_length=1, max_length=64)
    payload: dict[str, Any] = Field(default_factory=dict)

    @field_validator("event_type")
    @classmethod
    def validate_event_type(cls, v: str) -> str:
        if v not in EVENT_TYPES.__args__:  # type: ignore
            raise ValueError(f"Invalid event_type: {v}")
        return v

    @field_validator("event_time")
    @classmethod
    def validate_event_time_not_future(cls, v: datetime) -> datetime:
        """Reject events with event_time more than 1 hour in the future."""
        from datetime import timedelta, timezone
        now = datetime.now(timezone.utc)
        event_time = v if v.tzinfo is not None else v.replace(tzinfo=timezone.utc)
        if event_time > now + timedelta(hours=1):
            raise ValueError("event_time cannot be more than 1 hour in the future")
        return v


def validate_event(raw: dict[str, Any]) -> tuple[bool, GameEventContract | str]:
    """
    Validate a raw event against the contract.
    
    Args:
        raw: Raw event dictionary from the API request
    
    Returns:
        A tuple of (is_valid, validated_event_or_error_message)
    """
    try:
        event = GameEventContract(**raw)
        return True, event
    except ValidationError as e:
        errors = e.errors()
        logger.warning(
            "event_validation_failed",
            event_id=raw.get("event_id"),
            errors=[{
                "field": ".".join(str(x) for x in err["loc"]),
                "message": err["msg"],
            } for err in errors],
        )
        error_summary = "; ".join(
            f"{'.'.join(str(x) for x in e['loc'])}: {e['msg']}"
            for e in errors
        )
        return False, error_summary
