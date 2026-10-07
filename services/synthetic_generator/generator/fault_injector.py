"""
Fault injector — injects data quality faults separately from behavioral anomalies.

DQ faults and behavioral anomalies are injected independently:
- Behavioral anomalies: unrealistic stats (aimbot-like accuracy, impossible K/D)
- DQ faults: missing/null fields, duplicate IDs, schema violations, late events

This separation allows evaluation of both detection accuracy and data quality monitoring.
"""

from __future__ import annotations

import random
from datetime import datetime, timedelta
from typing import Any


class FaultInjector:
    """
    Injects data quality faults into events.
    
    Faults are injected INDEPENDENTLY from behavioral anomalies.
    The generator produces realistic behavioral data, and the fault injector
    randomly corrupts a small fraction of events for DQ testing.
    
    Available fault types:
    - NULL_FIELD: Random field set to null
    - DUPLICATE_ID: Duplicate event_id
    - MISSING_FIELD: Required field removed
    - FUTURE_TIMESTAMP: event_time in the future
    - PAST_TIMESTAMP: event_time far in the past
    - SCHEMA_VIOLATION: Extra or missing required field
    - LARGE_PAYLOAD: Payload exceeds size limit
    """

    FAULT_TYPES = [
        "NULL_FIELD",
        "DUPLICATE_ID",
        "MISSING_FIELD",
        "FUTURE_TIMESTAMP",
        "PAST_TIMESTAMP",
        "SCHEMA_VIOLATION",
        "LARGE_PAYLOAD",
    ]

    REQUIRED_FIELDS = [
        "event_id", "event_type", "schema_version",
        "player_id", "match_id", "event_time",
        "ingestion_time", "game_version", "server_id",
    ]

    def __init__(self, seed: int = 42, fault_rate: float = 0.01):
        """
        Initialize the fault injector.
        
        Args:
            seed: Random seed for reproducibility
            fault_rate: Probability of injecting a fault into each event
        """
        self.rng = random.Random(seed)
        self.fault_rate = fault_rate
        self._injected_event_ids = set()

    def should_inject(self) -> bool:
        """Determine if a fault should be injected."""
        return self.rng.random() < self.fault_rate

    def inject(self, event: dict[str, Any]) -> dict[str, Any]:
        """
        Inject a fault into an event.
        
        Picks a random fault type and applies it.
        
        Args:
            event: The event to inject a fault into
        
        Returns:
            The event with the fault injected
        """
        if not self.should_inject():
            return event

        fault_type = self.rng.choice(self.FAULT_TYPES)

        if fault_type == "NULL_FIELD":
            return self._inject_null_field(event)
        elif fault_type == "DUPLICATE_ID":
            return self._inject_duplicate_id(event)
        elif fault_type == "MISSING_FIELD":
            return self._inject_missing_field(event)
        elif fault_type == "FUTURE_TIMESTAMP":
            return self._inject_future_timestamp(event)
        elif fault_type == "PAST_TIMESTAMP":
            return self._inject_past_timestamp(event)
        elif fault_type == "SCHEMA_VIOLATION":
            return self._inject_schema_violation(event)
        elif fault_type == "LARGE_PAYLOAD":
            return self._inject_large_payload(event)

        return event

    def _inject_null_field(self, event: dict[str, Any]) -> dict[str, Any]:
        """Set a random field to null."""
        fields = ["player_id", "match_id", "game_version", "server_id"]
        field = self.rng.choice(fields)
        if field in event:
            event[field] = None
        return event

    def _inject_duplicate_id(self, event: dict[str, Any]) -> dict[str, Any]:
        """Set event_id to a previously generated ID."""
        if self._injected_event_ids:
            event["event_id"] = self.rng.choice(list(self._injected_event_ids))
        return event

    def _inject_missing_field(self, event: dict[str, Any]) -> dict[str, Any]:
        """Remove a required field."""
        field = self.rng.choice(self.REQUIRED_FIELDS)
        if field in event:
            del event[field]
        return event

    def _inject_future_timestamp(self, event: dict[str, Any]) -> dict[str, Any]:
        """Set event_time to a future timestamp."""
        future = datetime.utcnow() + timedelta(days=2)
        event["event_time"] = future.isoformat()
        return event

    def _inject_past_timestamp(self, event: dict[str, Any]) -> dict[str, Any]:
        """Set event_time to a very old timestamp."""
        past = datetime.utcnow() - timedelta(days=30)
        event["event_time"] = past.isoformat()
        return event

    def _inject_schema_violation(self, event: dict[str, Any]) -> dict[str, Any]:
        """Remove schema_version or set invalid type."""
        if self.rng.random() < 0.5:
            if "schema_version" in event:
                del event["schema_version"]
        else:
            event["schema_version"] = "v2"  # String instead of int
        return event

    def _inject_large_payload(self, event: dict[str, Any]) -> dict[str, Any]:
        """Add large padding to payload to exceed size limit."""
        event["payload"] = event.get("payload", {})
        event["payload"]["_dq_fault_padding"] = "X" * 2_000_000  # 2MB padding
        return event

    def track_event_id(self, event_id: str) -> None:
        """Track an event_id for duplicate injection."""
        self._injected_event_ids.add(event_id)
