"""
Validation checks for incoming events.

Provides a suite of checks that run against events before they are
accepted for ingestion. Checks include schema validation, deduplication,
timestamp sanity, and payload size limits.
"""

from __future__ import annotations

import hashlib
import time
from typing import Any

from gameguard_common.logging import get_logger

logger = get_logger(__name__)

# ── In-Memory Dedup Cache (for single-instance; use Redis for multi-instance) ──
_dedup_cache: dict[str, float] = {}
_DEDUP_TTL_SECONDS = 300


class ValidationResult:
    """Result of a validation check."""

    def __init__(self, passed: bool, message: str | None = None):
        self.passed = passed
        self.message = message


def check_event_id_format(event_id: str) -> ValidationResult:
    """Check that event_id matches the expected pattern."""
    import re
    pattern = r"^evt_[a-zA-Z0-9_-]+$"
    if re.match(pattern, event_id):
        return ValidationResult(passed=True)
    return ValidationResult(
        passed=False,
        message=f"event_id '{event_id}' does not match pattern {pattern}",
    )


def check_deduplication(event_id: str) -> ValidationResult:
    """
    Check for duplicate event_id within the TTL window.
    
    Uses an in-memory cache. For distributed deployments, use Redis.
    """
    now = time.time()

    # Evict old entries
    to_evict = [k for k, v in _dedup_cache.items() if now - v > _DEDUP_TTL_SECONDS]
    for k in to_evict:
        del _dedup_cache[k]

    if event_id in _dedup_cache:
        return ValidationResult(
            passed=False,
            message=f"Duplicate event_id: {event_id}",
        )

    _dedup_cache[event_id] = now
    return ValidationResult(passed=True)


def check_payload_size(payload: dict[str, Any], max_bytes: int = 1_048_576) -> ValidationResult:
    """
    Check that the payload size is within limits.
    
    Args:
        payload: The event payload
        max_bytes: Maximum allowed size in bytes (default 1 MB)
    """
    import json
    size = len(json.dumps(payload).encode("utf-8"))
    if size > max_bytes:
        return ValidationResult(
            passed=False,
            message=f"Payload size {size} exceeds limit {max_bytes}",
        )
    return ValidationResult(passed=True)


def check_timestamp_sanity(event_time_str: str, ingestion_time_str: str) -> ValidationResult:
    """
    Check that event_time is before ingestion_time (sanity check).
    
    Events that arrive before they occurred (within reason) may indicate
    clock skew but are not necessarily invalid.
    """
    from datetime import datetime

    try:
        event_time = datetime.fromisoformat(event_time_str.replace("Z", "+00:00"))
        ingestion_time = datetime.fromisoformat(ingestion_time_str.replace("Z", "+00:00"))

        # event_time should not be after ingestion_time by more than 1 hour
        delta = ingestion_time - event_time
        if delta.total_seconds() < -3600:
            return ValidationResult(
                passed=False,
                message="event_time is more than 1 hour in the future relative to ingestion_time",
            )
        return ValidationResult(passed=True)
    except Exception as e:
        return ValidationResult(
            passed=False,
            message=f"Failed to parse timestamps: {str(e)}",
        )


def check_required_payload_fields(
    event_type: str,
    payload: dict[str, Any],
) -> ValidationResult:
    """
    Check that required payload fields are present for the given event type.
    
    This is a soft check — missing fields are logged but do not reject
    the event (payload can have extra fields per spec).
    """
    required_fields: dict[str, list[str]] = {
        "combat": ["weapon"],
        "session": ["session_id"],
        "match": ["match_subtype"],
        "report": ["reported_player_id", "reason"],
    }

    required = required_fields.get(event_type, [])
    missing = [f for f in required if f not in payload]

    if missing:
        logger.warning(
            "event_missing_payload_fields",
            event_type=event_type,
            missing_fields=missing,
        )

    return ValidationResult(passed=True)  # Soft check — warn only
