"""
Case lifecycle management.

Handles state transitions in the review workflow:
    DETECTED → TRIAGED → {FALSE_POSITIVE, NEEDS_REVIEW → {CONFIRMED_ABNORMAL, DISMISSED}}

Provides validators to ensure only valid transitions are allowed.
"""

from __future__ import annotations

from typing import Optional
from enum import Enum

from gameguard_common.logging import get_logger

logger = get_logger(__name__)


class CaseStatus(str, Enum):
    """All valid case statuses in the lifecycle."""
    DETECTED = "DETECTED"
    TRIAGED = "TRIAGED"
    FALSE_POSITIVE = "FALSE_POSITIVE"
    NEEDS_REVIEW = "NEEDS_REVIEW"
    CONFIRMED_ABNORMAL = "CONFIRMED_ABNORMAL"
    DISMISSED = "DISMISSED"


# Valid state transitions
VALID_TRANSITIONS: dict[CaseStatus, set[CaseStatus]] = {
    CaseStatus.DETECTED: {CaseStatus.TRIAGED, CaseStatus.FALSE_POSITIVE},
    CaseStatus.TRIAGED: {CaseStatus.FALSE_POSITIVE, CaseStatus.NEEDS_REVIEW},
    CaseStatus.NEEDS_REVIEW: {CaseStatus.CONFIRMED_ABNORMAL, CaseStatus.DISMISSED},
    CaseStatus.FALSE_POSITIVE: set(),  # Terminal
    CaseStatus.CONFIRMED_ABNORMAL: set(),  # Terminal
    CaseStatus.DISMISSED: set(),  # Terminal
}


class LifecycleError(Exception):
    """Raised when an invalid state transition is attempted."""
    pass


def validate_transition(
    current_status: CaseStatus,
    new_status: CaseStatus,
) -> bool:
    """
    Validate that a status transition is allowed.
    
    Args:
        current_status: Current case status
        new_status: Proposed new status
    
    Returns:
        True if the transition is valid
    
    Raises:
        LifecycleError: If the transition is not allowed
    """
    if current_status == new_status:
        raise LifecycleError(f"Case is already in status: {current_status.value}")

    valid_next = VALID_TRANSITIONS.get(current_status, set())

    if new_status not in valid_next:
        raise LifecycleError(
            f"Invalid transition: {current_status.value} → {new_status.value}. "
            f"Valid next states from {current_status.value}: {[s.value for s in valid_next]}"
        )

    logger.info(
        "case_lifecycle_transition",
        current_status=current_status.value,
        new_status=new_status.value,
    )

    return True


def get_available_transitions(current_status: CaseStatus) -> list[str]:
    """Get list of available next states."""
    return [s.value for s in VALID_TRANSITIONS.get(current_status, set())]


def is_terminal(status: CaseStatus) -> bool:
    """Check if a status is terminal (no further transitions allowed)."""
    return len(VALID_TRANSITIONS.get(status, set())) == 0
