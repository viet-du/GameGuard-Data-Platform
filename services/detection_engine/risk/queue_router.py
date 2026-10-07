"""
Queue router — routes scored cases to appropriate investigation queues.

Cases are routed based on risk_level and queue thresholds:
    - NORMAL: No case created
    - REVIEW: Added to standard investigation queue
    - HIGH_RISK: Added to priority investigation queue
"""

from __future__ import annotations

from typing import Optional
from dataclasses import dataclass
from datetime import datetime

from gameguard_common.logging import get_logger

logger = get_logger(__name__)


@dataclass
class CaseAssignment:
    """Assignment of a case to a queue."""
    case_id: str
    player_id: str
    queue: str  # NORMAL, REVIEW, HIGH_RISK
    priority: int  # 1 (highest) to 5
    assigned_at: datetime


class QueueRouter:
    """
    Routes risk scores to investigation queues.
    
    Queues:
        - HIGH_RISK: Immediate attention required (priority 1)
        - REVIEW: Standard review queue (priority 2-3)
        - NORMAL: No case created, logged for monitoring
    """

    QUEUE_PRIORITY = {
        "HIGH_RISK": 1,
        "REVIEW": 3,
        "NORMAL": 5,
    }

    def __init__(self, review_threshold: float = 0.60, high_risk_threshold: float = 0.85):
        self.review_threshold = review_threshold
        self.high_risk_threshold = high_risk_threshold

    def route(
        self,
        player_id: str,
        match_id: Optional[str],
        risk_score: float,
        risk_level: str,
    ) -> CaseAssignment | None:
        """
        Route a case to the appropriate queue.
        
        Args:
            player_id: Player identifier
            match_id: Match identifier
            risk_score: Computed risk score
            risk_level: Computed risk level
        
        Returns:
            CaseAssignment if a case should be created, None otherwise
        """
        if risk_level == "NORMAL":
            logger.debug(
                "case_not_created_normal",
                player_id=player_id,
                risk_score=risk_score,
            )
            return None

        import uuid
        case_id = f"case_{uuid.uuid4().hex[:12]}"

        assignment = CaseAssignment(
            case_id=case_id,
            player_id=player_id,
            queue=risk_level,
            priority=self.QUEUE_PRIORITY.get(risk_level, 5),
            assigned_at=datetime.utcnow(),
        )

        logger.info(
            "case_routed_to_queue",
            case_id=case_id,
            player_id=player_id,
            queue=risk_level,
            priority=assignment.priority,
            risk_score=round(risk_score, 4),
        )

        return assignment

    def get_queue_order(self, assignments: list[CaseAssignment]) -> list[CaseAssignment]:
        """
        Sort assignments by priority for investigation order.
        
        Returns:
            Sorted list (highest priority first)
        """
        return sorted(assignments, key=lambda a: (a.priority, a.assigned_at))
