"""
Alert emission package for the GameGuard detection engine.

Exports:
    AlertService  — records alerts, creates cases, publishes to Kafka
    FeedbackService — distils reviewer decisions into labelled examples
"""

from detection_engine.alerting.alert_service import AlertService
from detection_engine.alerting.feedback_service import FeedbackService

__all__ = ["AlertService", "FeedbackService"]
