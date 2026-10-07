"""
Pydantic schemas for case management API.

These models mirror the PostgreSQL fact_case table structure.
"""

from __future__ import annotations

from datetime import datetime
from typing import Any, Optional
from enum import Enum

from pydantic import BaseModel, Field


class ReviewStatus(str, Enum):
    """Case lifecycle states."""
    DETECTED = "DETECTED"
    TRIAGED = "TRIAGED"
    FALSE_POSITIVE = "FALSE_POSITIVE"
    NEEDS_REVIEW = "NEEDS_REVIEW"
    CONFIRMED_ABNORMAL = "CONFIRMED_ABNORMAL"
    DISMISSED = "DISMISSED"


class RiskLevel(str, Enum):
    """Risk classification levels."""
    NORMAL = "NORMAL"
    REVIEW = "REVIEW"
    HIGH_RISK = "HIGH_RISK"


class SignalContribution(BaseModel):
    """A single anomaly signal contributing to the risk score."""
    signal_name: str
    signal_value: float
    threshold: float
    contribution: float
    signal_type: str  # "statistical", "rule", "behavioral"


class CaseBase(BaseModel):
    """Base case fields."""
    player_id: str
    match_id: Optional[str] = None
    risk_score: float = Field(..., ge=0.0, le=1.0)
    risk_level: RiskLevel
    detector_version: str
    feature_version: str


class CaseCreate(CaseBase):
    """Request to create a new case."""
    top_signals: list[SignalContribution] = Field(default_factory=list)
    historical_context: dict[str, Any] = Field(default_factory=dict)
    related_reports: list[str] = Field(default_factory=list)


class CaseResponse(CaseBase):
    """Full case response."""
    case_id: str
    created_at: datetime
    updated_at: datetime
    review_status: ReviewStatus
    reviewer_id: Optional[str] = None
    reviewer_label: Optional[str] = None
    reviewed_at: Optional[datetime] = None
    review_notes: Optional[str] = None
    top_signals: list[SignalContribution]
    historical_context: dict[str, Any]
    related_reports: list[str]
    evidence_package: dict[str, Any] = Field(default_factory=dict)


class CaseListFilter(BaseModel):
    """Filter criteria for listing cases."""
    review_status: Optional[ReviewStatus] = None
    risk_level: Optional[RiskLevel] = None
    player_id: Optional[str] = None
    min_risk_score: Optional[float] = Field(None, ge=0.0, le=1.0)
    max_risk_score: Optional[float] = Field(None, ge=0.0, le=1.0)
    created_after: Optional[datetime] = None
    created_before: Optional[datetime] = None
