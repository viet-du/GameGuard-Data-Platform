"""
Case Management API.

Provides REST endpoints for:
    - Listing and filtering investigation cases
    - Retrieving case details with evidence
    - Updating case review status and labels
    - Submitting reviewer feedback

Review lifecycle:
    DETECTED → TRIAGED → {FALSE_POSITIVE, NEEDS_REVIEW → {CONFIRMED_ABNORMAL, DISMISSED}}
"""

from __future__ import annotations

from datetime import datetime
from typing import Optional
from enum import Enum

from fastapi import FastAPI, HTTPException, Query
from pydantic import BaseModel, Field
import psycopg2

from gameguard_common.config import get_settings
from gameguard_common.logging import get_logger, configure_logging

logger = get_logger(__name__)
configure_logging()

app = FastAPI(title="GameGuard Case Management", version="0.1.0")

settings = get_settings()


# ── Enums ─────────────────────────────────────────────────────────────────────

class ReviewStatus(str, Enum):
    """Case review lifecycle status."""
    DETECTED = "DETECTED"
    TRIAGED = "TRIAGED"
    FALSE_POSITIVE = "FALSE_POSITIVE"
    NEEDS_REVIEW = "NEEDS_REVIEW"
    CONFIRMED_ABNORMAL = "CONFIRMED_ABNORMAL"
    DISMISSED = "DISMISSED"


class RiskLevel(str, Enum):
    """Risk level classification."""
    NORMAL = "NORMAL"
    REVIEW = "REVIEW"
    HIGH_RISK = "HIGH_RISK"


# ── Pydantic Models ─────────────────────────────────────────────────────────

class CaseCreate(BaseModel):
    player_id: str
    match_id: Optional[str] = None
    risk_score: float = Field(..., ge=0.0, le=1.0)
    risk_level: RiskLevel
    detector_version: str
    feature_version: str
    top_signals: list[dict] = Field(default_factory=list)
    historical_context: dict = Field(default_factory=dict)
    related_reports: list[str] = Field(default_factory=list)


class CaseResponse(BaseModel):
    case_id: str
    player_id: str
    match_id: Optional[str]
    created_at: datetime
    updated_at: datetime
    risk_score: float
    risk_level: str
    detector_version: str
    feature_version: str
    top_signals: list[dict]
    historical_context: dict
    related_reports: list[str]
    review_status: str
    reviewer_id: Optional[str]
    reviewer_label: Optional[str]
    reviewed_at: Optional[datetime]
    evidence_package: Optional[dict]


class CaseUpdate(BaseModel):
    review_status: Optional[ReviewStatus] = None
    reviewer_id: Optional[str] = None
    reviewer_label: Optional[str] = None
    review_notes: Optional[str] = None


class CaseListResponse(BaseModel):
    total: int
    cases: list[CaseResponse]


# ── Database ─────────────────────────────────────────────────────────────────

def get_connection():
    """Get a database connection."""
    return psycopg2.connect(
        host=settings.postgres.host,
        port=settings.postgres.port,
        database=settings.postgres.database,
        user=settings.postgres.user,
        password=settings.postgres.password,
    )


def case_to_response(row: tuple) -> CaseResponse:
    """Convert a database row to CaseResponse."""
    return CaseResponse(
        case_id=row[0],
        player_id=row[1],
        match_id=row[2],
        created_at=row[3],
        updated_at=row[4],
        risk_score=row[5],
        risk_level=row[6],
        detector_version=row[7],
        feature_version=row[8],
        top_signals=row[9] or [],
        historical_context=row[10] or {},
        related_reports=row[11] or [],
        review_status=row[12],
        reviewer_id=row[13],
        reviewer_label=row[14],
        reviewed_at=row[15],
        evidence_package=row[16],
    )


# ── Routes ─────────────────────────────────────────────────────────────────

@app.get("/health")
async def health():
    return {"status": "healthy", "service": "case-management"}


@app.post("/api/v1/cases", response_model=CaseResponse, status_code=201)
async def create_case(case: CaseCreate):
    """Create a new investigation case."""
    import uuid
    import json

    case_id = f"case_{uuid.uuid4().hex[:12]}"
    now = datetime.utcnow()

    conn = get_connection()
    try:
        with conn.cursor() as cur:
            cur.execute("""
                INSERT INTO fact_case (
                    case_id, player_id, match_id, created_at, updated_at,
                    risk_score, risk_level, detector_version, feature_version,
                    top_signals, historical_context, related_reports,
                    review_status, evidence_package
                ) VALUES (
                    %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s
                )
                RETURNING *
            """, (
                case_id,
                case.player_id,
                case.match_id,
                now, now,
                case.risk_score,
                case.risk_level.value,
                case.detector_version,
                case.feature_version,
                json.dumps(case.top_signals),
                json.dumps(case.historical_context),
                json.dumps(case.related_reports),
                ReviewStatus.DETECTED.value,
                json.dumps({}),
            ))
            row = cur.fetchone()
            conn.commit()
    finally:
        conn.close()

    logger.info("case_created", case_id=case_id, player_id=case.player_id)
    return case_to_response(row)


@app.get("/api/v1/cases", response_model=CaseListResponse)
async def list_cases(
    review_status: Optional[ReviewStatus] = None,
    risk_level: Optional[RiskLevel] = None,
    limit: int = Query(default=50, le=100),
    offset: int = 0,
):
    """List investigation cases with optional filters."""
    conn = get_connection()
    try:
        with conn.cursor() as cur:
            where_clauses = []
            params = []

            if review_status:
                where_clauses.append("review_status = %s")
                params.append(review_status.value)
            if risk_level:
                where_clauses.append("risk_level = %s")
                params.append(risk_level.value)

            where_sql = " AND ".join(where_clauses) if where_clauses else "1=1"

            cur.execute(f"SELECT COUNT(*) FROM fact_case WHERE {where_sql}", params)
            total = cur.fetchone()[0]

            query = f"""
                SELECT * FROM fact_case
                WHERE {where_sql}
                ORDER BY risk_score DESC, created_at DESC
                LIMIT %s OFFSET %s
            """
            cur.execute(query, params + [limit, offset])
            rows = cur.fetchall()

            return CaseListResponse(
                total=total,
                cases=[case_to_response(row) for row in rows],
            )
    finally:
        conn.close()


@app.get("/api/v1/cases/{case_id}", response_model=CaseResponse)
async def get_case(case_id: str):
    """Get a specific case with full details."""
    conn = get_connection()
    try:
        with conn.cursor() as cur:
            cur.execute("SELECT * FROM fact_case WHERE case_id = %s", (case_id,))
            row = cur.fetchone()
            if not row:
                raise HTTPException(status_code=404, detail="Case not found")
            return case_to_response(row)
    finally:
        conn.close()


@app.patch("/api/v1/cases/{case_id}", response_model=CaseResponse)
async def update_case(case_id: str, update: CaseUpdate):
    """Update a case (status, reviewer, label)."""
    conn = get_connection()
    try:
        with conn.cursor() as cur:
            # Check exists
            cur.execute("SELECT * FROM fact_case WHERE case_id = %s", (case_id,))
            row = cur.fetchone()
            if not row:
                raise HTTPException(status_code=404, detail="Case not found")

            # Build update
            updates = []
            params = []
            if update.review_status:
                updates.append("review_status = %s")
                params.append(update.review_status.value)
            if update.reviewer_id:
                updates.append("reviewer_id = %s")
                params.append(update.reviewer_id)
            if update.reviewer_label:
                updates.append("reviewer_label = %s")
                params.append(update.reviewer_label)
            if update.review_notes:
                updates.append("review_notes = %s")
                params.append(update.review_notes)

            updates.append("updated_at = %s")
            params.append(datetime.utcnow())

            if update.review_status:
                updates.append("reviewed_at = %s")
                params.append(datetime.utcnow())

            params.append(case_id)

            query = f"""
                UPDATE fact_case
                SET {', '.join(updates)}
                WHERE case_id = %s
                RETURNING *
            """
            cur.execute(query, params)
            row = cur.fetchone()
            conn.commit()

            logger.info(
                "case_updated",
                case_id=case_id,
                review_status=update.review_status,
                reviewer_id=update.reviewer_id,
            )
            return case_to_response(row)
    finally:
        conn.close()
