"""
Observability API — pipeline and data metrics.

Provides REST endpoints for:
    - Pipeline health metrics
    - DQ scores per layer/table
    - Anomaly detection rates
    - Case management statistics
"""

from __future__ import annotations

from fastapi import FastAPI
from pydantic import BaseModel
import psycopg2

from gameguard_common.config import get_settings
from gameguard_common.logging import get_logger, configure_logging

logger = get_logger(__name__)
configure_logging()

app = FastAPI(title="GameGuard Observability", version="0.1.0")
settings = get_settings()


class PipelineHealth(BaseModel):
    """Pipeline health metrics."""
    layer: str
    freshness_seconds: float
    records_processed: int
    dq_score: float
    status: str


class DQMetrics(BaseModel):
    """Data quality metrics."""
    table: str
    completeness: float
    uniqueness: float
    validity: float
    consistency: float
    freshness: float
    dq_score: float
    passed: bool


@app.get("/health")
async def health():
    return {"status": "healthy", "service": "observability"}


@app.get("/api/v1/health/pipeline", response_model=list[PipelineHealth])
async def get_pipeline_health():
    """Get health metrics for all pipeline layers."""
    # Placeholder implementation
    return [
        PipelineHealth(layer="bronze", freshness_seconds=30.0, records_processed=1000000, dq_score=0.99, status="healthy"),
        PipelineHealth(layer="silver", freshness_seconds=120.0, records_processed=980000, dq_score=0.98, status="healthy"),
        PipelineHealth(layer="gold", freshness_seconds=300.0, records_processed=950000, dq_score=0.97, status="healthy"),
    ]


@app.get("/api/v1/metrics/dq", response_model=list[DQMetrics])
async def get_dq_metrics():
    """Get DQ scores for all tables."""
    conn = psycopg2.connect(
        host=settings.postgres.host,
        port=settings.postgres.port,
        database=settings.postgres.database,
        user=settings.postgres.user,
        password=settings.postgres.password,
    )
    try:
        with conn.cursor() as cur:
            cur.execute("""
                SELECT table_name, completeness, uniqueness, validity,
                       consistency, freshness, dq_score, passed
                FROM dq_audit
                WHERE run_at > NOW() - INTERVAL '24 hours'
                ORDER BY run_at DESC
            """)
            rows = cur.fetchall()
            return [
                DQMetrics(
                    table=row[0],
                    completeness=row[1],
                    uniqueness=row[2],
                    validity=row[3],
                    consistency=row[4],
                    freshness=row[5],
                    dq_score=row[6],
                    passed=row[7],
                )
                for row in rows
            ]
    finally:
        conn.close()


@app.get("/api/v1/metrics/cases")
async def get_case_metrics():
    """Get case management statistics."""
    conn = psycopg2.connect(
        host=settings.postgres.host,
        port=settings.postgres.port,
        database=settings.postgres.database,
        user=settings.postgres.user,
        password=settings.postgres.password,
    )
    try:
        with conn.cursor() as cur:
            cur.execute("""
                SELECT review_status, COUNT(*)
                FROM fact_case
                GROUP BY review_status
            """)
            rows = cur.fetchall()
            return {"status_counts": {row[0]: row[1] for row in rows}}
    finally:
        conn.close()
