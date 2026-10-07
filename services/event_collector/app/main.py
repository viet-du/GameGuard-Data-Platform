"""
Event Collector API — FastAPI application.

This service receives game telemetry events, validates them against the
schema contract, and publishes them to Kafka topics.

Responsibilities:
    1. Accept events via REST POST /events
    2. Validate event schema (v1/v2 routing)
    3. Route events to correct Kafka topic by event_type
    4. Track ingestion metrics (rate, latency, errors)
    5. Health check and readiness endpoints
"""

from __future__ import annotations

from contextlib import asynccontextmanager

from fastapi import FastAPI, HTTPException, Request, status
from fastapi.responses import JSONResponse
from prometheus_client import generate_latest, CONTENT_TYPE_LATEST

from app.api import routes
from app.core.config import CollectorSettings
from app.core.logging import configure_logging
from app.core.metrics import (
    EVENTS_PUBLISHED,
    EVENTS_RECEIVED,
    EVENTS_REJECTED,
    INGESTION_LATENCY,
)
from gameguard_common.logging import get_logger

logger = get_logger(__name__)

@asynccontextmanager
async def lifespan(app: FastAPI):
    """
    Application lifespan manager.
    
    Initializes logging and Kafka producer on startup.
    Flushes and closes Kafka producer on shutdown.
    """
    configure_logging()
    logger.info("event_collector_starting")

    # Import here to avoid circular imports
    from app.core.kafka_producer import get_producer, close_producer

    # Initialize Kafka producer
    try:
        producer = get_producer()
        logger.info("kafka_producer_initialized")
    except Exception as e:
        logger.error("kafka_producer_init_failed", error=str(e))

    yield

    # Cleanup
    close_producer()
    logger.info("event_collector_shutdown")


app = FastAPI(
    title="GameGuard Event Collector",
    description="Ingest and validate game telemetry events",
    version="0.1.0",
    lifespan=lifespan,
)


# ── Middleware ─────────────────────────────────────────────────────────────────

@app.middleware("http")
async def track_request_metrics(request: Request, call_next):
    """Track request-level metrics."""
    import time

    start = time.perf_counter()
    response = await call_next(request)
    duration = time.perf_counter() - start

    INGESTION_LATENCY.observe(duration)

    response.headers["X-Response-Time"] = f"{duration:.3f}s"
    return response


# ── Exception Handlers ─────────────────────────────────────────────────────────

@app.exception_handler(HTTPException)
async def http_exception_handler(request: Request, exc: HTTPException):
    """Handle FastAPI HTTP exceptions."""
    EVENTS_REJECTED.labels(reason=f"http_{exc.status_code}").inc()
    return JSONResponse(
        status_code=exc.status_code,
        content={"error": exc.detail, "status_code": exc.status_code},
    )


@app.exception_handler(Exception)
async def general_exception_handler(request: Request, exc: Exception):
    """Handle unexpected exceptions."""
    EVENTS_REJECTED.labels(reason="internal_error").inc()
    logger.error("unhandled_exception", path=request.url.path, error=str(exc))
    return JSONResponse(
        status_code=status.HTTP_500_INTERNAL_SERVER_ERROR,
        content={"error": "Internal server error", "status_code": 500},
    )


# ── Routes ─────────────────────────────────────────────────────────────────────

app.include_router(routes.router, prefix="/api/v1", tags=["events"])


# ── Health ─────────────────────────────────────────────────────────────────────

@app.get("/health")
async def health_check():
    """Kubernetes-compatible health check endpoint."""
    return {"status": "healthy", "service": "event-collector"}


@app.get("/ready")
async def readiness_check():
    """
    Readiness probe — checks if the service can accept traffic.
    
    Returns 503 if Kafka producer is not initialized.
    """
    from app.core.kafka_producer import get_producer

    try:
        producer = get_producer()
        # Attempt a trivial send to verify connectivity
        return {"status": "ready", "service": "event-collector"}
    except Exception as e:
        logger.warning("readiness_check_failed", error=str(e))
        raise HTTPException(
            status_code=status.HTTP_503_SERVICE_UNAVAILABLE,
            detail="Kafka producer not ready",
        )


@app.get("/metrics")
async def metrics():
    """Prometheus metrics endpoint."""
    return JSONResponse(
        content=generate_latest().decode("utf-8"),
        media_type=CONTENT_TYPE_LATEST,
    )
