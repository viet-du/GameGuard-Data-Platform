"""
API routes for the Event Collector service.

Provides REST endpoints for event ingestion, batch submission, and health checks.
"""

from __future__ import annotations

import time
from datetime import datetime, timedelta, timezone
from typing import Annotated, Any, Optional

from fastapi import APIRouter, HTTPException, status, Body, Header
from pydantic import BaseModel, Field, field_validator

from app.core.kafka_producer import get_producer
from gameguard_common.events import EventParser, EVENT_TYPES, GameEventV2
from gameguard_common.kafka import KafkaClient
from gameguard_common.config import get_settings
from gameguard_common.logging import get_logger

logger = get_logger(__name__)
router = APIRouter()

from app.core.metrics import (
    EVENTS_RECEIVED,
    EVENTS_PUBLISHED,
    EVENTS_REJECTED,
    INGESTION_LATENCY,
)

# Module-level start time
START_TIME = time.time()

# Topic routing map
TOPIC_MAP = {
    "session": "game.events.session",
    "match": "game.events.raw",
    "combat": "game.events.combat",
    "movement": "game.events.raw",
    "economy": "game.events.raw",
    "system": "game.events.system",
    "report": "game.events.report",
}

RAW_TOPIC = "game.events.raw"


# ── Request / Response Models ─────────────────────────────────────────────────

class EventSubmitRequest(BaseModel):
    """Request body for single event submission."""
    model_config = {"extra": "forbid"}

    event_id: str = Field(..., pattern=r"^evt_[a-zA-Z0-9_-]+$")
    event_type: str
    schema_version: int = Field(2, ge=1, le=10)
    player_id: str
    match_id: str
    event_time: datetime
    game_version: str
    server_id: str
    payload: dict[str, object] = Field(default_factory=dict)

    @field_validator("event_time")
    @classmethod
    def validate_event_time_not_future(cls, v: datetime) -> datetime:
        """Từ chối event có event_time vượt quá 1 giờ trong tương lai (trả 422).

        Chuẩn hoá về UTC-aware trước khi so sánh, vì event gửi lên có thể
        kèm timezone offset ("...Z") còn datetime.utcnow() là naive.
        """
        now = datetime.now(timezone.utc)
        event_time = v if v.tzinfo is not None else v.replace(tzinfo=timezone.utc)
        if event_time > now + timedelta(hours=1):
            raise ValueError("event_time cannot be more than 1 hour in the future")
        return v


class EventSubmitResponse(BaseModel):
    status: str
    event_id: str
    topic: str | None = None
    detail: str | None = None


class BatchSubmitRequest(BaseModel):
    events: list[EventSubmitRequest] = Field(..., min_length=1, max_length=1000)


class BatchSubmitResponse(BaseModel):
    total: int
    accepted: int
    rejected: int
    topics: dict[str, int]


# ── Routes ───────────────────────────────────────────────────────────────────

@router.post("/events", response_model=EventSubmitResponse, status_code=status.HTTP_202_ACCEPTED)
async def submit_event(
    event: EventSubmitRequest,
    x_forwarded_for: str | None = None,
) -> EventSubmitResponse:
    """
    Submit a single game telemetry event.
    
    The event is validated, enriched with ingestion_time, and published to
    the appropriate Kafka topic based on event_type.
    
    Returns 202 Accepted if the event is queued successfully.
    """
    EVENTS_RECEIVED.labels(
        event_type=event.event_type,
        schema_version=str(event.schema_version),
    ).inc()

    try:
        producer = get_producer()
        kafka_client = KafkaClient()

        # Build the full event with ingestion_time
        kafka_event = {
            "event_id": event.event_id,
            "event_type": event.event_type,
            "schema_version": event.schema_version,
            "player_id": event.player_id,
            "match_id": event.match_id,
            "event_time": event.event_time.isoformat(),
            "ingestion_time": datetime.utcnow().isoformat(),
            "game_version": event.game_version,
            "server_id": event.server_id,
            "payload": event.payload,
        }

        # Route to specialized topic
        topic = TOPIC_MAP.get(event.event_type, RAW_TOPIC)

        # Always publish to raw topic as system of record
        kafka_client.send_event(
            topic=RAW_TOPIC,
            event=kafka_event,
            key=event.player_id,
        )
        EVENTS_PUBLISHED.labels(topic=RAW_TOPIC, event_type=event.event_type).inc()

        # Also publish to specialized topic if different
        if topic != RAW_TOPIC:
            kafka_client.send_event(
                topic=topic,
                event=kafka_event,
                key=event.match_id if event.event_type == "combat" else event.player_id,
            )
            EVENTS_PUBLISHED.labels(topic=topic, event_type=event.event_type).inc()

        logger.info(
            "event_submitted",
            event_id=event.event_id,
            event_type=event.event_type,
            topic=topic,
        )

        return EventSubmitResponse(
            status="accepted",
            event_id=event.event_id,
            topic=topic,
        )

    except Exception as e:
        EVENTS_REJECTED.labels(reason="kafka_error").inc()
        logger.error("event_submit_failed", event_id=event.event_id, error=str(e))
        raise HTTPException(
            status_code=status.HTTP_500_INTERNAL_SERVER_ERROR,
            detail=f"Failed to publish event: {str(e)}",
        )


@router.post("/events/batch", response_model=BatchSubmitResponse, status_code=status.HTTP_202_ACCEPTED)
async def submit_batch(
    batch: BatchSubmitRequest,
) -> BatchSubmitResponse:
    """
    Submit a batch of events in a single request.
    
    Events are published to Kafka asynchronously for throughput.
    Partial failures are reported in the response.
    """
    accepted = 0
    rejected = 0
    topics: dict[str, int] = {}

    try:
        get_producer()  # khởi tạo producer trước khi build payload
        kafka_client = KafkaClient()

        # Gom toàn bộ event vào một danh sách rồi publish một lần.
        # `send_event` chặn chờ ack từng event → tuyến tính theo số event,
        # làm nghẽn API ingestion. Batch publish chờ ack một lần cuối.
        pending: list[tuple[str, dict[str, Any], Optional[str]]] = []
        event_types: list[str] = []

        for event in batch.events:
            try:
                kafka_event = {
                    "event_id": event.event_id,
                    "event_type": event.event_type,
                    "schema_version": event.schema_version,
                    "player_id": event.player_id,
                    "match_id": event.match_id,
                    "event_time": event.event_time.isoformat(),
                    "ingestion_time": datetime.utcnow().isoformat(),
                    "game_version": event.game_version,
                    "server_id": event.server_id,
                    "payload": event.payload,
                }
                topic = TOPIC_MAP.get(event.event_type, RAW_TOPIC)

                # Luôn ghi vào raw topic — system of record
                pending.append((RAW_TOPIC, kafka_event, event.player_id))
                event_types.append(event.event_type)
                topics[topic] = topics.get(topic, 0) + 1

                # Ghi thêm vào topic chuyên biệt nếu khác raw
                if topic != RAW_TOPIC:
                    pending.append((topic, kafka_event, event.player_id))

            except Exception:
                EVENTS_REJECTED.labels(reason="batch_item_error").inc()
                rejected += 1

        if pending:
            sent = kafka_client.send_batch_multi_topic(pending)
            # Mỗi event sinh ra 1 bản ghi raw + (0..1) bản ghi topic riêng
            raw_count = sum(1 for t, _, _ in pending if t == RAW_TOPIC)
            accepted += raw_count
            for (topic, _, _), et in zip(pending, event_types * 2):
                EVENTS_PUBLISHED.labels(topic=topic, event_type=et).inc()
            if sent < len(pending):
                EVENTS_REJECTED.labels(
                    reason="batch_publish_partial"
                ).inc(len(pending) - sent)

    except Exception as e:
        logger.error("batch_submit_global_error", error=str(e))
        raise HTTPException(
            status_code=status.HTTP_500_INTERNAL_SERVER_ERROR,
            detail=f"Batch submission failed: {str(e)}",
        )

    return BatchSubmitResponse(
        total=len(batch.events),
        accepted=accepted,
        rejected=rejected,
        topics=topics,
    )


@router.get("/stats")
async def get_stats() -> dict:
    """Get collector statistics."""
    import psutil
    return {
        "uptime_seconds": time.time() - START_TIME,
        "memory_mb": psutil.Process().memory_info().rss / 1024 / 1024,
        "events_received_total": sum(c._value.get() for c in EVENTS_RECEIVED._metrics.values()),
        "events_published_total": sum(c._value.get() for c in EVENTS_PUBLISHED._metrics.values()),
        "events_rejected_total": sum(c._value.get() for c in EVENTS_REJECTED._metrics.values()),
    }
