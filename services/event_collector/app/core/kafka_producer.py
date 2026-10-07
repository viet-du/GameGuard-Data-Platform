"""
Kafka producer for the Event Collector service.

Wraps the shared Kafka producer with collector-specific retry and error handling.
"""

from __future__ import annotations

import os
import time
from typing import Any, Optional

from kafka import KafkaProducer as _KafkaProducer
from kafka.errors import KafkaError

from gameguard_common.logging import get_logger

logger = get_logger(__name__)

_producer: Optional[_KafkaProducer] = None


def get_producer() -> _KafkaProducer:
    """
    Get or create the Kafka producer singleton.
    
    Returns:
        A configured KafkaProducer instance
    """
    global _producer
    if _producer is None:
        bootstrap = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "kafka:9092")
        _producer = _KafkaProducer(
            bootstrap_servers=bootstrap,
            acks="all",
            retries=3,
            retry_backoff_ms=500,
            compression_type="gzip",
            max_in_flight_requests_per_connection=1,
            linger_ms=5,
            batch_size=16384,
        )
        logger.info("kafka_producer_created", bootstrap_servers=bootstrap)
    return _producer


def close_producer() -> None:
    """Flush and close the Kafka producer."""
    global _producer
    if _producer:
        _producer.flush()
        _producer.close()
        _producer = None
        logger.info("kafka_producer_closed")


def send_with_retry(
    topic: str,
    value: dict[str, Any],
    key: Optional[str] = None,
    max_retries: int = 3,
) -> bool:
    """
    Send an event to Kafka with retry logic.
    
    Args:
        topic: Target topic
        value: Event dictionary
        key: Optional partition key
        max_retries: Maximum retry attempts
    
    Returns:
        True if sent successfully, False otherwise
    """
    producer = get_producer()

    for attempt in range(max_retries):
        try:
            future = producer.send(topic, value=value, key=key)
            future.get(timeout=10)
            return True
        except KafkaError as e:
            wait = 0.5 * (2 ** attempt)
            logger.warning(
                "kafka_send_retry",
                topic=topic,
                attempt=attempt + 1,
                error=str(e),
                wait_seconds=wait,
            )
            if attempt < max_retries - 1:
                time.sleep(wait)
            else:
                return False

    return False
