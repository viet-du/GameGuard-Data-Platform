"""
Kafka producer and consumer utilities for GameGuard Data Platform.

All Kafka I/O across the platform MUST go through this module.
Provides reliable, configurable producer/consumer with retry logic.

Usage:
    from gameguard_common.kafka import KafkaClient, get_producer, get_consumer

    producer = get_producer()
    producer.send(topic="game.events.raw", value=event_bytes, key=player_id)
"""

from __future__ import annotations

import json
import time
from typing import Any, Callable, Iterator, Optional

from kafka import KafkaProducer as _KafkaProducer
from kafka import KafkaConsumer as _KafkaConsumer
from kafka.admin import KafkaAdminClient, NewTopic
from kafka.errors import KafkaError, TopicAlreadyExistsError

from gameguard_common.config import KafkaSettings, get_settings
from gameguard_common.logging import get_logger

logger = get_logger(__name__)

_producer_instance: Optional[_KafkaProducer] = None


class KafkaClient:
    """
    Kafka client wrapper providing producer and consumer factories.
    
    All configuration is pulled from environment / KafkaSettings.
    """

    def __init__(self, settings: Optional[KafkaSettings] = None):
        self.settings = settings or get_settings().kafka
        self._producer: Optional[_KafkaProducer] = None

    # ── Producer ───────────────────────────────────────────────────────────────

    def get_producer(
        self,
        max_retries: int = 5,
        retry_backoff_ms: int = 1000,
    ) -> _KafkaProducer:
        """
        Get or create a Kafka producer with retry logic.
        
        Args:
            max_retries: Maximum connection retry attempts
            retry_backoff_ms: Exponential backoff base in ms
        
        Returns:
            A configured KafkaProducer instance
        """
        if self._producer is not None:
            return self._producer

        for attempt in range(max_retries):
            try:
                self._producer = _KafkaProducer(
                    bootstrap_servers=self.settings.bootstrap_servers,
                    security_protocol=self.settings.security_protocol,
                    acks="all",  # Wait for all replicas
                    retries=3,
                    retry_backoff_ms=retry_backoff_ms,
                    max_in_flight_requests_per_connection=1,  # Ensure ordering
                    compression_type="gzip",
                    value_serializer=lambda v: json.dumps(v).encode("utf-8"),
                    key_serializer=lambda k: k.encode("utf-8") if k else None,
                    linger_ms=10,  # Batch for throughput
                    batch_size=16384,
                    # Synthetic telemetry can carry large payloads (e.g. a
                    # match summary with thousands of events). The Kafka
                    # broker default max.message.bytes is 1 MB, which the
                    # client must not exceed either.
                    max_request_size=self.settings.max_request_size,
                )
                logger.info(
                    "kafka_producer_connected",
                    bootstrap_servers=self.settings.bootstrap_servers,
                )
                return self._producer
            except KafkaError as e:
                wait_ms = retry_backoff_ms * (2 ** attempt)
                logger.warning(
                    "kafka_producer_connect_retry",
                    attempt=attempt + 1,
                    max_retries=max_retries,
                    error=str(e),
                    wait_ms=wait_ms,
                )
                if attempt < max_retries - 1:
                    time.sleep(wait_ms / 1000)
                else:
                    raise

        raise RuntimeError("Failed to create Kafka producer after all retries")

    def send_event(
        self,
        topic: str,
        event: dict[str, Any],
        key: Optional[str] = None,
        partition: Optional[int] = None,
    ) -> None:
        """
        Send a single event to a Kafka topic.
        
        Args:
            topic: Target Kafka topic
            event: Event dictionary (will be JSON-serialized)
            key: Optional partition key (player_id or match_id recommended)
            partition: Optional explicit partition
        """
        producer = self.get_producer()
        future = producer.send(
            topic=topic,
            value=event,
            key=key,
            partition=partition,
        )
        # Block until sent (with timeout) to catch errors early
        record_metadata = future.get(timeout=10)
        logger.debug(
            "kafka_event_sent",
            topic=topic,
            partition=record_metadata.partition,
            offset=record_metadata.offset,
            key=key,
        )

    def send_batch(
        self,
        topic: str,
        events: list[dict[str, Any]],
        keys: Optional[list[Optional[str]]] = None,
        timeout: float = 30.0,
    ) -> int:
        """
        Gửi nhiều event tới một topic, chờ ack một lần cuối thay vì từng event.

        `send_event` chặn (`future.get`) sau mỗi event — với batch lớn, thời gian
        chờ nhân lên tuyến tính và trở thành bottleneck của API ingestion.
        Hàm này enqueue tất cả event trước, rồi flush một lần để tận dụng
        `linger_ms` + `batch_size` của producer.

        Args:
            topic: Target topic
            events: Danh sách event (sẽ được JSON-serialize)
            keys: Danh sách partition key, song độ dài với `events` (tuỳ chọn)
            timeout: Thời gian chờ tối đa cho flush

        Returns:
            Số event đã gửi thành công. Event lỗi không làm fail cả batch.
        """
        if not events:
            return 0

        producer = self.get_producer()
        futures = []
        for idx, event in enumerate(events):
            key = keys[idx] if keys is not None and idx < len(keys) else None
            try:
                futures.append(producer.send(topic=topic, value=event, key=key))
            except Exception:
                logger.warning("kafka_batch_send_enqueue_failed", topic=topic, index=idx)

        if not futures:
            return 0

        producer.flush(timeout=timeout)

        sent = 0
        for future in futures:
            try:
                future.get(timeout=0)
                sent += 1
            except Exception:
                # Event lỗi cục bộ — bỏ qua, batch vẫn thành công một phần
                continue
        return sent

    def send_batch_multi_topic(
        self,
        items: list[tuple[str, dict[str, Any], Optional[str]]],
        timeout: float = 30.0,
    ) -> int:
        """
        Gửi nhiều event, mỗi event có topic riêng, chờ ack một lần cuối.

        Args:
            items: Danh sách (topic, event, key)
            timeout: Thời gian chờ tối đa cho flush

        Returns:
            Số event đã gửi thành công.
        """
        if not items:
            return 0

        producer = self.get_producer()
        futures = []
        for topic, event, key in items:
            try:
                futures.append(producer.send(topic=topic, value=event, key=key))
            except Exception:
                logger.warning("kafka_batch_send_enqueue_failed", topic=topic)

        if not futures:
            return 0

        producer.flush(timeout=timeout)

        sent = 0
        for future in futures:
            try:
                future.get(timeout=0)
                sent += 1
            except Exception:
                continue
        return sent

    # ── Consumer ──────────────────────────────────────────────────────────────

    def get_consumer(
        self,
        topics: list[str],
        group_id: Optional[str] = None,
        auto_offset_reset: str = "earliest",
        enable_auto_commit: bool = False,
        max_poll_records: int = 500,
    ) -> _KafkaConsumer:
        """
        Create a Kafka consumer for the given topics.
        
        Args:
            topics: List of topic names to subscribe to
            group_id: Consumer group ID (defaults to settings.consumer_group)
            auto_offset_reset: Where to start if no offset (earliest/latest)
            enable_auto_commit: Manual commit preferred for exactly-once semantics
            max_poll_records: Maximum records per poll
        
        Returns:
            A configured KafkaConsumer instance
        """
        return _KafkaConsumer(
            *topics,
            bootstrap_servers=self.settings.bootstrap_servers,
            security_protocol=self.settings.security_protocol,
            group_id=group_id or self.settings.consumer_group,
            auto_offset_reset=auto_offset_reset,
            enable_auto_commit=enable_auto_commit,
            max_poll_records=max_poll_records,
            value_deserializer=lambda m: json.loads(m.decode("utf-8")),
            consumer_timeout_ms=1000,  # Return after 1s if no records
        )

    def consume_events(
        self,
        topics: list[str],
        group_id: Optional[str] = None,
        processor: Optional[Callable[[dict[str, Any]], None]] = None,
    ) -> Iterator[dict[str, Any]]:
        """
        Consume events from Kafka topics as an iterator.
        
        Args:
            topics: Topics to subscribe to
            group_id: Consumer group ID
            processor: Optional callback called for each event
        
        Yields:
            Event dictionaries
        """
        consumer = self.get_consumer(topics, group_id=group_id)
        try:
            for message in consumer:
                event = message.value
                if processor:
                    processor(event)
                yield event
        finally:
            consumer.close()

    # ── Topic Management ──────────────────────────────────────────────────────

    def create_topic(
        self,
        name: str,
        num_partitions: int = 12,
        replication_factor: int = 1,
    ) -> None:
        """
        Create a Kafka topic if it does not exist.
        
        Args:
            name: Topic name
            num_partitions: Number of partitions
            replication_factor: Replication factor
        """
        try:
            admin = KafkaAdminClient(
                bootstrap_servers=self.settings.bootstrap_servers,
                security_protocol=self.settings.security_protocol,
            )
            topic = NewTopic(
                name=name,
                num_partitions=num_partitions,
                replication_factor=replication_factor,
            )
            admin.create_topics([topic], validate_only=False)
            logger.info("kafka_topic_created", topic=name)
        except TopicAlreadyExistsError:
            logger.debug("kafka_topic_already_exists", topic=name)
        except KafkaError as e:
            logger.error("kafka_topic_create_failed", topic=name, error=str(e))
            raise

    def close(self) -> None:
        """Close the producer connection."""
        if self._producer:
            self._producer.flush()
            self._producer.close()
            self._producer = None


# ── Module-level singletons ─────────────────────────────────────────────────────

def get_kafka_client() -> KafkaClient:
    """Get the module-level KafkaClient instance."""
    return KafkaClient()


def get_producer() -> _KafkaProducer:
    """Get the module-level Kafka producer (singleton)."""
    return get_kafka_client().get_producer()


def get_consumer(
    topics: list[str],
    group_id: Optional[str] = None,
) -> _KafkaConsumer:
    """Get a Kafka consumer for the given topics."""
    return get_kafka_client().get_consumer(topics, group_id=group_id)


def send_event(
    topic: str,
    event: dict[str, Any],
    key: Optional[str] = None,
) -> None:
    """Convenience function for sending a single event."""
    get_kafka_client().send_event(topic, event, key=key)
