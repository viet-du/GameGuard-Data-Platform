from prometheus_client import Counter, Histogram

EVENTS_RECEIVED = Counter(
    "gameguard_events_received_total",
    "Total events received by the collector",
    ["event_type", "schema_version"],
)

EVENTS_PUBLISHED = Counter(
    "gameguard_events_published_total",
    "Total events successfully published to Kafka",
    ["topic", "event_type"],
)

EVENTS_REJECTED = Counter(
    "gameguard_events_rejected_total",
    "Total events rejected due to validation failure",
    ["reason"],
)

INGESTION_LATENCY = Histogram(
    "gameguard_ingestion_latency_seconds",
    "End-to-end ingestion latency from event_time to publish",
    buckets=[0.01, 0.05, 0.1, 0.25, 0.5, 1.0, 2.5, 5.0, 10.0],
)
