"""
Collector-specific configuration.

Extends the shared config with event collector-specific settings.
"""

from __future__ import annotations

import os
from pydantic import Field
from pydantic_settings import BaseSettings


class CollectorSettings(BaseSettings):
    """Event Collector service configuration."""
    model_config = {"env_prefix": "", "extra": "ignore"}

    # Server
    host: str = Field(default="0.0.0.0")
    port: int = Field(default=8000)
    workers: int = Field(default=4)

    # Kafka (overrides shared defaults via env)
    kafka_bootstrap_servers: str = Field(default="kafka:9092")
    kafka_topic_raw: str = Field(default="game.events.raw")

    # Limits
    max_payload_size: int = Field(default=1_048_576)  # 1 MB
    rate_limit: int = Field(default=10_000)  # events/sec

    # Schema validation
    max_schema_version: int = Field(default=10)
    allow_unknown_payload_fields: bool = Field(default=True)
