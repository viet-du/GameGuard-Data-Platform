"""
Configuration management for GameGuard Data Platform.

Loads environment variables with pydantic-settings, providing type-safe
access to all configuration values across all services.

Environment variable precedence:
    1. Actual environment variables (OS-level)
    2. .env file (if loaded via dotenv)
    3. Default values defined in Field() defaults
"""

from __future__ import annotations

import os
from functools import lru_cache
from typing import Optional

from pydantic import Field, field_validator
from pydantic_settings import BaseSettings, SettingsConfigDict


class KafkaSettings(BaseSettings):
    """Kafka connection and topic configuration."""
    bootstrap_servers: str = Field(default="kafka:9092", description="Kafka broker address")
    security_protocol: str = Field(default="PLAINTEXT")
    topic_events_raw: str = Field(default="game.events.raw")
    topic_events_combat: str = Field(default="game.events.combat")
    topic_events_session: str = Field(default="game.events.session")
    topic_events_system: str = Field(default="game.events.system")
    topic_events_report: str = Field(default="game.events.report")
    topic_alerts: str = Field(default="game.alerts")
    consumer_group: str = Field(default="ggConsumerGroup")
    auto_offset_reset: str = Field(default="earliest")
    schema_registry_url: str = Field(default="http://schema-registry:8081")
    # The broker default max.message.bytes is 1 MB; synthetic telemetry can
    # exceed that, so the client limit is raised to match the broker.
    max_request_size: int = Field(default=10 * 1024 * 1024, ge=1024)


class StorageSettings(BaseSettings):
    """S3-compatible object storage (MinIO / R2) configuration."""
    endpoint: str = Field(default="minio:9000")
    console_endpoint: str = Field(default="minio:9001")
    access_key: str = Field(default="minioadmin")
    secret_key: str = Field(default="minioadmin")
    secure: bool = Field(default=False)
    bucket_bronze: str = Field(default="gameguard-bronze")
    bucket_silver: str = Field(default="gameguard-silver")
    bucket_gold: str = Field(default="gameguard-gold")
    region: str = Field(default="us-east-1")
    endpoint_url: Optional[str] = Field(default=None)

    @field_validator("endpoint_url", mode="before")
    @classmethod
    def build_endpoint_url(cls, v: Optional[str], info) -> Optional[str]:
        if v:
            return v
        endpoint = info.data.get("endpoint", "localhost:9000")
        protocol = "https" if info.data.get("secure", False) else "http"
        return f"{protocol}://{endpoint}"


class PostgresSettings(BaseSettings):
    """PostgreSQL (Gold warehouse) configuration."""
    host: str = Field(default="postgres")
    port: int = Field(default=5432)
    database: str = Field(default="gameguard_gold")
    user: str = Field(default="gameguard")
    password: str = Field(default="gameguard123")
    pool_size: int = Field(default=10)
    max_overflow: int = Field(default=20)

    @property
    def url(self) -> str:
        return f"postgresql://{self.user}:{self.password}@{self.host}:{self.port}/{self.database}"

    @property
    def async_url(self) -> str:
        return f"postgresql+psycopg2://{self.user}:{self.password}@{self.host}:{self.port}/{self.database}"


class ClickHouseSettings(BaseSettings):
    """ClickHouse (OLAP) configuration."""
    host: str = Field(default="clickhouse")
    port: int = Field(default=8123)
    database: str = Field(default="gameguard_olap")
    user: str = Field(default="gameguard")
    password: str = Field(default="gameguard123")
    pool_size: int = Field(default=5)

    @property
    def url(self) -> str:
        return f"http://{self.host}:{self.port}"


class SparkSettings(BaseSettings):
    """Spark configuration."""
    master: str = Field(default="spark://localhost:7077")
    app_name: str = Field(default="gameguard-pipeline")
    executor_memory: str = Field(default="1g")
    executor_cores: int = Field(default=2)
    dynamic_allocation: bool = Field(default=True)
    shuffle_partitions: int = Field(default=200)


class DataQualitySettings(BaseSettings):
    """Data quality weights and thresholds."""
    weight_completeness: float = Field(default=0.20)
    weight_uniqueness: float = Field(default=0.15)
    weight_validity: float = Field(default=0.25)
    weight_consistency: float = Field(default=0.15)
    weight_freshness: float = Field(default=0.10)
    weight_referential_integrity: float = Field(default=0.15)

    completeness_threshold: float = Field(default=0.95)
    uniqueness_threshold: float = Field(default=0.99)
    validity_threshold: float = Field(default=0.99)
    consistency_threshold: float = Field(default=0.95)
    freshness_threshold: float = Field(default=0.90)
    referential_integrity_threshold: float = Field(default=0.98)


class RiskScoreSettings(BaseSettings):
    """Risk score component weights."""
    weight_statistical_anomaly: float = Field(default=0.25)
    weight_rule_anomaly: float = Field(default=0.20)
    weight_behavioral_consistency: float = Field(default=0.20)
    weight_persistence: float = Field(default=0.20)
    weight_contextual_evidence: float = Field(default=0.15)
    weight_ml_anomaly: float = Field(default=0.15)

    score_threshold: float = Field(default=0.75)
    high_risk_threshold: float = Field(default=0.85)
    review_queue_threshold: float = Field(default=0.60)


class MLDetectionSettings(BaseSettings):
    """Machine-learning anomaly detection settings (Isolation Forest)."""
    model_name: str = Field(default="isolation_forest")
    contamination: float = Field(default=0.05, ge=0.001, le=0.5)
    n_estimators: int = Field(default=100, ge=10)
    random_state: int = Field(default=42)
    min_training_samples: int = Field(default=20, ge=1)
    retrain_interval_hours: int = Field(default=24, ge=1)
    enable_ml_signal: bool = Field(default=True)
    weight_ml_anomaly: float = Field(default=0.15, ge=0.0, le=1.0)


class AlertSettings(BaseSettings):
    """Alert emission settings (auto case creation + notification channels)."""
    enabled: bool = Field(default=True)
    alert_topic: str = Field(default="game.alerts")
    alert_min_risk_level: str = Field(default="REVIEW")
    auto_create_case: bool = Field(default=True)
    case_api_url: str = Field(default="http://case-management:8001")
    case_api_timeout_sec: int = Field(default=10)
    kafka_enabled: bool = Field(default=True)


class AppSettings(BaseSettings):
    """Top-level application settings composing all subsystems."""
    model_config = SettingsConfigDict(
        env_file=".env",
        env_file_encoding="utf-8",
        case_sensitive=False,
        extra="ignore",
        env_nested_delimiter="__",
    )

    environment: str = Field(default="development")
    log_level: str = Field(default="INFO")

    kafka: KafkaSettings = Field(default_factory=KafkaSettings)
    storage: StorageSettings = Field(default_factory=StorageSettings)
    postgres: PostgresSettings = Field(default_factory=PostgresSettings)
    clickhouse: ClickHouseSettings = Field(default_factory=ClickHouseSettings)
    spark: SparkSettings = Field(default_factory=SparkSettings)
    dq: DataQualitySettings = Field(default_factory=DataQualitySettings)
    risk: RiskScoreSettings = Field(default_factory=RiskScoreSettings)
    ml: MLDetectionSettings = Field(default_factory=MLDetectionSettings)
    alert: AlertSettings = Field(default_factory=AlertSettings)

    detector_version: str = Field(default="v1.0.0")
    feature_version: str = Field(default="v1.0.0")


@lru_cache(maxsize=1)
def get_settings() -> AppSettings:
    """
    Get the singleton application settings.
    
    Loads from environment variables and .env file.
    Cached so repeated calls don't re-parse.
    """
    return AppSettings()
