"""
GameGuard Data Platform — Shared Common Utilities

This package provides shared configuration, logging, Kafka, storage, database,
and data-quality utilities consumed by all services in the platform.

Architecture Principles:
    - All Kafka I/O goes through gameguard_common.kafka
    - All storage I/O goes through gameguard_common.storage
    - All database I/O goes through gameguard_common.postgres or clickhouse
    - All event parsing goes through gameguard_common.events
    - All DQ scoring goes through gameguard_common.dq
"""

__version__ = "0.1.0"
