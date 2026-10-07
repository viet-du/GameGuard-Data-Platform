"""
Structured logging for GameGuard Data Platform.

Provides a consistent, structured logging interface using structlog.
All logs are JSON-formatted for easy parsing by log aggregators.

Usage:
    from gameguard_common.logging import get_logger
    logger = get_logger(__name__)
    logger.info("event_received", event_id="evt_001", player_id="P001")
"""

from __future__ import annotations

import logging
import os
import sys
from typing import Any

import structlog
from structlog.types import Processor


def get_logger(name: str) -> structlog.BoundLogger:
    """
    Get a structured logger for the given module name.
    
    Args:
        name: The module name, typically __name__
    
    Returns:
        A configured structlog BoundLogger
    """
    return structlog.get_logger(name)


def configure_logging(level: str | None = None) -> None:
    """
    Configure structlog for the entire application.
    
    Sets up JSON output, proper timestamps, and standard field names.
    Should be called once at application startup.
    
    Args:
        level: Log level (DEBUG, INFO, WARNING, ERROR). Defaults to LOG_LEVEL env var.
    """
    log_level = level or os.getenv("LOG_LEVEL", "INFO").upper()

    # Determine processors
    shared_processors: list[Processor] = [
        structlog.contextvars.merge_contextvars,
        structlog.stdlib.add_log_level,
        structlog.stdlib.add_logger_name,
        structlog.stdlib.PositionalArgumentsFormatter(),
        structlog.processors.TimeStamper(fmt="iso"),
        structlog.processors.StackInfoRenderer(),
        structlog.processors.UnicodeDecoder(),
    ]

    if log_level == "DEBUG":
        # Pretty console output for development
        renderer = structlog.dev.ConsoleRenderer(
            colors=True,
            exception_formatter=structlog.dev.plain_traceback,
        )
    else:
        # JSON output for production
        renderer = structlog.processors.JSONRenderer()

    structlog.configure(
        processors=shared_processors + [
            structlog.stdlib.ProcessorFormatter.wrap_for_formatter,
        ],
        logger_factory=structlog.stdlib.LoggerFactory(),
        cache_logger_on_first_use=True,
    )

    # Configure standard library logging
    formatter = structlog.stdlib.ProcessorFormatter(
        foreign_pre_chain=shared_processors,
        processors=[
            structlog.stdlib.ProcessorFormatter.remove_processors_meta,
            renderer,
        ],
    )

    handler = logging.StreamHandler(sys.stdout)
    handler.setFormatter(formatter)

    root_logger = logging.getLogger()
    root_logger.setLevel(getattr(logging, log_level, logging.INFO))
    root_logger.handlers.clear()
    root_logger.addHandler(handler)

    # Silence noisy third-party loggers
    for noisy_logger in ["kafka", "urllib3", "botocore", "s3transfer"]:
        logging.getLogger(noisy_logger).setLevel(logging.WARNING)
