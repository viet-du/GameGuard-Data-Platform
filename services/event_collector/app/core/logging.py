"""
Logging configuration for the Event Collector service.
"""

from __future__ import annotations

import logging
import sys

from gameguard_common.logging import configure_logging as _configure

def configure_logging(level: str | None = None) -> None:
    """Configure structured logging for the collector."""
    _configure(level or "INFO")
