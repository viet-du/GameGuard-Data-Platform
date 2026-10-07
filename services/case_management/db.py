"""
Database connection utilities for case management.
"""

from __future__ import annotations

import psycopg2
from contextlib import contextmanager
from typing import Generator

from gameguard_common.config import get_settings

settings = get_settings()


@contextmanager
def get_connection() -> Generator:
    """Get a database connection as a context manager."""
    conn = psycopg2.connect(
        host=settings.postgres.host,
        port=settings.postgres.port,
        database=settings.postgres.database,
        user=settings.postgres.user,
        password=settings.postgres.password,
    )
    try:
        yield conn
        conn.commit()
    except Exception:
        conn.rollback()
        raise
    finally:
        conn.close()


def execute_query(query: str, params: tuple = ()) -> list:
    """Execute a query and return all results."""
    with get_connection() as conn:
        with conn.cursor() as cur:
            cur.execute(query, params)
            return cur.fetchall()


def execute_one(query: str, params: tuple = ()) -> any:
    """Execute a query and return the first result."""
    rows = execute_query(query, params)
    return rows[0] if rows else None
