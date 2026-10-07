"""
ClickHouse database utilities for GameGuard Data Platform.

Provides connection and query helpers for the OLAP layer.

Usage:
    from gameguard_common.clickhouse import ClickHouseClient, get_clickhouse_client

    client = get_clickhouse_client()
    result = client.query("SELECT * FROM olap_combat_events LIMIT 10")
"""

from __future__ import annotations

from typing import Any, Optional

import clickhouse_driver

from gameguard_common.config import ClickHouseSettings, get_settings
from gameguard_common.logging import get_logger

logger = get_logger(__name__)


class ClickHouseClient:
    """
    ClickHouse client for the OLAP layer.
    
    Used for real-time analytics, detection signal storage, and
    high-speed aggregation queries.
    """

    def __init__(self, settings: Optional[ClickHouseSettings] = None):
        self.settings = settings or get_settings().clickhouse
        self._client: Optional[clickhouse_driver.Client] = None

    @property
    def client(self) -> clickhouse_driver.Client:
        """Lazy-initialized ClickHouse client."""
        if self._client is None:
            self._client = clickhouse_driver.Client(
                host=self.settings.host,
                port=self.settings.port,
                database=self.settings.database,
                user=self.settings.user,
                password=self.settings.password,
                connect_timeout=10,
                send_receive_timeout=30,
            )
            logger.info(
                "clickhouse_client_connected",
                host=self.settings.host,
                database=self.settings.database,
            )
        return self._client

    def query(
        self,
        query: str,
        params: Optional[dict[str, Any]] = None,
    ) -> list[tuple]:
        """
        Execute a SELECT query and return results.
        
        Args:
            query: SQL query string
            params: Query parameters
        
        Returns:
            List of result tuples
        """
        try:
            result = self.client.execute(query, params=params or {})
            return result
        except Exception as e:
            logger.error("clickhouse_query_failed", query=query[:200], error=str(e))
            raise

    def query_dict(
        self,
        query: str,
        params: Optional[dict[str, Any]] = None,
    ) -> list[dict[str, Any]]:
        """
        Execute a query and return results as dictionaries.
        
        Args:
            query: SQL query string
            params: Query parameters
        
        Returns:
            List of result dictionaries
        """
        self.client.execute
        columns = None
        rows = self.query(query, params)
        # Get column names separately if needed
        # ClickHouse driver doesn't expose columns directly in simple query
        return [{"row": row} for row in rows]

    def execute(
        self,
        query: str,
        params: Optional[dict[str, Any]] = None,
    ) -> int:
        """
        Execute an INSERT or DDL statement.
        
        Args:
            query: SQL statement
            params: Query parameters
        
        Returns:
            Number of rows affected
        """
        try:
            result = self.client.execute(query, params=params or {})
            logger.info("clickhouse_executed", query=query[:100])
            return result if isinstance(result, int) else 0
        except Exception as e:
            logger.error("clickhouse_execute_failed", query=query[:200], error=str(e))
            raise

    def insert(
        self,
        table: str,
        columns: list[str],
        data: list[tuple],
    ) -> int:
        """
        Bulk insert data into a table.
        
        Args:
            table: Target table name
            columns: Column names
            data: List of value tuples
        
        Returns:
            Number of rows inserted
        """
        query = f"INSERT INTO {table} ({', '.join(columns)}) VALUES"
        try:
            self.client.execute(query, data)
            logger.info(
                "clickhouse_insert",
                table=table,
                rows=len(data),
            )
            return len(data)
        except Exception as e:
            logger.error("clickhouse_insert_failed", table=table, error=str(e))
            raise

    def close(self) -> None:
        """Close the ClickHouse client."""
        if self._client:
            self._client.disconnect()
            self._client = None


# ── Module-level singleton ──────────────────────────────────────────────────────

_clickhouse_client: Optional[ClickHouseClient] = None


def get_clickhouse_client() -> ClickHouseClient:
    """Get the module-level ClickHouseClient instance."""
    global _clickhouse_client
    if _clickhouse_client is None:
        _clickhouse_client = ClickHouseClient()
    return _clickhouse_client
