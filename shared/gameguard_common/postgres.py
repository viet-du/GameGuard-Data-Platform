"""
PostgreSQL database utilities for GameGuard Data Platform.

Provides connection pooling, cursor management, and helper methods for
the Gold warehouse.

Usage:
    from gameguard_common.postgres import PostgresClient, get_postgres_client

    client = get_postgres_client()
    result = client.execute("SELECT * FROM dim_player LIMIT 10")
    client.execute_batch("INSERT INTO fact_case VALUES (%s, %s)", records)
"""

from __future__ import annotations

from contextlib import contextmanager
from typing import Any, Generator, Iterator, Optional

import psycopg2
import psycopg2.pool
from psycopg2 import sql
from psycopg2.extras import RealDictCursor, execute_batch

from gameguard_common.config import PostgresSettings, get_settings
from gameguard_common.logging import get_logger

logger = get_logger(__name__)


class PostgresClient:
    """
    PostgreSQL client with connection pooling for the Gold warehouse.
    
    All database connections use the settings from gameguard_common.config.
    Supports both singleton pool and per-call connections.
    """

    def __init__(
        self,
        settings: Optional[PostgresSettings] = None,
        pool_size: Optional[int] = None,
        max_overflow: Optional[int] = None,
    ):
        self.settings = settings or get_settings().postgres
        self._pool: Optional[psycopg2.pool.ThreadedConnectionPool] = None

        self._pool_size = pool_size or self.settings.pool_size
        self._max_overflow = max_overflow or self.settings.max_overflow

    def _ensure_pool(self) -> psycopg2.pool.ThreadedConnectionPool:
        """Lazily create the connection pool."""
        if self._pool is None:
            self._pool = psycopg2.pool.ThreadedConnectionPool(
                minconn=1,
                maxconn=self._pool_size + self._max_overflow,
                host=self.settings.host,
                port=self.settings.port,
                database=self.settings.database,
                user=self.settings.user,
                password=self.settings.password,
                application_name="gameguard",
            )
            logger.info(
                "postgres_pool_created",
                host=self.settings.host,
                database=self.settings.database,
                pool_size=self._pool_size,
            )
        return self._pool

    @contextmanager
    def connection(self) -> Generator:
        """
        Get a connection from the pool as a context manager.
        
        Yields:
            A psycopg2 connection that is automatically returned to the pool.
        """
        pool = self._ensure_pool()
        conn = pool.getconn()
        try:
            yield conn
            conn.commit()
        except Exception:
            conn.rollback()
            raise
        finally:
            pool.putconn(conn)

    @contextmanager
    def cursor(
        self,
        connection=None,
        dict_cursor: bool = False,
    ) -> Generator:
        """
        Get a cursor as a context manager.
        
        Args:
            connection: Optional existing connection (creates one if not provided)
            dict_cursor: Use RealDictCursor for column-name access
        
        Yields:
            A psycopg2 cursor
        """
        external_conn = connection is not None
        if connection is None:
            with self.connection() as conn:
                yield from self._cursor_context(conn, dict_cursor)
        else:
            yield from self._cursor_context(connection, dict_cursor)

    def _cursor_context(
        self,
        conn,
        dict_cursor: bool,
    ) -> Generator:
        cursor_factory = RealDictCursor if dict_cursor else None
        cursor = conn.cursor(cursor_factory=cursor_factory)
        try:
            yield cursor
        finally:
            cursor.close()

    # ── Query Helpers ─────────────────────────────────────────────────────────

    def execute(
        self,
        query: str,
        params: Optional[tuple] = None,
        dict_cursor: bool = False,
    ) -> list[dict[str, Any]] | list[tuple]:
        """
        Execute a query and return all results.
        
        Args:
            query: SQL query string
            params: Query parameters (for parameterized queries)
            dict_cursor: Return results as list of dicts
        
        Returns:
            List of rows
        """
        with self.connection() as conn:
            with self.cursor(conn, dict_cursor=dict_cursor) as cur:
                cur.execute(query, params)
                if cur.description is None:
                    return []
                rows = cur.fetchall()
                if dict_cursor:
                    return [dict(row) for row in rows]
                return [tuple(row) for row in rows]

    def execute_one(
        self,
        query: str,
        params: Optional[tuple] = None,
        dict_cursor: bool = False,
    ) -> Optional[dict[str, Any] | tuple]:
        """Execute a query and return the first result."""
        rows = self.execute(query, params, dict_cursor=dict_cursor)
        return rows[0] if rows else None

    def execute_batch(
        self,
        query: str,
        records: list[tuple],
        page_size: int = 1000,
    ) -> int:
        """
        Execute a batch INSERT/UPDATE statement.
        
        Uses execute_batch for efficiency.
        
        Args:
            query: SQL statement with %s placeholders
            records: List of parameter tuples
            page_size: Records per batch
        
        Returns:
            Number of records processed
        """
        if not records:
            return 0

        with self.connection() as conn:
            with self.cursor(conn) as cur:
                execute_batch(cur, query, records, page_size=page_size)
                logger.info(
                    "postgres_batch_executed",
                    query=query[:100],
                    record_count=len(records),
                )
                return len(records)

    def upsert(
        self,
        table: str,
        records: list[dict[str, Any]],
        conflict_target: str,
        update_columns: Optional[list[str]] = None,
    ) -> int:
        """
        Upsert records into a table using ON CONFLICT.
        
        Args:
            table: Table name
            records: List of dicts with column names as keys
            conflict_target: Column(s) to check for conflicts
            update_columns: Columns to update on conflict (None = all non-PK)
        
        Returns:
            Number of records upserted
        """
        if not records:
            return 0

        columns = list(records[0].keys())
        col_placeholders = ", ".join(["%s"] * len(columns))
        col_names = ", ".join(columns)

        if update_columns is None:
            update_cols = [c for c in columns if c != conflict_target]
        else:
            update_cols = update_columns

        update_clause = ", ".join([f"{c}=EXCLUDED.{c}" for c in update_cols])

        query = f"""
            INSERT INTO {table} ({col_names})
            VALUES ({col_placeholders})
            ON CONFLICT ({conflict_target})
            DO UPDATE SET {update_clause}
        """

        values = [[r.get(c) for c in columns] for r in records]
        return self.execute_batch(query, [tuple(v) for v in values])

    def table_exists(self, table: str, schema: str = "public") -> bool:
        """Check if a table exists."""
        query = """
            SELECT EXISTS (
                SELECT FROM information_schema.tables
                WHERE table_schema = %s
                AND table_name = %s
            )
        """
        result = self.execute_one(query, (schema, table), dict_cursor=True)
        return bool(result and result.get("exists", False))

    def close(self) -> None:
        """Close all connections in the pool."""
        if self._pool:
            self._pool.closeall()
            self._pool = None
            logger.info("postgres_pool_closed")


# ── Module-level singleton ──────────────────────────────────────────────────────

_postgres_client: Optional[PostgresClient] = None


def get_postgres_client() -> PostgresClient:
    """Get the module-level PostgresClient instance."""
    global _postgres_client
    if _postgres_client is None:
        _postgres_client = PostgresClient()
    return _postgres_client
