"""
Gold warehouse loader.

Writes Spark DataFrames to the PostgreSQL gold warehouse using JDBC.
"""

from __future__ import annotations

import os
import sys

sys.path.insert(0, os.path.join(os.path.dirname(__file__), "..", "..", "shared"))

from pyspark.sql import DataFrame

from gameguard_common.logging import get_logger

logger = get_logger(__name__)


# Fact tables are fully rebuilt from Silver on every Gold run, so they are
# emptied first. They are child tables in the FK graph, which means a
# TRUNCATE on them is never blocked by an incoming foreign key.
GOLD_FACT_TABLES = [
    "fact_player_rolling",
    "fact_player_daily",
    "fact_match_player",
]

# Dimension tables are *not* emptied. ``dim_player`` is referenced by
# ``fact_case`` (the review workflow) and by ``fact_alert``, so deleting
# its rows would either be rejected by the FK or silently cascade away the
# reviewer labels the feedback loop depends on. Instead the dimension rows
# are upserted, which keeps the dimension cumulative while refreshing the
# attribute values.
GOLD_DIM_TABLES = {
    "dim_player": ["player_id"],
    "dim_match": ["match_id"],
    "dim_server": ["server_id"],
    "dim_game_version": ["game_version"],
}


def _connect(settings):
    import psycopg2

    pg = settings.postgres
    return psycopg2.connect(
        host=pg.host,
        port=pg.port,
        dbname=pg.database,
        user=pg.user,
        password=pg.password,
    )


def truncate_gold_tables(settings) -> None:
    """
    Clear the Gold fact tables before they are rebuilt.

    The fact tables are a full rebuild of the Silver data, so they must be
    emptied first — otherwise a second run fails with duplicate-key
    violations on their primary keys.

    Only the fact tables are truncated. They are child tables in the FK
    graph (``fact_match_player`` → ``dim_match`` / ``dim_player``), so a
    TRUNCATE on them is not blocked by the incoming foreign keys, and the
    dimension rows — which the review tables point at — stay intact.
    """
    conn = None
    try:
        conn = _connect(settings)
        with conn.cursor() as cur:
            cur.execute("TRUNCATE TABLE " + ", ".join(GOLD_FACT_TABLES) + " CASCADE")
        conn.commit()
        logger.info("gold_fact_tables_truncated", tables=GOLD_FACT_TABLES)
    except Exception as e:
        logger.warning("gold_truncate_failed", tables=GOLD_FACT_TABLES, error=str(e))
        try:
            if conn:
                conn.rollback()
        except Exception:
            pass
    finally:
        try:
            if conn:
                conn.close()
        except Exception:
            pass


def _upsert(df: DataFrame, table: str, primary_keys: list[str], settings) -> None:
    """
    Insert a DataFrame into a dimension table, updating existing rows.

    Spark's JDBC writer can only append, which would violate the primary
    key on the second run. The rows are therefore staged in a temporary
    table and merged into the target with a single ``ON CONFLICT`` clause.

    Args:
        df: Spark DataFrame to persist.
        table: Destination dimension table name.
        primary_keys: Columns forming the natural key of the dimension.
        settings: Application settings with ``postgres`` section.
    """
    staging = f"stg_{table}"
    columns = list(df.columns)
    pg = settings.postgres

    conn = None
    try:
        conn = _connect(settings)
        with conn.cursor() as cur:
            cur.execute(f"DROP TABLE IF EXISTS {staging}")
        conn.commit()
    finally:
        try:
            if conn:
                conn.close()
        except Exception:
            pass

    _write_jdbc(df, staging, settings)

    quoted = ", ".join(f'"{c}"' for c in columns)
    conflict = ", ".join(f'"{c}"' for c in primary_keys)
    updates = ", ".join(
        f'"{c}" = EXCLUDED."{c}"' for c in columns if c not in primary_keys
    )
    sql = (
        f'INSERT INTO {table} ({quoted}) '
        f"SELECT {quoted} FROM {staging} "
        f"ON CONFLICT ({conflict}) DO "
        + (f"UPDATE SET {updates}" if updates else "NOTHING")
    )

    conn = None
    try:
        conn = _connect(settings)
        with conn.cursor() as cur:
            # The staging table is created by the JDBC writer, which infers
            # every column as text. The target columns have richer types
            # (jsonb, boolean, numeric), so the values are cast explicitly.
            _cast_columns(cur, table, staging, columns)
            cur.execute(sql)
            affected = cur.rowcount
        conn.commit()
        logger.info(
            "gold_dim_upserted",
            table=table,
            rows=affected,
            primary_keys=primary_keys,
        )
    finally:
        try:
            if conn:
                conn.close()
        except Exception:
            pass


def _cast_columns(cur, table: str, staging: str, columns: list[str]) -> None:
    """
    Cast the staging columns to the types of the target table.

    The JDBC writer creates the staging table with ``text`` columns, but
    the dimension tables use ``jsonb``, ``boolean``, ``numeric`` and
    ``timestamp``. PostgreSQL will not implicitly cast text to those, so
    the staging columns are converted column by column.
    """
    cur.execute(
        """
        SELECT a.attname, format_type(a.atttypid, a.atttypmod)
        FROM pg_attribute a
        WHERE a.attrelid = %s::regclass
          AND a.attnum > 0
          AND NOT a.attisdropped
        """,
        (table,),
    )
    target_types = {row[0]: row[1] for row in cur.fetchall()}

    for col in columns:
        target_type = target_types.get(col)
        if not target_type or target_type == "text":
            continue
        if target_type == "jsonb":
            expression = f'"{col}"::jsonb'
        elif target_type == "boolean":
            expression = f'"{col}"::boolean'
        elif target_type.startswith("numeric"):
            expression = f'"{col}"::numeric'
        elif target_type.startswith("timestamp"):
            expression = f'"{col}"::timestamp'
        else:
            continue
        cur.execute(
            f'ALTER TABLE {staging} ALTER COLUMN "{col}" TYPE {target_type} '
            f"USING {expression}"
        )


def _write_jdbc(df: DataFrame, table: str, settings) -> None:
    """Write a DataFrame to PostgreSQL over JDBC in append mode."""
    pg = settings.postgres
    pg_url = f"jdbc:postgresql://{pg.host}:{pg.port}/{pg.database}"

    properties = {
        "driver": "org.postgresql.Driver",
        "user": pg.user,
        "password": pg.password,
        "stringtype": "unspecified",  # Let JDBC infer types from schema
    }

    df.write.jdbc(
        url=pg_url,
        table=table,
        mode="append",
        properties=properties,
    )


def load_to_postgres(
    df: DataFrame,
    table: str,
    settings,
    primary_keys: list[str] | None = None,
) -> None:
    """
    Load a DataFrame to the PostgreSQL gold warehouse.

    Args:
        df: Spark DataFrame to persist.
        table: Destination table name (snake_case, e.g. ``fact_match_player``).
        settings: Application settings with ``postgres`` section.
        primary_keys: When given, the table is upserted on these columns
            instead of appended. Used for the dimension tables so that a
            re-run updates the existing rows rather than failing on the
            primary key.
    """
    if primary_keys:
        _upsert(df, table, primary_keys, settings)
    else:
        _write_jdbc(df, table, settings)

    logger.info("gold_loaded_to_postgres", table=table, rows=df.count())
