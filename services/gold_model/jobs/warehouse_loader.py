"""
Gold warehouse loader.

Writes Spark DataFrames to the PostgreSQL gold warehouse using JDBC.
Uses append-only writes for auditability and reproducibility.
"""

from __future__ import annotations

import os
import sys

sys.path.insert(0, os.path.join(os.path.dirname(__file__), "..", "..", "shared"))

from pyspark.sql import DataFrame

from gameguard_common.logging import get_logger

logger = get_logger(__name__)


def load_to_postgres(df: DataFrame, table: str, settings) -> None:
    """
    Load a DataFrame to the PostgreSQL gold warehouse.

    Args:
        df: Spark DataFrame to persist.
        table: Destination table name (snake_case, e.g. ``fact_match_player``).
        settings: Application settings with ``postgres`` section.
    """
    pg = settings.postgres
    pg_url = (
        f"jdbc:postgresql://{pg.host}:{pg.port}/{pg.database}"
    )

    properties = {
        "driver": "org.postgresql.Driver",
        "user": pg.user,
        "password": pg.password,
    }

    df.write.jdbc(
        url=pg_url,
        table=table,
        mode="append",  # Append-only for auditability
        properties=properties,
    )

    logger.info("gold_loaded_to_postgres", table=table, rows=df.count())
