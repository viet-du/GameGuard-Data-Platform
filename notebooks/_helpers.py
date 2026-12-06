"""Shared helpers for GameGuard visualization notebooks.

Provides:
  - get_postgres_engine(): SQLAlchemy engine for gameguard_gold
  - get_clickhouse_client(): requests-based client for gameguard_olap
  - get_minio_s3fs(): optional s3fs for parquet access
  - load_match_players(match_id): convenience loader
  - query(sql, params=None): run parameterized SQL with SQLAlchemy 2.x

All credentials default to docker-compose service config. Override
with env vars: PG_HOST, PG_PORT, CH_HOST, etc.
"""

from __future__ import annotations

import os
import json
from typing import Optional, Any, Sequence
import pandas as pd
import requests
from sqlalchemy import create_engine, text
from sqlalchemy.engine import Engine


PG_HOST = os.getenv("PG_HOST", "localhost")
PG_PORT = int(os.getenv("PG_PORT", "5432"))
PG_DB = os.getenv("PG_DB", "gameguard_gold")
PG_USER = os.getenv("PG_USER", "gameguard")
PG_PW = os.getenv("PG_PW", "gameguard123")

CH_HOST = os.getenv("CH_HOST", "localhost")
CH_PORT = int(os.getenv("CH_PORT", "8123"))
CH_DB = os.getenv("CH_DB", "gameguard_olap")
CH_USER = os.getenv("CH_USER", "gameguard")
CH_PW = os.getenv("CH_PW", "gameguard123")

MINIO_ENDPOINT = os.getenv("MINIO_ENDPOINT", "http://localhost:9000")
MINIO_ACCESS = os.getenv("MINIO_ACCESS", "minioadmin")
MINIO_SECRET = os.getenv("MINIO_SECRET", "minioadmin")


def get_postgres_engine() -> Engine:
    url = f"postgresql+psycopg2://{PG_USER}:{PG_PW}@{PG_HOST}:{PG_PORT}/{PG_DB}"
    return create_engine(url, pool_pre_ping=True)


def query(sql: str, params: Optional[Sequence[Any]] = None) -> pd.DataFrame:
    """Run parameterized SQL and return a DataFrame.

    Works with SQLAlchemy 2.x + pandas >= 2.0 where `pd.read_sql(params=)` is
    removed. We use `conn.execute(text(sql), params)` then `DataFrame(result)`.
    """
    eng = get_postgres_engine()
    with eng.connect() as conn:
        if params is None:
            result = conn.execute(text(sql))
        else:
            result = conn.execute(text(sql), params)
        cols = list(result.keys()) if hasattr(result, "keys") else []
        rows = result.fetchall()
        return pd.DataFrame(rows, columns=cols)


def get_clickhouse_client() -> "ClickHouseClient":
    return ClickHouseClient(
        host=CH_HOST, port=CH_PORT, database=CH_DB,
        user=CH_USER, password=CH_PW,
    )


class ClickHouseClient:
    """Thin ClickHouse HTTP client (avoids native driver dependency)."""

    def __init__(self, host: str, port: int, database: str, user: str, password: str):
        self.base = f"http://{host}:{port}"
        self.database = database
        self.auth = (user, password)

    def query(self, sql: str, fmt: str = "JSON") -> pd.DataFrame:
        """Run SELECT and return DataFrame. Default fmt='JSON' returns column-named objects."""
        # Always force JSON (with column names) — more reliable than JSONEachRow for typed reads
        sql_with_fmt = sql.rstrip(";").rstrip() + " FORMAT JSON"
        resp = requests.get(
            self.base,
            params={"query": sql_with_fmt, "database": self.database},
            auth=self.auth,
            timeout=30,
        )
        resp.raise_for_status()
        text = resp.text.strip()
        if not text:
            return pd.DataFrame()
        # FORMAT JSON returns {"meta":[...], "data":[[...]], "rows":N, "statistics":{...}}
        try:
            obj = json.loads(text)
            if isinstance(obj, dict) and "data" in obj and "meta" in obj:
                cols = [m["name"] for m in obj["meta"]]
                return pd.DataFrame(obj["data"], columns=cols)
            # JSONEachRow fallback
            lines = [l for l in text.split("\n") if l]
            if lines and lines[0].startswith("{"):
                return pd.read_json("\n".join(lines), lines=True)
            # Single column
            if "data" in obj and isinstance(obj["data"], list):
                cols = [m["name"] for m in obj.get("meta", [{"name": "value"}])]
                return pd.DataFrame(obj["data"], columns=cols)
            return pd.DataFrame({"value": [text]})
        except json.JSONDecodeError:
            # Plain scalar response (e.g. "20")
            return pd.DataFrame({"value": [text]})


def load_match_players(match_id: str) -> pd.DataFrame:
    return query("""
        SELECT player_id, kills, deaths, headshots, accuracy, headshot_rate,
               damage_dealt, survival_time_sec, score, match_id, created_at
        FROM fact_match_player
        WHERE match_id = :mid
        ORDER BY kills DESC
    """, {"mid": match_id})


def load_fact_anomaly(match_id: Optional[str] = None) -> pd.DataFrame:
    if match_id:
        return query("SELECT * FROM fact_anomaly WHERE match_id = :mid "
                     "ORDER BY detected_at DESC LIMIT 1000",
                     {"mid": match_id})
    return query("SELECT * FROM fact_anomaly ORDER BY detected_at DESC LIMIT 1000")


def load_streaming_anomalies(limit: int = 100) -> pd.DataFrame:
    ch = get_clickhouse_client()
    return ch.query(f"SELECT * FROM anomaly_streaming_realtime ORDER BY scored_at DESC LIMIT {limit}")


# Plotly theme defaults — pass these to fig.update_layout(**THEME)
THEME = {
    "template": "plotly_dark",
    "paper_bgcolor": "#1E1E2E",
    "plot_bgcolor": "#1E1E2E",
    "font": {"family": "Inter, Arial, sans-serif", "size": 13},
}
COLORWAY = ["#636EFA", "#EF553B", "#00CC96", "#AB63FA", "#FFA15A",
            "#19D3F3", "#FF6692", "#B6E880", "#FF97FF", "#FECB52"]
