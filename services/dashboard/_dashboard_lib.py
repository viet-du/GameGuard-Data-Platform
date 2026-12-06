"""
Shared library for GameGuard Streamlit dashboard.

Cached data loaders (using @st.cache_data):
  - get_pg_engine(): SQLAlchemy engine for gameguard_gold
  - query(sql, params=None): run parameterized SQL → DataFrame
  - get_ch_client(): ClickHouse HTTP client
  - load_fact_anomaly(match_id=None): all anomalies
  - load_fact_match_player(match_id=None): all match player stats
  - load_streaming_anomalies(limit): real-time stream from ClickHouse
  - get_container_health(): docker ps output → DataFrame
  - get_kafka_offsets(): topic → message count
  - get_minio_sizes(): bucket → size in KiB

All credentials default to docker-compose service config.
"""

from __future__ import annotations

import os
import json
import subprocess
from typing import Optional, Any, Sequence

import pandas as pd
import requests
import streamlit as st
from sqlalchemy import create_engine, text
from sqlalchemy.engine import Engine


# ── Config ─────────────────────────────────────────────────────────────
PG_HOST = os.getenv("PG_HOST", "postgres")
PG_PORT = int(os.getenv("PG_PORT", "5432"))
PG_DB = os.getenv("PG_DB", "gameguard_gold")
PG_USER = os.getenv("PG_USER", "gameguard")
PG_PW = os.getenv("PG_PW", "gameguard123")

CH_HOST = os.getenv("CH_HOST", "clickhouse")
CH_PORT = int(os.getenv("CH_PORT", "8123"))
CH_DB = os.getenv("CH_DB", "gameguard_olap")
CH_USER = os.getenv("CH_USER", "gameguard")
CH_PW = os.getenv("CH_PW", "gameguard123")


# ── Postgres ───────────────────────────────────────────────────────────
@st.cache_resource
def get_pg_engine() -> Engine:
    url = f"postgresql+psycopg2://{PG_USER}:{PG_PW}@{PG_HOST}:{PG_PORT}/{PG_DB}"
    return create_engine(url, pool_pre_ping=True)


@st.cache_data(ttl=30)
def query(sql: str, params: Optional[Sequence[Any]] = None) -> pd.DataFrame:
    eng = get_pg_engine()
    with eng.connect() as conn:
        if params is None:
            result = conn.execute(text(sql))
        else:
            result = conn.execute(text(sql), params)
        cols = list(result.keys()) if hasattr(result, "keys") else []
        rows = result.fetchall()
        return pd.DataFrame(rows, columns=cols)


# ── ClickHouse ─────────────────────────────────────────────────────────
@st.cache_resource
def get_ch_client():
    return _CHClient(CH_HOST, CH_PORT, CH_DB, CH_USER, CH_PW)


class _CHClient:
    def __init__(self, host, port, database, user, password):
        self.base = f"http://{host}:{port}"
        self.database = database
        self.auth = (user, password)

    def query(self, sql: str) -> pd.DataFrame:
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
        try:
            obj = json.loads(text)
            if isinstance(obj, dict) and "data" in obj and "meta" in obj:
                cols = [m["name"] for m in obj["meta"]]
                return pd.DataFrame(obj["data"], columns=cols)
        except json.JSONDecodeError:
            pass
        return pd.DataFrame({"value": [text]})


@st.cache_data(ttl=30)
def load_fact_anomaly(match_id: Optional[str] = None) -> pd.DataFrame:
    if match_id:
        return query("SELECT * FROM fact_anomaly WHERE match_id = :mid "
                     "ORDER BY detected_at DESC LIMIT 1000",
                     {"mid": match_id})
    return query("SELECT * FROM fact_anomaly ORDER BY detected_at DESC LIMIT 1000")


@st.cache_data(ttl=30)
def load_fact_match_player(match_id: Optional[str] = None) -> pd.DataFrame:
    if match_id:
        return query("SELECT * FROM fact_match_player WHERE match_id = :mid",
                     {"mid": match_id})
    return query("SELECT * FROM fact_match_player")


@st.cache_data(ttl=10)
def load_streaming_anomalies(limit: int = 200) -> pd.DataFrame:
    ch = get_ch_client()
    return ch.query(f"SELECT * FROM anomaly_streaming_realtime ORDER BY scored_at DESC LIMIT {limit}")


# ── Alerts & Cases ────────────────────────────────────────────────────
@st.cache_data(ttl=30)
def load_alerts(severity: Optional[str] = None, limit: int = 500) -> pd.DataFrame:
    """Load emitted alerts from the fact_alert table (newest first)."""
    if severity:
        return query(
            "SELECT alert_id, case_id, player_id, match_id, alert_type, severity, "
            "risk_score, model_name, anomaly_score, is_auto_actioned, action_taken, "
            "acknowledged_at, acknowledged_by, created_at, details "
            "FROM fact_alert WHERE severity = :sev "
            "ORDER BY created_at DESC LIMIT :lim",
            {"sev": severity, "lim": limit},
        )
    return query(
        "SELECT alert_id, case_id, player_id, match_id, alert_type, severity, "
        "risk_score, model_name, anomaly_score, is_auto_actioned, action_taken, "
        "acknowledged_at, acknowledged_by, created_at, details "
        "FROM fact_alert ORDER BY created_at DESC LIMIT :lim",
        {"lim": limit},
    )


@st.cache_data(ttl=30)
def load_cases(review_status: Optional[str] = None, limit: int = 500) -> pd.DataFrame:
    """Load investigation cases (newest first)."""
    if review_status:
        return query(
            "SELECT case_id, player_id, match_id, created_at, updated_at, risk_score, "
            "risk_level, review_status, reviewer_id, reviewer_label, reviewed_at, "
            "top_signals FROM fact_case WHERE review_status = :st "
            "ORDER BY risk_score DESC, created_at DESC LIMIT :lim",
            {"st": review_status, "lim": limit},
        )
    return query(
        "SELECT case_id, player_id, match_id, created_at, updated_at, risk_score, "
        "risk_level, review_status, reviewer_id, reviewer_label, reviewed_at, "
        "top_signals FROM fact_case ORDER BY created_at DESC LIMIT :lim",
        {"lim": limit},
    )


@st.cache_data(ttl=30)
def get_alert_summary() -> dict:
    """Aggregate alert statistics for the overview metrics."""
    out = {
        "total": 0,
        "unacknowledged": 0,
        "high_risk": 0,
        "review": 0,
        "cases_created": 0,
        "fp_rate": 0.0,
        "confirmed": 0,
        "false_positive": 0,
        "feedback_total": 0,
        "feedback_positive": 0,
        "feedback_negative": 0,
    }
    try:
        df = query(
            "SELECT COUNT(*) AS total, "
            "COUNT(*) FILTER (WHERE acknowledged_at IS NULL) AS unack, "
            "COUNT(*) FILTER (WHERE severity = 'HIGH_RISK') AS high, "
            "COUNT(*) FILTER (WHERE severity = 'REVIEW') AS review, "
            "COUNT(*) FILTER (WHERE case_id IS NOT NULL) AS with_case "
            "FROM fact_alert"
        )
        if not df.empty:
            row = df.iloc[0]
            out["total"] = int(row["total"] or 0)
            out["unacknowledged"] = int(row["unack"] or 0)
            out["high_risk"] = int(row["high"] or 0)
            out["review"] = int(row["review"] or 0)
            out["cases_created"] = int(row["with_case"] or 0)
    except Exception:
        pass

    try:
        df = query(
            "SELECT review_status, COUNT(*) AS n FROM fact_case GROUP BY review_status"
        )
        if not df.empty:
            for _, row in df.iterrows():
                st_val = row["review_status"]
                n = int(row["n"] or 0)
                if st_val == "CONFIRMED_ABNORMAL":
                    out["confirmed"] = n
                elif st_val == "FALSE_POSITIVE":
                    out["false_positive"] = n
            reviewed = out["confirmed"] + out["false_positive"]
            if reviewed > 0:
                out["fp_rate"] = round(out["false_positive"] / reviewed, 4)
    except Exception:
        pass

    try:
        df = query("SELECT label, COUNT(*) AS n FROM ml_feedback GROUP BY label")
        if not df.empty:
            for _, row in df.iterrows():
                n = int(row["n"] or 0)
                out["feedback_total"] += n
                if row["label"] == "positive":
                    out["feedback_positive"] = n
                elif row["label"] == "negative":
                    out["feedback_negative"] = n
    except Exception:
        pass

    return out


def acknowledge_alert(alert_id: str, reviewer_id: str) -> bool:
    """
    Acknowledge an alert by stamping acknowledged_at / acknowledged_by.

    Uses its own connection with an explicit commit — the cached ``query()``
    helper is read-only and would neither commit nor be safe to cache.
    """
    try:
        eng = get_pg_engine()
        with eng.begin() as conn:
            conn.execute(
                text(
                    "UPDATE fact_alert "
                    "SET acknowledged_at = NOW(), acknowledged_by = :rid "
                    "WHERE alert_id = :aid"
                ),
                {"rid": reviewer_id, "aid": alert_id},
            )
        st.cache_data.clear()
        return True
    except Exception:
        return False


@st.cache_data(ttl=30)
def query_feedback(limit: int = 200) -> pd.DataFrame:
    """Load labelled ML feedback rows (reviewer decisions)."""
    return query(
        "SELECT feedback_id, player_id, match_id, label, review_status, "
        "reviewer_id, created_at FROM ml_feedback "
        "ORDER BY created_at DESC LIMIT :lim",
        {"lim": limit},
    )


# ── Container health ───────────────────────────────────────────────────
@st.cache_data(ttl=15)
def get_container_health() -> pd.DataFrame:
    """List GameGuard containers and parse health status."""
    try:
        out = subprocess.run(
            ["docker", "ps", "--format", "{{.Names}}|{{.Status}}"],
            capture_output=True, text=True, timeout=5,
        ).stdout
    except Exception as ex:
        return pd.DataFrame([{"service": "docker", "status": str(ex), "health": "down", "color": "#EF553B"}])

    rows = []
    for line in out.strip().split("\n"):
        if not line or "gameguard" not in line:
            continue
        name, status = line.split("|", 1)
        if "(healthy)" in status:
            health, color = "healthy", "#00CC96"
        elif "Up" in status:
            health, color = "up", "#FFA15A"
        elif "Restarting" in status:
            health, color = "restarting", "#EF553B"
        else:
            health, color = "down", "#EF553B"
        rows.append({"service": name.replace("gameguard-", ""),
                     "status": status, "health": health, "color": color})
    return pd.DataFrame(rows)


# ── Kafka offsets ──────────────────────────────────────────────────────
@st.cache_data(ttl=30)
def get_kafka_offsets() -> pd.DataFrame:
    topics = ["game.events.raw", "game.events.combat", "game.events.session",
              "game.events.system", "game.events.report"]
    rows = []
    for t in topics:
        try:
            out = subprocess.run(
                ["docker", "exec", "gameguard-kafka",
                 "kafka-run-class", "kafka.tools.GetOffsetShell",
                 "--broker-list", "localhost:9092", "--topic", t, "--time", "-1"],
                capture_output=True, text=True, timeout=5,
            ).stdout
            n = sum(int(line.split(":")[-1]) for line in out.strip().split("\n") if line)
        except Exception:
            n = 0
        rows.append({"topic": t, "messages": n})
    return pd.DataFrame(rows)


# ── MinIO sizes ────────────────────────────────────────────────────────
@st.cache_data(ttl=60)
def get_minio_sizes() -> pd.DataFrame:
    """Sum parquet sizes in KiB per bucket."""
    def parse_mc_du(output: str) -> float:
        total = 0.0
        for line in (output or "").split("\n"):
            if not line.strip():
                continue
            parts = line.split()
            if not parts:
                continue
            sz = parts[0]
            try:
                if sz.endswith("GiB"):
                    total += float(sz[:-3]) * 1024 * 1024
                elif sz.endswith("MiB"):
                    total += float(sz[:-3]) * 1024
                elif sz.endswith("KiB"):
                    total += float(sz[:-3])
                elif sz.endswith("B"):
                    total += float(sz[:-1]) / 1024
                else:
                    total += float(sz)
            except ValueError:
                pass
        return total

    rows = []
    for bucket in ["gameguard-bronze", "gameguard-silver", "gameguard-gold"]:
        try:
            out = subprocess.run(
                ["docker", "exec", "gameguard-minio", "mc", "du", "--recursive",
                 f"local/{bucket}"],
                capture_output=True, text=True, timeout=10,
            ).stdout
            size_kib = parse_mc_du(out)
        except Exception:
            size_kib = 0
        rows.append({"bucket": bucket, "size_kib": round(size_kib, 1)})
    return pd.DataFrame(rows)


# ── Plotly theme ───────────────────────────────────────────────────────
THEME = {
    "template": "plotly_dark",
    "paper_bgcolor": "#1E1E2E",
    "plot_bgcolor": "#1E1E2E",
    "font": {"family": "Inter, Arial, sans-serif", "size": 13},
}
COLORWAY = ["#636EFA", "#EF553B", "#00CC96", "#AB63FA", "#FFA15A",
            "#19D3F3", "#FF6692", "#B6E880", "#FF97FF", "#FECB52"]
RISK_COLORS = {"HIGH_RISK": "#EF553B", "REVIEW": "#FFA15A", "NORMAL": "#00CC96"}
