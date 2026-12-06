"""
Page 1: Overview — system health, layer counts, pipeline status
"""

import os
import sys
import subprocess

import pandas as pd
import plotly.express as px
import plotly.graph_objects as go
import streamlit as st

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
from _dashboard_lib import (
    get_pg_engine, query, get_ch_client, get_container_health,
    get_kafka_offsets, get_minio_sizes, load_streaming_anomalies,
    THEME, COLORWAY,
)

st.set_page_config(page_title="Overview", page_icon="📊", layout="wide")
st.title("📊 System Overview")
st.caption("Real-time health of the GameGuard Data Platform")

# Auto-refresh
refresh = st.sidebar.button("🔄 Refresh", use_container_width=True)
if refresh:
    st.cache_data.clear()
    st.rerun()

# Check data source availability up-front
data_ok = True
try:
    n_match_player = int(query("SELECT count(*) c FROM fact_match_player").iloc[0, 0])
except Exception as e:
    st.error(f"❌ Cannot connect to Postgres: {e}")
    st.info("Check that the `postgres` service is up: `docker ps | grep postgres`")
    data_ok = False
    n_match_player = 0
try:
    _ = load_streaming_anomalies(limit=1)
except Exception as e:
    st.warning(f"⚠️ ClickHouse unreachable: {e}. Streaming widgets will show 'no data'.")

if not data_ok:
    st.stop()

# ── Top metrics row ───────────────────────────────────────────────────
st.subheader("1. Top-line metrics")

col1, col2, col3, col4, col5 = st.columns(5)

with col1:
    n_match_player = int(query("SELECT count(*) c FROM fact_match_player").iloc[0, 0])
    st.metric("👥 Match players", f"{n_match_player:,}", help="fact_match_player rows")

with col2:
    n_anomaly = int(query("SELECT count(*) c FROM fact_anomaly").iloc[0, 0])
    st.metric("🚨 Anomalies", f"{n_anomaly:,}", help="fact_anomaly rows")

with col3:
    n_streaming = len(load_streaming_anomalies(limit=1000))
    st.metric("⚡ Streaming rows", f"{n_streaming:,}", help="anomaly_streaming_realtime")

with col4:
    df_health = get_container_health()
    n_healthy = (df_health["health"] == "healthy").sum() if not df_health.empty else 0
    n_total = len(df_health) if not df_health.empty else 1
    st.metric("🟢 Services healthy", f"{n_healthy}/{n_total}")

with col5:
    df_kafka = get_kafka_offsets()
    n_msgs = int(df_kafka["messages"].sum()) if not df_kafka.empty else 0
    st.metric("📨 Kafka messages", f"{n_msgs:,}")

st.divider()

# ── Layer health ──────────────────────────────────────────────────────
st.subheader("2. Layer health — row counts")

col_l, col_r = st.columns(2)

with col_l:
    st.markdown("**Postgres (Gold warehouse)**")
    tables = ["fact_match_player", "fact_player_rolling", "fact_anomaly"]
    counts = {t: int(query(f"SELECT count(*) c FROM {t}").iloc[0, 0]) for t in tables}
    df_counts = pd.DataFrame([{"table": k, "rows": v} for k, v in counts.items()])
    fig = px.bar(df_counts, x="table", y="rows", text="rows",
                 color="rows", color_continuous_scale="Blues")
    fig.update_traces(textposition="outside")
    fig.update_layout(**THEME, height=350, xaxis_tickangle=-15,
                      coloraxis_showscale=False)
    st.plotly_chart(fig, use_container_width=True)

with col_r:
    st.markdown("**MinIO (object storage)**")
    df_minio = get_minio_sizes()
    fig = px.bar(df_minio, x="bucket", y="size_kib", text="size_kib",
                 color="size_kib", color_continuous_scale="Greens")
    fig.update_traces(textposition="outside", texttemplate="%{text:.1f} KiB")
    fig.update_layout(**THEME, height=350, xaxis_tickangle=-15,
                      coloraxis_showscale=False)
    st.plotly_chart(fig, use_container_width=True)

st.divider()

# ── Kafka topics ──────────────────────────────────────────────────────
st.subheader("3. Kafka topic offsets")

df_kafka = get_kafka_offsets()
fig = px.bar(df_kafka, x="topic", y="messages", text="messages",
             color="messages", color_continuous_scale="Reds")
fig.update_traces(textposition="outside")
fig.update_layout(**THEME, height=350, xaxis_tickangle=-15,
                  coloraxis_showscale=False,
                  yaxis_title="messages (end offset)")
st.plotly_chart(fig, use_container_width=True)
with st.expander("View raw data"):
    st.dataframe(df_kafka, use_container_width=True, hide_index=True)

st.divider()

# ── Container health ──────────────────────────────────────────────────
st.subheader("4. Container health")

df_health = get_container_health()
if df_health.empty:
    st.warning("No containers found. Is Docker running?")
else:
    col_l, col_r = st.columns([2, 1])
    with col_l:
        # Color-coded scatter
        fig = px.scatter(
            df_health, x="service", y="health",
            color="health",
            color_discrete_map={"healthy": "#00CC96", "up": "#FFA15A",
                                "restarting": "#EF553B", "down": "#EF553B"},
            hover_data=["status"],
        )
        fig.update_traces(marker=dict(size=22, symbol="circle"))
        fig.update_layout(**THEME, height=400, xaxis_tickangle=-30,
                          yaxis_visible=False, showlegend=True)
        st.plotly_chart(fig, use_container_width=True)
    with col_r:
        # Composite health gauge
        if len(df_health) <= 1 and "0.0.0.0" in df_health["status"].iloc[0] if not df_health.empty else True:
            # Running outside docker — show explanatory state
            st.info("📍 Container health widget requires the dashboard to run inside Docker with `/var/run/docker.sock` mounted. Showing self-only view.")
        score = (df_health["health"] == "healthy").sum() / max(len(df_health), 1)
        fig = go.Figure(go.Indicator(
            mode="gauge+number", value=score, number={"format": ".0%"},
            title={"text": "System health"},
            gauge={
                "axis": {"range": [0, 1]},
                "bar": {"color": "#00CC96" if score >= 0.9 else "#FFA15A" if score >= 0.7 else "#EF553B"},
                "steps": [
                    {"range": [0, 0.7], "color": "#3B1F1F"},
                    {"range": [0.7, 0.9], "color": "#3B3B1F"},
                    {"range": [0.9, 1.0], "color": "#1F3B2A"},
                ],
                "threshold": {"line": {"color": "white", "width": 4},
                              "thickness": 0.75, "value": 0.95},
            },
        ))
        fig.update_layout(**THEME, height=300)
        st.plotly_chart(fig, use_container_width=True)

    with st.expander(f"Container details ({len(df_health)} services)"):
        st.dataframe(df_health[["service", "health", "status"]],
                     use_container_width=True, hide_index=True)

st.divider()
st.caption("🔄 Auto-refreshes every 30s via Streamlit cache. Use the Refresh button for instant update.")
