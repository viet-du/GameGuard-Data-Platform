"""
Streamlit dashboard for GameGuard Data Platform.

Pages:
  1. Overview     — system health, layer counts, pipeline status
  2. Detection    — funnel, risk score, signal contribution, anomaly table

Run:
  streamlit run app.py
"""

import os
import sys

# Add this service dir + shared to path so we can import _dashboard_lib
sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
sys.path.insert(0, os.path.join(os.path.dirname(os.path.abspath(__file__)), "..", "..", "shared"))

import streamlit as st

st.set_page_config(
    page_title="GameGuard Dashboard",
    page_icon="🛡️",
    layout="wide",
    initial_sidebar_state="expanded",
)

# Custom CSS
st.markdown("""
<style>
    .stMetric { padding: 12px; border-radius: 8px; background: #1E1E2E; }
    .stMetric [data-testid="stMetricValue"] { font-size: 28px; }
    .block-container { padding-top: 1.5rem; }
    h1, h2, h3 { color: #EF553B; }
</style>
""", unsafe_allow_html=True)

# Sidebar
with st.sidebar:
    st.title("🛡️ GameGuard")
    st.caption("Data Platform Dashboard")
    st.divider()
    st.page_link("app.py", label="🏠 Home", icon="🏠")
    st.page_link("pages/1_📊_Overview.py", label="📊 Overview", icon="📊")
    st.page_link("pages/2_🚨_Detection.py", label="🚨 Detection", icon="🚨")
    st.page_link("pages/3_🚦_Alerts.py", label="🚦 Alerts", icon="🚦")
    st.divider()
    st.caption("**Version:** v1.0.0")
    st.caption("**Stack:** Streamlit + Plotly + SQLAlchemy + ClickHouse")

# Main content
st.title("🛡️ GameGuard Data Platform")
st.markdown("""
**Welcome to the GameGuard Data Platform dashboard.** This dashboard
provides real-time visibility into:

- **Overview** — Health of all services, row counts per layer, Kafka lag, container status
- **Detection** — Cheater detection funnel, risk score distribution, signal contribution, anomaly table
- **Alerts** — Alerts emitted by the detection engine, investigation queue, model feedback

Pick a page from the sidebar to get started. 👈
""")

st.divider()

col1, col2, col3 = st.columns(3)
with col1:
    st.markdown("### 📊 Overview")
    st.write("System health at a glance: layer counts, container status, pipeline latency.")
with col2:
    st.markdown("### 🚨 Detection")
    st.write("Detection funnel, risk distribution, signal contribution, anomaly evidence table.")
with col3:
    st.markdown("### 🚦 Alerts")
    st.write("Alert timeline, review queue, acknowledgement, and model feedback loop.")

st.divider()
st.caption("Built by Main Agent (Cursor) — Oct 2026")
