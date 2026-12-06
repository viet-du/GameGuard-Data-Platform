"""
Page 3: Alerts — alert timeline, acknowledgement, model feedback
"""

import json
import os
import sys

import pandas as pd
import plotly.express as px
import plotly.graph_objects as go
import streamlit as st

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
from _dashboard_lib import (
    load_alerts, load_cases, get_alert_summary, acknowledge_alert,
    query_feedback,
    THEME, COLORWAY, RISK_COLORS,
)

st.set_page_config(page_title="Alerts", page_icon="🚦", layout="wide")
st.title("🚦 Alerts & Review Queue")
st.caption("Alerts emitted by the detection engine, linked to investigation cases")

refresh = st.sidebar.button("🔄 Refresh", use_container_width=True)
if refresh:
    st.cache_data.clear()
    st.rerun()

summary = get_alert_summary()

# ── Filters ───────────────────────────────────────────────────────────
with st.sidebar:
    st.header("Filters")
    st.divider()
    severity_filter = st.selectbox(
        "Severity",
        ["(all)", "HIGH_RISK", "REVIEW", "NORMAL"],
        index=0,
    )
    model_filter = st.selectbox(
        "Model",
        ["(all)", "isolation_forest", "composite"],
        index=0,
    )

# ── Top metrics ───────────────────────────────────────────────────────
st.subheader("1. Alert overview")

c1, c2, c3, c4, c5 = st.columns(5)
c1.metric("🚦 Total alerts", f"{summary['total']:,}")
c2.metric("⏳ Unacknowledged", f"{summary['unacknowledged']:,}")
c3.metric("🔴 HIGH_RISK", f"{summary['high_risk']:,}")
c4.metric("🟠 REVIEW", f"{summary['review']:,}")
c5.metric("📂 Cases created", f"{summary['cases_created']:,}")

st.divider()

# ── Charts ────────────────────────────────────────────────────────────
st.subheader("2. Alert distribution")

col_l, col_r = st.columns(2)

try:
    df_alerts = load_alerts(
        severity=None if severity_filter == "(all)" else severity_filter
    )
    if model_filter != "(all)" and not df_alerts.empty:
        df_alerts = df_alerts[df_alerts["model_name"] == model_filter]
except Exception as e:
    st.error(f"❌ Cannot load alerts: {e}")
    df_alerts = pd.DataFrame()

with col_l:
    if not df_alerts.empty:
        counts = df_alerts["severity"].value_counts().reset_index()
        counts.columns = ["severity", "count"]
        fig = px.bar(
            counts, x="severity", y="count", color="severity",
            color_discrete_map=RISK_COLORS,
            text="count", title="Alerts by severity",
        )
        fig.update_traces(textposition="outside")
        fig.update_layout(**THEME, height=350, coloraxis_showscale=False)
        st.plotly_chart(fig, use_container_width=True)
    else:
        st.info("No alerts yet. Run `make detect` to generate detection results.")

with col_r:
    if not df_alerts.empty and "created_at" in df_alerts.columns:
        df_alerts["created_at"] = pd.to_datetime(df_alerts["created_at"], errors="coerce")
        daily = (
            df_alerts.dropna(subset=["created_at"])
            .groupby([df_alerts["created_at"].dt.date, "severity"])
            .size()
            .reset_index(name="count")
        )
        daily.columns = ["date", "severity", "count"]
        fig = px.bar(
            daily, x="date", y="count", color="severity",
            color_discrete_map=RISK_COLORS,
            title="Alert timeline",
        )
        fig.update_layout(**THEME, height=350)
        st.plotly_chart(fig, use_container_width=True)
    else:
        st.info("No timeline data yet.")

st.divider()

# ── Alert table + acknowledge ─────────────────────────────────────────
st.subheader("3. Alert feed")

if df_alerts.empty:
    st.warning("No alerts found. The detection engine has not emitted any alerts yet.")
    st.code("make detect", language="bash")
    st.stop()

# Extract model signal info
def extract_ml(df):
    rows = []
    for _, r in df.iterrows():
        details = r.get("details")
        if isinstance(details, str):
            try:
                details = json.loads(details)
            except Exception:
                details = {}
        if not isinstance(details, dict):
            details = {}
        ml = details.get("ml_signal") or {}
        rows.append({
            "model": ml.get("model_name") or r.get("model_name") or "-",
            "anomaly_score": ml.get("anomaly_score") if ml.get("anomaly_score") is not None else r.get("anomaly_score"),
            "is_ml_anomalous": ml.get("is_anomalous"),
            "top_features": ", ".join(
                f"{k}" for k, _ in (ml.get("feature_contributions") or {}).items()
            ) or "-",
        })
    return pd.DataFrame(rows)


df_display = df_alerts.copy()
ml_cols = extract_ml(df_display)
df_display = pd.concat(
    [df_display.reset_index(drop=True), ml_cols.reset_index(drop=True)], axis=1
)

# Drop the noisy details blob from the table view
df_display = df_display.drop(columns=["details"], errors="ignore")

def highlight_severity(row):
    color = RISK_COLORS.get(row.get("severity", "NORMAL"), "#1E1E2E")
    return [f"background-color: {color}30" for _ in row]


st.dataframe(
    df_display.style.apply(highlight_severity, axis=1),
    use_container_width=True,
    hide_index=True,
    column_config={
        "risk_score": st.column_config.ProgressColumn(
            "risk_score", min_value=0, max_value=1, format="%.3f"
        ),
        "anomaly_score": st.column_config.NumberColumn(
            "anomaly_score", format="%.3f"
        ),
    },
)

# Acknowledge action
st.markdown("**Acknowledge an alert**")
col_a, col_b, col_c = st.columns([2, 2, 1])
with col_a:
    alert_ids = df_alerts["alert_id"].tolist()
    selected_alert = st.selectbox("Alert ID", alert_ids)
with col_b:
    reviewer = st.text_input("Reviewer ID", value="", placeholder="your-name")
with col_c:
    st.write("")
    if st.button("✅ Acknowledge", use_container_width=True):
        if not reviewer.strip():
            st.warning("Enter a reviewer ID first.")
        elif acknowledge_alert(selected_alert, reviewer.strip()):
            st.success(f"Acknowledged {selected_alert}")
            st.rerun()
        else:
            st.error("Failed to acknowledge — check the Postgres connection.")

st.divider()

# ── Cases / review queue ──────────────────────────────────────────────
st.subheader("4. Review queue")

try:
    df_cases = load_cases(limit=300)
except Exception as e:
    st.error(f"❌ Cannot load cases: {e}")
    df_cases = pd.DataFrame()

if df_cases.empty:
    st.info("No investigation cases yet. They are created automatically when an alert fires.")
else:
    status_counts = df_cases["review_status"].value_counts().reset_index()
    status_counts.columns = ["review_status", "count"]

    col_l, col_r = st.columns([1, 2])
    with col_l:
        fig = px.pie(
            status_counts, names="review_status", values="count", hole=0.55,
            title="Cases by review status",
            color_discrete_sequence=COLORWAY,
        )
        fig.update_traces(textposition="inside", textinfo="percent+label")
        fig.update_layout(**THEME, height=350)
        st.plotly_chart(fig, use_container_width=True)

    with col_r:
        show = df_cases[
            ["case_id", "player_id", "match_id", "risk_score", "risk_level",
             "review_status", "reviewer_id", "reviewed_at"]
        ]
        st.dataframe(show, use_container_width=True, hide_index=True,
                     column_config={
                         "risk_score": st.column_config.ProgressColumn(
                             "risk_score", min_value=0, max_value=1, format="%.3f"
                         ),
                     })

st.divider()

# ── Model feedback ────────────────────────────────────────────────────
st.subheader("5. Model feedback")

fb_total = summary["feedback_total"]
fb_pos = summary["feedback_positive"]
fb_neg = summary["feedback_negative"]

c1, c2, c3, c4 = st.columns(4)
c1.metric("📚 Labelled examples", f"{fb_total:,}")
c2.metric("✅ Confirmed (positive)", f"{fb_pos:,}")
c3.metric("❌ False positive (negative)", f"{fb_neg:,}")
c4.metric("📉 False positive rate", f"{summary['fp_rate']:.1%}")

st.markdown(
    "**False positive rate** = FALSE_POSITIVE cases / all reviewed cases. "
    "A high value means the detector is too noisy — tighten the alert "
    "threshold or retrain with more labelled examples."
)

if fb_total > 0:
    col_l, col_r = st.columns(2)
    with col_l:
        fig = go.Figure(data=[
            go.Bar(name="Positive", x=["Label pool"], y=[fb_pos],
                   marker_color="#00CC96"),
            go.Bar(name="Negative", x=["Label pool"], y=[fb_neg],
                   marker_color="#EF553B"),
        ])
        fig.update_layout(**THEME, height=320, barmode="stack")
        st.plotly_chart(fig, use_container_width=True)
    with col_r:
        try:
            df_fb = query_feedback()
            if not df_fb.empty:
                st.dataframe(df_fb, use_container_width=True, hide_index=True)
            else:
                st.info("No feedback rows yet.")
        except Exception:
            st.info("No feedback rows yet.")
else:
    st.info(
        "No labelled feedback yet. Reviewers need to close cases as "
        "CONFIRMED_ABNORMAL or FALSE_POSITIVE so the model can learn from them."
    )
    st.code("make ml-retrain", language="bash")

st.divider()
st.caption(
    "Alerts are soft actions: the platform creates an investigation case and "
    "publishes a warning — it never bans or locks a player automatically."
)
