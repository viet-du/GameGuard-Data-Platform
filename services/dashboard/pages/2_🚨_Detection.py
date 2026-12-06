"""
Page 2: Detection — funnel, risk score, signal contribution, anomaly table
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
    query, load_fact_anomaly, load_fact_match_player, get_alert_summary,
    THEME, COLORWAY, RISK_COLORS,
)

st.set_page_config(page_title="Detection", page_icon="🚨", layout="wide")
st.title("🚨 Detection — Cheater & Anomaly")
st.caption("Detection funnel, risk distribution, and full evidence trail")

# ── Filters ───────────────────────────────────────────────────────────
with st.sidebar:
    st.header("Filters")
    st.divider()
    # Get all match_ids from fact_anomaly
    try:
        df_all_anom = load_fact_anomaly()
        if not df_all_anom.empty and "match_id" in df_all_anom.columns:
            match_ids = sorted(df_all_anom["match_id"].dropna().unique().tolist())
        else:
            match_ids = ["match-demo-001"]
    except Exception:
        match_ids = ["match-demo-001"]

    match_filter = st.selectbox("Match", ["(all)"] + match_ids, index=0)

# Apply filter
try:
    if match_filter == "(all)":
        df_anom = load_fact_anomaly()
        df_players = load_fact_match_player()
    else:
        df_anom = load_fact_anomaly(match_id=match_filter)
        df_players = load_fact_match_player(match_id=match_filter)
except Exception as e:
    st.error(f"❌ Failed to connect to Postgres: {e}")
    st.info("Check that the `postgres` service is up: `docker ps | grep postgres`")
    st.stop()

if df_anom.empty:
    st.warning(f"No anomalies for match_id={match_filter}. Run the detection batch first.")
    st.info("Run: `python services/detection_engine/batch/spark_batch_detect.py` (or via Airflow DAG `gameguard_detection`)")
    st.stop()

# ── Top metrics ───────────────────────────────────────────────────────
st.subheader("1. Top-line metrics")

col1, col2, col3, col4 = st.columns(4)
with col1:
    n_players = df_players["player_id"].nunique() if not df_players.empty else 0
    st.metric("👥 Players (match)", f"{n_players}")
with col2:
    n_anom = len(df_anom)
    st.metric("🚨 Anomalies", f"{n_anom}")
with col3:
    n_alert = df_anom["risk_level"].isin(["REVIEW", "HIGH_RISK"]).sum()
    st.metric("⚠️ Alerts (REVIEW+HIGH_RISK)", f"{n_alert}")
with col4:
    avg_risk = df_anom["risk_score"].mean() if "risk_score" in df_anom.columns else 0
    st.metric("📊 Avg risk score", f"{avg_risk:.3f}")

st.divider()

# ── Emitted alerts (cross-check against the global alert feed) ────────
st.subheader("2. Emitted alerts")
try:
    alert_summary = get_alert_summary()
except Exception:
    alert_summary = {
        "total": 0, "unacknowledged": 0, "cases_created": 0, "fp_rate": 0.0,
    }

a1, a2, a3, a4 = st.columns(4)
a1.metric("🚦 Total alerts", f"{alert_summary.get('total', 0):,}")
a2.metric("⏳ Unacknowledged", f"{alert_summary.get('unacknowledged', 0):,}")
a3.metric("📂 Cases created", f"{alert_summary.get('cases_created', 0):,}")
a4.metric("📉 False positive rate", f"{alert_summary.get('fp_rate', 0):.1%}")

st.caption(
    "Alerts are created automatically by the detection engine for every "
    "player at or above the REVIEW threshold. See the Alerts page for the "
    "full feed and the acknowledgement workflow."
)

st.divider()

# ── Funnel ────────────────────────────────────────────────────────────
st.subheader("3. Detection funnel")
n_normal = (df_anom["risk_level"] == "NORMAL").sum()
n_review = (df_anom["risk_level"] == "REVIEW").sum()
n_high = (df_anom["risk_level"] == "HIGH_RISK").sum()
n_total = n_normal + n_review + n_high

fig = go.Figure(go.Funnel(
    y=[f"All ({n_total})", f"NORMAL ({n_normal})",
       f"REVIEW ({n_review})", f"HIGH_RISK ({n_high})"],
    x=[n_total, n_normal, n_review, n_high],
    textinfo="value+percent initial",
    marker={"color": [COLORWAY[0], RISK_COLORS["NORMAL"],
                      RISK_COLORS["REVIEW"], RISK_COLORS["HIGH_RISK"]]},
    connector={"line": {"color": "royalblue", "dash": "dot", "width": 3}},
))
fig.update_layout(**THEME, height=380)
st.plotly_chart(fig, use_container_width=True)

st.divider()

# ── Risk distribution ─────────────────────────────────────────────────
st.subheader("4. Risk score distribution")
col_l, col_r = st.columns(2)

with col_l:
    fig = px.histogram(df_anom, x="risk_score", nbins=20,
                       color="risk_level", color_discrete_map=RISK_COLORS,
                       title="Risk score histogram")
    fig.add_vline(x=0.60, line_dash="dash", line_color="yellow",
                  annotation_text="REVIEW threshold")
    fig.add_vline(x=0.85, line_dash="dash", line_color="red",
                  annotation_text="HIGH_RISK threshold")
    fig.update_layout(**THEME, height=400)
    st.plotly_chart(fig, use_container_width=True)

with col_r:
    risk_dist = df_anom["risk_level"].value_counts().reset_index()
    risk_dist.columns = ["risk_level", "count"]
    fig = px.pie(risk_dist, names="risk_level", values="count", hole=0.55,
                 color="risk_level", color_discrete_map=RISK_COLORS,
                 title="Risk level distribution")
    fig.update_traces(textposition="inside", textinfo="percent+label")
    fig.update_layout(**THEME, height=400)
    st.plotly_chart(fig, use_container_width=True)

st.divider()

# ── Signal contribution ───────────────────────────────────────────────
st.subheader("5. Signal contribution breakdown")

# Unpack top_signals JSONB column
rows = []
for _, r in df_anom.iterrows():
    top = r.get("top_signals")
    if isinstance(top, str):
        try:
            top = json.loads(top)
        except Exception:
            top = []
    if not isinstance(top, list):
        continue
    for s in top:
        name = s.get("signal_name") or s.get("rule_name") or s.get("type", "unknown")
        # Severity: respect explicit field, but infer from type for statistical signals
        sev = s.get("severity")
        if sev is None:
            if s.get("type") == "statistical":
                z = abs(float(s.get("z_score", 0)))
                if z >= 10:    sev = "CRITICAL"
                elif z >= 3:   sev = "HIGH"
                elif z >= 2:   sev = "MEDIUM"
                else:          sev = "LOW"
            else:
                sev = "MEDIUM"
        rows.append({"signal": name, "player": r["player_id"],
                     "severity": sev,
                     "score": float(s.get("score", s.get("contribution", 0)))})

if not rows:
    st.info("No `top_signals` data in `fact_anomaly`. Re-run detection to populate.")
else:
    df_sig = pd.DataFrame(rows)
    counts = df_sig["signal"].value_counts().head(15).reset_index()
    counts.columns = ["signal", "count"]

    col_l, col_r = st.columns(2)
    with col_l:
        fig = px.bar(counts, x="count", y="signal", orientation="h",
                     color="count", color_continuous_scale="Reds",
                     title="Top 15 signals — frequency")
        fig.update_layout(**THEME, height=500, yaxis=dict(autorange="reversed"),
                          coloraxis_showscale=False)
        st.plotly_chart(fig, use_container_width=True)

    with col_r:
        # Heatmap signal × severity
        pivot = df_sig.pivot_table(index="signal", columns="severity",
                                    aggfunc="size", fill_value=0)
        # Sort by total
        pivot = pivot.loc[pivot.sum(axis=1).sort_values(ascending=False).index]
        fig = px.imshow(pivot, color_continuous_scale="YlOrRd",
                        title="Signal × Severity heatmap",
                        text_auto=True, aspect="auto")
        fig.update_layout(**THEME, height=500)
        st.plotly_chart(fig, use_container_width=True)

st.divider()

# ── Anomaly table ─────────────────────────────────────────────────────
st.subheader("6. Anomaly evidence table")

# Format top_signals for display
def format_top_signals(x):
    if isinstance(x, str):
        try:
            x = json.loads(x)
        except Exception:
            return str(x)[:200]
    if not isinstance(x, list):
        return ""
    return " | ".join(
        f"{s.get('signal_name') or s.get('rule_name') or s.get('type')}:{s.get('severity') or ('HIGH' if s.get('type') == 'statistical' and abs(float(s.get('z_score', 0))) >= 3 else 'LOW')}"
        for s in x[:5]
    )

display_df = df_anom.copy()
if "top_signals" in display_df.columns:
    display_df["top_signals"] = display_df["top_signals"].apply(format_top_signals)

# Show all columns except raw jsonb
cols_to_show = [c for c in display_df.columns if c not in ("evidence_payload", "metadata")]
display_df = display_df[cols_to_show]

# Filter
search = st.text_input("🔍 Search by player_id", "")
if search:
    display_df = display_df[display_df["player_id"].str.contains(search, case=False, na=False)]

# Color-code by risk level
def highlight_risk(row):
    color = RISK_COLORS.get(row.get("risk_level", "NORMAL"), "#1E1E2E")
    return [f"background-color: {color}33" for _ in row]

st.dataframe(
    display_df.style.apply(highlight_risk, axis=1),
    use_container_width=True, hide_index=True,
    column_config={
        "risk_score": st.column_config.ProgressColumn("risk_score", min_value=0, max_value=1, format="%.3f"),
    },
)

st.divider()

# ── Cheater deep-dive (drill-down) ────────────────────────────────────
st.subheader("7. Cheater deep-dive — pick a player")

alerts = df_anom[df_anom["risk_level"].isin(["REVIEW", "HIGH_RISK"])].copy()
if alerts.empty:
    st.info("No players currently in REVIEW or HIGH_RISK for this match.")
else:
    suspects = sorted(alerts["player_id"].unique().tolist())
    selected = st.selectbox("Suspect player", suspects)

    if selected:
        sel = alerts[alerts["player_id"] == selected].iloc[0]
        top = sel.get("top_signals")
        if isinstance(top, str):
            try:
                top = json.loads(top)
            except Exception:
                top = []

        c1, c2, c3, c4 = st.columns(4)
        c1.metric("Player", selected)
        c2.metric("Risk score", f"{sel.get('risk_score', 0):.3f}")
        c3.metric("Risk level", sel.get("risk_level", "?"))
        c4.metric("# signals", len(top) if isinstance(top, list) else 0)

        st.markdown("**Top signals:**")
        if isinstance(top, list) and top:
            sig_rows = []
            for s in top:
                sig_rows.append({
                    "type": s.get("type", "?"),
                    "name": s.get("signal_name") or s.get("rule_name") or "?",
                    "severity": s.get("severity", "?"),
                    "score": s.get("score", s.get("contribution", 0)),
                    "details": json.dumps(s.get("details", {}))[:120],
                })
            st.dataframe(pd.DataFrame(sig_rows),
                         use_container_width=True, hide_index=True)
        else:
            st.caption("(no signals)")

st.divider()
st.caption("🔄 Click Rerun in the Streamlit toolbar, or interact with filters to refresh data.")
