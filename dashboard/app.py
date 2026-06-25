"""
NetPulse AI — Real-Time Dashboard

Streamlit dashboard showing:
1. Live OAM metrics per service (latency, jitter, loss, throughput)
2. Anomaly score timeline
3. SLA prediction risk gauge
4. Alert feed
"""

import sys
import time
from collections import defaultdict, deque
from datetime import datetime, timezone
from pathlib import Path

import numpy as np
import pandas as pd
import plotly.express as px
import plotly.graph_objects as go
import streamlit as st

sys.path.insert(0, str(Path(__file__).parent.parent / "src"))
sys.path.insert(0, str(Path(__file__).parent.parent / "model"))

from oam_simulator import OamSimulator
from sla_predictor import SlaPredictor
from config import TOPICS, SIMULATOR

# Page config
st.set_page_config(
    page_title="NetPulse AI — SLA Intelligence",
    page_icon="🌐",
    layout="wide",
    initial_sidebar_state="collapsed",
)

# Custom CSS for dark theme dashboard feel
st.markdown("""
<style>
    .stMetric {
        background: linear-gradient(135deg, #1a1a2e 0%, #16213e 100%);
        padding: 15px;
        border-radius: 10px;
        border: 1px solid #0f3460;
    }
    .risk-critical { color: #ff4444; font-weight: bold; font-size: 1.2em; }
    .risk-high { color: #ff8800; font-weight: bold; }
    .risk-medium { color: #ffcc00; }
    .risk-normal { color: #00cc66; }
</style>
""", unsafe_allow_html=True)


@st.cache_resource
def get_simulator():
    return OamSimulator()


@st.cache_resource
def get_predictor():
    return SlaPredictor()


def initialize_state():
    """Initialize session state for streaming data."""
    if "history" not in st.session_state:
        st.session_state.history = defaultdict(lambda: deque(maxlen=60))
    if "alerts" not in st.session_state:
        st.session_state.alerts = deque(maxlen=20)
    if "tick" not in st.session_state:
        st.session_state.tick = 0
    if "total_measurements" not in st.session_state:
        st.session_state.total_measurements = 0


def simulate_tick(simulator: OamSimulator, predictor: SlaPredictor):
    """Run one tick of simulation and update state."""
    measurements = []
    predictions = []

    for topic, record in simulator.stream():
        if topic == "__TICK__":
            break

        if topic == TOPICS.y1564_results:
            measurements.append(record)
            pred = predictor.ingest_measurement(record)
            if pred and pred["risk_level"] != "NORMAL":
                predictions.append(pred)

            key = f"{record['service_id']}"
            st.session_state.history[key].append({
                "timestamp": record["timestamp"],
                "latency_us": record["metrics"]["latency_us"],
                "jitter_us": record["metrics"]["jitter_us"],
                "loss_ratio": record["metrics"]["frame_loss_ratio"],
                "throughput_kbps": record["metrics"]["throughput_kbps"],
                "state": record["service_state"],
            })

    st.session_state.tick += 1
    st.session_state.total_measurements += len(measurements)

    for pred in predictions:
        if pred["risk_level"] in ("CRITICAL_RISK", "HIGH_RISK"):
            st.session_state.alerts.appendleft({
                "time": datetime.now().strftime("%H:%M:%S"),
                "service": pred["service_key"],
                "risk": pred["risk_level"],
                "prob": pred["breach_probability"],
                "action": pred["recommended_action"],
            })

    return measurements, predictions


def render_header():
    """Render the dashboard header."""
    col1, col2, col3, col4 = st.columns(4)
    with col1:
        st.metric("Total Measurements", f"{st.session_state.total_measurements:,}")
    with col2:
        st.metric("Active Services", SIMULATOR.num_services)
    with col3:
        active_alerts = sum(
            1 for p in get_predictor().predictions.values()
            if p["risk_level"] in ("CRITICAL_RISK", "HIGH_RISK")
        )
        st.metric("Active Alerts", active_alerts, delta=None)
    with col4:
        st.metric("Simulation Tick", st.session_state.tick)


def render_risk_gauge(predictor: SlaPredictor):
    """Render risk gauge for each service."""
    predictions = predictor.predictions
    if not predictions:
        st.info("Collecting data... predictions will appear after 10 measurements per service.")
        return

    cols = st.columns(min(len(predictions), 5))
    for i, (key, pred) in enumerate(sorted(predictions.items())):
        if i >= 5:
            break
        with cols[i]:
            prob = pred["breach_probability"]
            color = (
                "red" if prob > 0.7
                else "orange" if prob > 0.4
                else "yellow" if prob > 0.2
                else "green"
            )
            fig = go.Figure(go.Indicator(
                mode="gauge+number",
                value=prob * 100,
                title={"text": key[:12]},
                gauge={
                    "axis": {"range": [0, 100]},
                    "bar": {"color": color},
                    "steps": [
                        {"range": [0, 30], "color": "#1a3a1a"},
                        {"range": [30, 60], "color": "#3a3a1a"},
                        {"range": [60, 100], "color": "#3a1a1a"},
                    ],
                    "threshold": {
                        "line": {"color": "white", "width": 2},
                        "thickness": 0.8,
                        "value": pred["threshold"] * 100,
                    },
                },
                number={"suffix": "%"},
            ))
            fig.update_layout(height=200, margin=dict(t=40, b=0, l=20, r=20))
            st.plotly_chart(fig, use_container_width=True)
            st.caption(f"Risk: **{pred['risk_level']}**")


def render_latency_chart():
    """Render real-time latency chart."""
    history = st.session_state.history
    if not history:
        return

    rows = []
    for service, data in history.items():
        for point in data:
            rows.append({
                "Service": service,
                "Latency (µs)": point["latency_us"],
                "State": point["state"],
            })

    if rows:
        df = pd.DataFrame(rows)
        fig = px.line(
            df, x=df.index, y="Latency (µs)", color="Service",
            title="Service Latency (Real-Time)",
        )
        fig.update_layout(
            height=300,
            xaxis_title="Sample",
            legend=dict(orientation="h", yanchor="bottom", y=1.02),
        )
        st.plotly_chart(fig, use_container_width=True)


def render_alert_feed():
    """Render the alert feed."""
    alerts = st.session_state.alerts
    if not alerts:
        st.success("No active alerts")
        return

    for alert in list(alerts)[:10]:
        icon = "🔴" if alert["risk"] == "CRITICAL_RISK" else "🟠"
        st.markdown(
            f"{icon} **{alert['time']}** | `{alert['service']}` | "
            f"**{alert['risk']}** (p={alert['prob']:.2f}) | {alert['action']}"
        )


def render_service_health_matrix(predictor: SlaPredictor):
    """Render a heatmap of service health."""
    predictions = predictor.predictions
    if not predictions:
        return

    risk_values = {"NORMAL": 0, "ELEVATED": 1, "MEDIUM_RISK": 2, "HIGH_RISK": 3, "CRITICAL_RISK": 4}
    services = sorted(predictions.keys())
    values = [risk_values.get(predictions[s]["risk_level"], 0) for s in services]

    fig = go.Figure(go.Heatmap(
        z=[values],
        x=services,
        y=["Risk Level"],
        colorscale=[[0, "green"], [0.25, "yellow"], [0.5, "orange"], [0.75, "red"], [1, "darkred"]],
        zmin=0, zmax=4,
        showscale=False,
    ))
    fig.update_layout(height=100, margin=dict(t=10, b=10, l=0, r=0))
    st.plotly_chart(fig, use_container_width=True)


# =============================================================================
# Main App
# =============================================================================

st.title("🌐 NetPulse AI — Real-Time Network SLA Intelligence")
st.caption("Streaming OAM metrics → Confluent Kafka → Flink SQL → AI Prediction")

initialize_state()
simulator = get_simulator()
predictor = get_predictor()

# Simulate data
simulate_tick(simulator, predictor)

# Layout
render_header()
st.divider()

# Risk gauges
st.subheader("SLA Breach Probability (15-min forecast)")
render_risk_gauge(predictor)

st.divider()

# Two columns: chart + alerts
col_chart, col_alerts = st.columns([2, 1])

with col_chart:
    render_latency_chart()

with col_alerts:
    st.subheader("Alert Feed")
    render_alert_feed()

st.divider()

# Service health matrix
st.subheader("Service Health Matrix")
render_service_health_matrix(predictor)

# Auto-refresh
st.caption(f"Last updated: {datetime.now().strftime('%H:%M:%S')} | Auto-refreshing every 2s")
time.sleep(2)
st.rerun()
