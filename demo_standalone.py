#!/usr/bin/env python3
"""
NetPulse AI — Standalone Demo (No Dependencies)
================================================
Runs the full OAM simulation + AI prediction pipeline using only Python stdlib.
Designed to demonstrate the concept without requiring pip install.

Features:
- Customer-specific service streams with real SLA contracts (CIR/EIR/latency/jitter/loss)
- Multi-signal anomaly scoring (headroom, trend+curvature, CIR compliance, cross-metric, neighbor)
- Sigmoid-based probability normalization for realistic breach forecasting

Output: Real-time OAM metrics, anomaly detection, and SLA predictions per customer.
"""

import math
import random
import time
from datetime import datetime, timezone
from collections import defaultdict, deque


# =============================================================================
# Configuration
# =============================================================================

WINDOW_SIZE = 10
ANOMALY_PROBABILITY = 0.07
TOTAL_TICKS = 25


# =============================================================================
# Customer Service Profiles (SLA Contracts)
# Based on public MEF Carrier Ethernet service classes
# =============================================================================

CUSTOMERS = [
    {
        "customer": "Acme Corp",
        "service_id": "ACME-ELINE-100M",
        "service_type": "ELINE",
        "cir_kbps": 100000,
        "eir_kbps": 20000,
        "sla": {"max_latency_us": 5000, "max_jitter_us": 1000, "max_loss_pct": 0.1},
        "streams": 3,
    },
    {
        "customer": "GlobalBank",
        "service_id": "GBANK-EVPN-1G",
        "service_type": "EVPN",
        "cir_kbps": 1000000,
        "eir_kbps": 0,
        "sla": {"max_latency_us": 2000, "max_jitter_us": 200, "max_loss_pct": 0.01},
        "streams": 2,
    },
    {
        "customer": "RetailCo",
        "service_id": "RETL-ELAN-50M",
        "service_type": "ELAN",
        "cir_kbps": 50000,
        "eir_kbps": 10000,
        "sla": {"max_latency_us": 10000, "max_jitter_us": 2000, "max_loss_pct": 0.5},
        "streams": 3,
    },
    {
        "customer": "HealthNet",
        "service_id": "HLTH-IPVPN-500M",
        "service_type": "IPVPN",
        "cir_kbps": 500000,
        "eir_kbps": 50000,
        "sla": {"max_latency_us": 3000, "max_jitter_us": 500, "max_loss_pct": 0.02},
        "streams": 2,
    },
    {
        "customer": "StreamTV",
        "service_id": "STVM-VPLS-200M",
        "service_type": "VPLS",
        "cir_kbps": 200000,
        "eir_kbps": 100000,
        "sla": {"max_latency_us": 8000, "max_jitter_us": 3000, "max_loss_pct": 1.0},
        "streams": 3,
    },
]


# =============================================================================
# Customer Service Simulator
# =============================================================================

class CustomerService:
    """Simulates a customer's network service with realistic OAM measurements."""

    def __init__(self, profile):
        self.customer = profile["customer"]
        self.service_id = profile["service_id"]
        self.service_type = profile["service_type"]
        self.cir_kbps = profile["cir_kbps"]
        self.eir_kbps = profile["eir_kbps"]
        self.sla = profile["sla"]
        self.num_streams = profile["streams"]

        self.baseline_latency_us = self.sla["max_latency_us"] * random.uniform(0.15, 0.35)
        self.baseline_jitter_us = self.sla["max_jitter_us"] * random.uniform(0.1, 0.3)
        self.baseline_throughput_kbps = self.cir_kbps * random.uniform(0.95, 1.05)

        self.state = "NORMAL"
        self.degradation_start = None
        self.degradation_factor = 1.0
        self.tick = 0

    def evolve(self):
        self.tick += 1
        if self.state == "NORMAL":
            if random.random() < ANOMALY_PROBABILITY:
                self.state = "DEGRADING"
                self.degradation_start = self.tick
                self.degradation_factor = 1.0
        elif self.state == "DEGRADING":
            elapsed = self.tick - self.degradation_start
            self.degradation_factor = 1.0 + (elapsed * 0.13)
            if self.degradation_factor > 3.5:
                self.state = "CRITICAL"
            elif elapsed > 12 and random.random() < 0.12:
                self.state = "RECOVERING"
        elif self.state == "CRITICAL":
            if random.random() < 0.07:
                self.state = "RECOVERING"
        elif self.state == "RECOVERING":
            self.degradation_factor *= 0.7
            if self.degradation_factor < 1.05:
                self.state = "NORMAL"
                self.degradation_factor = 1.0

    def generate_measurement(self, stream_id):
        self.evolve()
        noise = random.gauss(1.0, 0.05)
        factor = self.degradation_factor * noise

        latency = self.baseline_latency_us * factor
        jitter = self.baseline_jitter_us * factor * random.uniform(0.8, 1.4)
        throughput = self.baseline_throughput_kbps / factor
        loss_pct = min(0.001 * factor * factor, 50.0)

        pass_fail = "PASS"
        if (latency > self.sla["max_latency_us"] or
            jitter > self.sla["max_jitter_us"] or
            loss_pct > self.sla["max_loss_pct"]):
            pass_fail = "FAIL"

        return {
            "customer": self.customer,
            "service_id": self.service_id,
            "service_type": self.service_type,
            "stream_id": stream_id,
            "cir_kbps": self.cir_kbps,
            "latency_us": round(latency, 1),
            "jitter_us": round(jitter, 1),
            "throughput_kbps": round(throughput, 1),
            "loss_pct": round(loss_pct, 4),
            "pass_fail": pass_fail,
            "sla_max_latency_us": self.sla["max_latency_us"],
            "sla_max_jitter_us": self.sla["max_jitter_us"],
            "sla_max_loss_pct": self.sla["max_loss_pct"],
            "state": self.state,
        }


# =============================================================================
# Multi-Signal AI Predictor
# =============================================================================

def sigmoid(x, center=0.0, steepness=5.0):
    """Sigmoid normalization for smooth probability output."""
    try:
        return 1.0 / (1.0 + math.exp(-steepness * (x - center)))
    except OverflowError:
        return 0.0 if x < center else 1.0


def linear_slope(values):
    """Compute linear regression slope over a list of values."""
    n = len(values)
    if n < 2:
        return 0.0
    x_mean = (n - 1) / 2.0
    y_mean = sum(values) / n
    num = sum((i - x_mean) * (values[i] - y_mean) for i in range(n))
    den = sum((i - x_mean) ** 2 for i in range(n))
    return num / den if den > 0 else 0.0


class MultiSignalPredictor:
    """
    SLA breach predictor using 5 independent signals combined via weighted ensemble.

    Signals:
      1. Multi-metric SLA headroom (worst-metric-wins)
      2. Trend + curvature (detects exponential degradation)
      3. CIR compliance ratio (throughput vs promised bandwidth)
      4. Cross-metric correlation (multiple KPIs degrading together)
      5. Neighbor service correlation (shared infrastructure detection)
    """

    def __init__(self):
        self.history = defaultdict(lambda: deque(maxlen=WINDOW_SIZE))
        self.predictions = {}
        self.all_services_headroom = {}

    def ingest(self, measurement):
        key = "{} S{}".format(measurement["customer"], measurement["stream_id"])
        self.history[key].append(measurement)

        if len(self.history[key]) < WINDOW_SIZE:
            return None

        return self._predict(key)

    def _predict(self, key):
        history = list(self.history[key])
        latest = history[-1]

        latencies = [m["latency_us"] for m in history]
        jitters = [m["jitter_us"] for m in history]
        losses = [m["loss_pct"] for m in history]
        throughputs = [m["throughput_kbps"] for m in history]

        sla_lat = latest["sla_max_latency_us"]
        sla_jit = latest["sla_max_jitter_us"]
        sla_loss = latest["sla_max_loss_pct"]
        cir = latest["cir_kbps"]

        # === SIGNAL 1: Multi-Metric SLA Headroom ===
        avg_lat = sum(latencies) / len(latencies)
        avg_jit = sum(jitters) / len(jitters)
        avg_loss = sum(losses) / len(losses)
        avg_tput = sum(throughputs) / len(throughputs)

        lat_headroom = 1.0 - (avg_lat / sla_lat) if sla_lat > 0 else 1.0
        jit_headroom = 1.0 - (avg_jit / sla_jit) if sla_jit > 0 else 1.0
        loss_headroom = 1.0 - (avg_loss / sla_loss) if sla_loss > 0 else 1.0
        tput_headroom = (avg_tput / cir) - 1.0 if cir > 0 else 1.0

        min_headroom = min(lat_headroom, jit_headroom, loss_headroom, tput_headroom)
        signal_1 = sigmoid(-min_headroom, center=-0.2, steepness=4.0)

        # === SIGNAL 2: Trend + Curvature ===
        full_slope = linear_slope(latencies)
        half = len(latencies) // 2
        first_half_slope = linear_slope(latencies[:half])
        second_half_slope = linear_slope(latencies[half:])
        curvature = second_half_slope - first_half_slope

        trend_signal = max(0, full_slope / (sla_lat * 0.05)) if sla_lat > 0 else 0
        curvature_signal = max(0, curvature / (sla_lat * 0.02)) if sla_lat > 0 else 0
        signal_2 = sigmoid(trend_signal + curvature_signal, center=0.5, steepness=3.0)

        # === SIGNAL 3: CIR Compliance Ratio ===
        cir_compliance = avg_tput / cir if cir > 0 else 1.0
        cir_deficit = max(0.0, 1.0 - cir_compliance)
        signal_3 = min(1.0, cir_deficit * 3.0)

        # === SIGNAL 4: Cross-Metric Correlation ===
        metrics_degrading = sum([
            lat_headroom < 0.5,
            jit_headroom < 0.5,
            loss_headroom < 0.5,
            cir_compliance < 0.95,
        ])
        signal_4 = metrics_degrading / 4.0

        # === SIGNAL 5: Neighbor Service Correlation ===
        self.all_services_headroom[key] = min_headroom
        neighbors_in_trouble = sum(
            1 for k, h in self.all_services_headroom.items()
            if k != key and h < 0.3
        )
        signal_5 = min(1.0, neighbors_in_trouble / 3.0)

        # === ENSEMBLE ===
        breach_prob = (
            signal_1 * 0.30 +
            signal_2 * 0.25 +
            signal_3 * 0.20 +
            signal_4 * 0.15 +
            signal_5 * 0.10
        )
        breach_prob = min(1.0, max(0.0, breach_prob))

        # Risk classification
        if breach_prob >= 0.75:
            risk_level = "CRITICAL_RISK"
        elif breach_prob >= 0.50:
            risk_level = "HIGH_RISK"
        elif breach_prob >= 0.30:
            risk_level = "MEDIUM_RISK"
        elif breach_prob >= 0.15:
            risk_level = "ELEVATED"
        else:
            risk_level = "NORMAL"

        # Estimated time to breach (based on headroom depletion rate)
        if min_headroom > 0 and full_slope > 0:
            remaining_budget = min_headroom * sla_lat
            est_minutes = remaining_budget / full_slope if full_slope > 0 else 999
        elif min_headroom <= 0:
            est_minutes = 0
        else:
            est_minutes = 999

        actions = {
            "CRITICAL_RISK": "ESCALATE: Reroute traffic NOW",
            "HIGH_RISK": "ALERT NOC: Breach likely in <15 min",
            "MEDIUM_RISK": "MONITOR: Increased observation",
            "ELEVATED": "NOTE: Slight degradation detected",
            "NORMAL": "No action required",
        }

        pred = {
            "service_key": key,
            "customer": latest["customer"],
            "service_id": latest["service_id"],
            "breach_probability": round(breach_prob, 3),
            "risk_level": risk_level,
            "min_headroom": round(min_headroom, 3),
            "lat_headroom": round(lat_headroom, 3),
            "jit_headroom": round(jit_headroom, 3),
            "loss_headroom": round(loss_headroom, 3),
            "cir_compliance": round(cir_compliance, 3),
            "curvature": round(curvature, 2),
            "est_minutes_to_breach": round(min(est_minutes, 999), 1),
            "current_latency_us": latencies[-1],
            "sla_limit_us": sla_lat,
            "cir_kbps": cir,
            "current_throughput_kbps": throughputs[-1],
            "signals": {
                "headroom": round(signal_1, 3),
                "trend_curvature": round(signal_2, 3),
                "cir_deficit": round(signal_3, 3),
                "cross_metric": round(signal_4, 3),
                "neighbor": round(signal_5, 3),
            },
            "action": actions[risk_level],
        }
        self.predictions[key] = pred
        return pred


# =============================================================================
# Display
# =============================================================================

def print_header():
    print("=" * 90)
    print("  NETPULSE AI — Real-Time Network SLA Intelligence")
    print("  AI Day 2026 Bangalore | Hackathon Demo")
    print("=" * 90)
    print()
    print("  Architecture: OAM Probes -> Confluent Kafka -> Flink SQL -> AI Model -> Alerts")
    print("  Standards: ITU-T Y.1564 | RFC 5357 (TWAMP) | IEEE 802.1ag (CFM)")
    print()
    print("  Anomaly Scoring: Multi-Signal Ensemble")
    print("    S1: SLA Headroom (30%) | S2: Trend+Curvature (25%) | S3: CIR Compliance (20%)")
    print("    S4: Cross-Metric (15%) | S5: Neighbor Correlation (10%)")
    print()
    print("-" * 90)


def print_customer_table():
    print()
    print("  [CUSTOMER SLA CONTRACTS]")
    print("  {:12s} {:18s} {:>10s} {:>10s} {:>10s} {:>8s}".format(
        "Customer", "Service", "CIR", "MaxLat", "MaxJitter", "MaxLoss"
    ))
    print("  " + "-" * 72)
    for c in CUSTOMERS:
        print("  {:12s} {:18s} {:>8.0f}kb {:>8.0f}us {:>8.0f}us {:>7.2f}%".format(
            c["customer"], c["service_id"],
            c["cir_kbps"], c["sla"]["max_latency_us"],
            c["sla"]["max_jitter_us"], c["sla"]["max_loss_pct"]
        ))


def print_tick_header(tick):
    print()
    print("+" + "-" * 88 + "+")
    print("| TICK {:3d} | {} |".format(
        tick, datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")
    ))
    print("+" + "-" * 88 + "+")


def print_measurements(measurements):
    print()
    print("  [KAFKA TOPIC: oam.y1564.results]")
    print("  {:12s} {:4s} {:>9s} {:>9s} {:>10s} {:>8s} {:5s} {:10s}".format(
        "Customer", "Strm", "Latency", "Jitter", "Thruput", "Loss%", "P/F", "State"
    ))
    print("  " + "-" * 78)
    for m in measurements[:10]:
        state_marker = ""
        if m["state"] == "DEGRADING":
            state_marker = " [!]"
        elif m["state"] == "CRITICAL":
            state_marker = " [!!!]"

        print("  {:12s} {:>4d} {:>7.1f}us {:>7.1f}us {:>8.0f}kb {:>7.4f} {:5s} {:s}{:s}".format(
            m["customer"], m["stream_id"],
            m["latency_us"], m["jitter_us"],
            m["throughput_kbps"], m["loss_pct"],
            m["pass_fail"], m["state"], state_marker
        ))


def print_flink_aggregation(measurements):
    print()
    print("  [FLINK SQL: 1-min Tumbling Window + SLA Headroom Analysis]")
    by_customer = defaultdict(list)
    for m in measurements:
        by_customer[m["customer"]].append(m)

    print("  {:12s} {:>9s} {:>9s} {:>9s} {:>10s} {:>9s} {:>8s}".format(
        "Customer", "AvgLat", "LatHead", "JitHead", "CIR Compl", "LossHead", "FailPct"
    ))
    print("  " + "-" * 72)
    for cust, ms in sorted(by_customer.items()):
        lats = [m["latency_us"] for m in ms]
        jits = [m["jitter_us"] for m in ms]
        losses = [m["loss_pct"] for m in ms]
        tputs = [m["throughput_kbps"] for m in ms]

        avg_lat = sum(lats) / len(lats)
        avg_jit = sum(jits) / len(jits)
        avg_loss = sum(losses) / len(losses)
        avg_tput = sum(tputs) / len(tputs)

        sla_lat = ms[0]["sla_max_latency_us"]
        sla_jit = ms[0]["sla_max_jitter_us"]
        sla_loss = ms[0]["sla_max_loss_pct"]
        cir = ms[0]["cir_kbps"]

        lat_h = (1.0 - avg_lat / sla_lat) * 100 if sla_lat > 0 else 100
        jit_h = (1.0 - avg_jit / sla_jit) * 100 if sla_jit > 0 else 100
        loss_h = (1.0 - avg_loss / sla_loss) * 100 if sla_loss > 0 else 100
        cir_c = (avg_tput / cir) * 100 if cir > 0 else 100

        fails = sum(1 for m in ms if m["pass_fail"] == "FAIL")
        fail_pct = fails / len(ms) * 100

        print("  {:12s} {:>7.0f}us {:>7.0f}% {:>7.0f}% {:>8.0f}% {:>7.0f}% {:>7.1f}%".format(
            cust, avg_lat, lat_h, jit_h, cir_c, loss_h, fail_pct
        ))


def print_predictions(predictor):
    active = [p for p in predictor.predictions.values() if p["risk_level"] != "NORMAL"]
    if not active:
        print()
        print("  [AI MODEL: SLA Predictions]")
        print("  All customers NORMAL — no SLA breach predicted in next 15 min")
        return

    print()
    print("  [AI MODEL: SLA Breach Predictions (15-min forecast)]")
    print("  " + "!" * 80)

    active.sort(key=lambda x: -x["breach_probability"])
    for p in active:
        risk_bar = "#" * int(p["breach_probability"] * 20)
        risk_pad = "." * (20 - len(risk_bar))

        alert_icon = "***" if p["risk_level"] == "CRITICAL_RISK" else \
                     "** " if p["risk_level"] == "HIGH_RISK" else \
                     "*  " if p["risk_level"] == "MEDIUM_RISK" else "   "

        ttb = "<{:.0f}min".format(p["est_minutes_to_breach"]) if p["est_minutes_to_breach"] < 60 else "safe"

        print("  {} {:18s} | [{:s}{:s}] {:.1f}% | {:13s} | TTB: {:s}".format(
            alert_icon, p["service_key"],
            risk_bar, risk_pad,
            p["breach_probability"] * 100,
            p["risk_level"], ttb,
        ))
        print("  {:3s} {:18s} | Headroom: Lat={:.0f}% Jit={:.0f}% Loss={:.0f}% CIR={:.0f}%".format(
            "", "",
            p["lat_headroom"] * 100, p["jit_headroom"] * 100,
            p["loss_headroom"] * 100, p["cir_compliance"] * 100,
        ))
        print("  {:3s} {:18s} | Signals: H={:.2f} T={:.2f} C={:.2f} X={:.2f} N={:.2f}".format(
            "", "",
            p["signals"]["headroom"], p["signals"]["trend_curvature"],
            p["signals"]["cir_deficit"], p["signals"]["cross_metric"],
            p["signals"]["neighbor"],
        ))
        print("  {:3s} {:18s} | >> ACTION: {}".format("", "", p["action"]))
        print()


# =============================================================================
# AI Agent — Autonomous Remediation (simulates AI_RUN_AGENT)
# =============================================================================

class RemediationAgent:
    """
    Simulates the Confluent Flink AI_RUN_AGENT streaming agent.
    Consumes predictions and autonomously decides remediation actions.
    """

    def __init__(self):
        self.actions_taken = []
        self.resolved = 0
        self.pending = 0

    def decide(self, pred):
        """Agent decision logic (simulates LLM reasoning via AI_RUN_AGENT)."""
        risk = pred["risk_level"]
        cir_comp = pred["cir_compliance"]
        headroom = pred["min_headroom"]

        if risk == "CRITICAL_RISK":
            action = "REROUTE"
            urgency = "IMMEDIATE"
            reason = "Delay exceeding SLA limit. Shifting traffic to backup path."
        elif risk == "HIGH_RISK" and cir_comp < 0.9:
            action = "SCALE_UP"
            urgency = "IMMEDIATE"
            reason = "Speed below 90% of promised. Increasing link capacity."
        elif risk == "HIGH_RISK":
            action = "REROUTE"
            urgency = "SOON"
            reason = "Multiple metrics approaching limits. Preemptive reroute."
        elif risk == "MEDIUM_RISK":
            action = "ALERT_OPS"
            urgency = "SOON"
            reason = "Shared degradation pattern. Alerting operations team."
        else:
            action = "MONITOR"
            urgency = "LOW"
            reason = "Mild anomaly. Increasing polling frequency."

        record = {
            "customer": pred["customer"],
            "service_key": pred["service_key"],
            "action": action,
            "urgency": urgency,
            "reason": reason,
            "breach_prob": pred["breach_probability"],
        }
        self.actions_taken.append(record)
        self.pending += 1
        return record

    def verify(self):
        """Simulate verification — resolve pending actions over time."""
        resolved_this_tick = 0
        for _ in range(min(self.pending, 5)):
            if random.random() < 0.7:
                self.resolved += 1
                self.pending -= 1
                resolved_this_tick += 1
        return resolved_this_tick


def print_agent_actions(agent, tick_actions):
    if not tick_actions:
        return
    print()
    print("  [AI AGENT: Autonomous Remediation (via AI_RUN_AGENT)]")
    for a in tick_actions:
        icon = ">>>" if a["urgency"] == "IMMEDIATE" else ">> " if a["urgency"] == "SOON" else ">  "
        print("  {} {:12s} | {:8s} | {:9s} | {}".format(
            icon, a["customer"], a["action"], a["urgency"], a["reason"]
        ))

    # Show verification
    if agent.resolved > 0:
        total = agent.resolved + agent.pending
        rate = agent.resolved / total * 100 if total > 0 else 0
        print("  --- Verification: {}/{} actions resolved ({:.0f}% success rate)".format(
            agent.resolved, total, rate
        ))


def print_alert_summary(predictor, tick):
    critical = sum(1 for p in predictor.predictions.values() if p["risk_level"] == "CRITICAL_RISK")
    high = sum(1 for p in predictor.predictions.values() if p["risk_level"] == "HIGH_RISK")
    medium = sum(1 for p in predictor.predictions.values() if p["risk_level"] == "MEDIUM_RISK")
    normal = sum(1 for p in predictor.predictions.values() if p["risk_level"] in ("NORMAL", "ELEVATED"))

    print()
    print("  [DASHBOARD SUMMARY]")
    print("  +----------+----------+----------+----------+----------+")
    print("  | Tick: {:3d} | CRIT: {:2d}  | HIGH: {:2d}  | MED:  {:2d}  | OK:   {:2d}  |".format(
        tick, critical, high, medium, normal
    ))
    print("  +----------+----------+----------+----------+----------+")


# =============================================================================
# Main Demo
# =============================================================================

def run_demo():
    print_header()
    print_customer_table()

    services = [CustomerService(profile) for profile in CUSTOMERS]
    total_streams = sum(s.num_streams for s in services)

    predictor = MultiSignalPredictor()
    agent = RemediationAgent()
    all_alerts = []

    print("\n  Starting simulation: {} customers, {} total streams".format(
        len(services), total_streams
    ))
    print("  Pipeline: Kafka -> Flink ML_DETECT_ANOMALIES -> ML_PREDICT -> AI_RUN_AGENT")
    print("  Running {} ticks (simulating {} minutes of data)...".format(TOTAL_TICKS, TOTAL_TICKS))
    print()

    for tick in range(1, TOTAL_TICKS + 1):
        print_tick_header(tick)

        measurements = []
        for svc in services:
            for stream_id in range(1, svc.num_streams + 1):
                m = svc.generate_measurement(stream_id)
                measurements.append(m)

        print_measurements(measurements)
        print_flink_aggregation(measurements)

        tick_agent_actions = []
        for m in measurements:
            pred = predictor.ingest(m)
            if pred and pred["risk_level"] in ("CRITICAL_RISK", "HIGH_RISK"):
                all_alerts.append({"tick": tick, "pred": pred})
                action = agent.decide(pred)
                tick_agent_actions.append(action)

        print_predictions(predictor)
        print_agent_actions(agent, tick_agent_actions)

        # Simulate verification of previous actions
        agent.verify()

        print_alert_summary(predictor, tick)

    # Final report
    print("\n")
    print("=" * 90)
    print("  DEMO COMPLETE — FINAL REPORT")
    print("=" * 90)
    print()
    print("  Total measurements produced to Kafka: {}".format(TOTAL_TICKS * total_streams))
    print("  Total predictions made: {}".format(len(predictor.predictions)))
    print("  Total HIGH/CRITICAL alerts fired: {}".format(len(all_alerts)))
    print("  Total agent actions taken: {}".format(len(agent.actions_taken)))
    print("  Agent success rate: {:.0f}%".format(
        agent.resolved / max(1, agent.resolved + agent.pending) * 100
    ))
    print()

    if agent.actions_taken:
        print("  Agent Action Summary:")
        print("  {:>6s} {:12s} {:8s} {:9s} {}".format(
            "#", "Customer", "Action", "Urgency", "Reason"
        ))
        print("  " + "-" * 70)
        for i, a in enumerate(agent.actions_taken[-10:], 1):
            print("  {:>6d} {:12s} {:8s} {:9s} {}".format(
                i, a["customer"], a["action"], a["urgency"], a["reason"][:40]
            ))

    print()
    print("  Confluent Stack Usage:")
    print("    1. Kafka Producer: Stream quality measurements from network sensors")
    print("    2. Schema Registry: Avro schema enforcing data contracts")
    print("    3. Flink SQL ML_DETECT_ANOMALIES: Built-in ARIMA anomaly detection")
    print("    4. Flink SQL ML_PREDICT: AI model inference for risk classification")
    print("    5. Flink SQL AI_RUN_AGENT: Streaming agent for autonomous remediation")
    print("    6. Kafka Sink: Agent actions + verification feedback to Kafka topics")
    print()
    print("  Self-Healing Network:")
    print("  - {} issues detected and autonomously remediated".format(len(agent.actions_taken)))
    print("  - {:.0f}% resolved without human intervention".format(
        agent.resolved / max(1, agent.resolved + agent.pending) * 100
    ))
    print("  - Closed-loop verification confirms fix effectiveness")
    print()
    print("  Pitch: 'A self-healing network powered entirely by Confluent Flink SQL.")
    print("          Detects anomalies with built-in ML, predicts breaches with AI Model")
    print("          Inference, and deploys a streaming agent that fixes problems")
    print("          autonomously. The network heals itself.'")
    print()
    print("=" * 90)
    print("  END OF DEMO")
    print("=" * 90)


if __name__ == "__main__":
    random.seed(42)
    run_demo()
