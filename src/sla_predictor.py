"""
SLA Prediction Service — Real-time inference on streaming OAM data.

Consumes windowed aggregates from Kafka, runs the trained model,
and produces SLA predictions back to a Kafka topic.

Can also run standalone for demo purposes (consuming from simulator directly).
"""

import json
import time
from collections import defaultdict, deque
from datetime import datetime, timezone
from pathlib import Path

import joblib
import numpy as np
from rich.console import Console
from rich.live import Live
from rich.panel import Panel
from rich.table import Table

console = Console()

MODEL_DIR = Path(__file__).parent.parent / "model"
WINDOW_SIZE = 10  # 10 one-minute windows = 10 minutes of history


class SlaPredictor:
    """Real-time SLA breach prediction using trained ML model."""

    def __init__(self):
        self.model = joblib.load(MODEL_DIR / "model.pkl")
        self.scaler = joblib.load(MODEL_DIR / "scaler.pkl")
        with open(MODEL_DIR / "model_metadata.json") as f:
            self.metadata = json.load(f)
        self.threshold = self.metadata["optimal_threshold"]
        self.feature_names = self.metadata["features"]

        self.service_history: dict[str, deque] = defaultdict(
            lambda: deque(maxlen=WINDOW_SIZE)
        )
        self.predictions: dict[str, dict] = {}

    def ingest_measurement(self, record: dict) -> dict | None:
        """
        Ingest a Y.1564 measurement and return a prediction if enough history.

        Args:
            record: A Y.1564 result record from the simulator/Kafka

        Returns:
            Prediction dict if enough history, None otherwise
        """
        service_key = f"{record['service_id']}-stream{record['stream_id']}"
        sla_limit = record["acceptance_criteria"]["max_latency_us"]

        measurement = {
            "latency_us": record["metrics"]["latency_us"],
            "jitter_us": record["metrics"]["jitter_us"],
            "frame_loss_ratio": record["metrics"]["frame_loss_ratio"],
            "throughput_kbps": record["metrics"]["throughput_kbps"],
            "sla_max_latency_us": sla_limit,
            "timestamp": record["timestamp"],
        }
        self.service_history[service_key].append(measurement)

        history = self.service_history[service_key]
        if len(history) < WINDOW_SIZE:
            return None

        return self._predict(service_key, list(history), sla_limit)

    def _predict(self, service_key: str, history: list, sla_limit: float) -> dict:
        """Run model inference on a window of measurements."""
        latencies = [m["latency_us"] for m in history]
        jitters = [m["jitter_us"] for m in history]
        losses = [m["frame_loss_ratio"] for m in history]
        throughputs = [m["throughput_kbps"] for m in history]

        features = {
            "avg_latency_us": np.mean(latencies),
            "max_latency_us": np.max(latencies),
            "min_latency_us": np.min(latencies),
            "std_latency_us": np.std(latencies),
            "trend_latency": np.polyfit(range(len(latencies)), latencies, 1)[0],
            "avg_jitter_us": np.mean(jitters),
            "max_jitter_us": np.max(jitters),
            "std_jitter_us": np.std(jitters),
            "avg_loss_ratio": np.mean(losses),
            "max_loss_ratio": np.max(losses),
            "avg_throughput_kbps": np.mean(throughputs),
            "min_throughput_kbps": np.min(throughputs),
            "throughput_drop_pct": 1.0 - (min(throughputs) / max(throughputs)) if max(throughputs) > 0 else 0,
            "latency_headroom": 1.0 - (np.mean(latencies) / sla_limit),
            "latency_acceleration": (
                (np.mean(latencies[-3:]) - np.mean(latencies[:3]))
                / np.mean(latencies[:3])
            ) if np.mean(latencies[:3]) > 0 else 0,
        }

        feature_vector = np.array([[features[f] for f in self.feature_names]])
        feature_scaled = self.scaler.transform(feature_vector)

        breach_probability = self.model.predict_proba(feature_scaled)[0][1]

        risk_level = "NORMAL"
        if breach_probability >= 0.9:
            risk_level = "CRITICAL_RISK"
        elif breach_probability >= self.threshold:
            risk_level = "HIGH_RISK"
        elif breach_probability >= self.threshold * 0.7:
            risk_level = "MEDIUM_RISK"
        elif breach_probability >= self.threshold * 0.4:
            risk_level = "ELEVATED"

        prediction = {
            "service_key": service_key,
            "timestamp": datetime.now(timezone.utc).isoformat(),
            "breach_probability": round(float(breach_probability), 4),
            "risk_level": risk_level,
            "threshold": self.threshold,
            "current_latency_us": latencies[-1],
            "avg_latency_us": float(np.mean(latencies)),
            "latency_headroom": features["latency_headroom"],
            "latency_trend": features["trend_latency"],
            "recommended_action": self._get_action(risk_level),
        }

        self.predictions[service_key] = prediction
        return prediction

    def _get_action(self, risk_level: str) -> str:
        actions = {
            "CRITICAL_RISK": "ESCALATE: Reroute traffic immediately",
            "HIGH_RISK": "ALERT NOC: SLA breach likely in <15 min",
            "MEDIUM_RISK": "MONITOR: Increased observation recommended",
            "ELEVATED": "NOTE: Slight degradation detected",
            "NORMAL": "No action required",
        }
        return actions.get(risk_level, "No action required")


def create_prediction_display(predictor: SlaPredictor) -> Panel:
    """Create a rich display of current predictions."""
    table = Table(title="SLA Predictions (15-min ahead)")
    table.add_column("Service", style="cyan", width=20)
    table.add_column("Risk", width=15)
    table.add_column("Breach Prob", justify="right", width=12)
    table.add_column("Headroom", justify="right", width=10)
    table.add_column("Latency (µs)", justify="right", width=12)
    table.add_column("Action", width=35)

    risk_styles = {
        "CRITICAL_RISK": "bold red",
        "HIGH_RISK": "red",
        "MEDIUM_RISK": "yellow",
        "ELEVATED": "dark_orange",
        "NORMAL": "green",
    }

    for key, pred in sorted(predictor.predictions.items()):
        style = risk_styles.get(pred["risk_level"], "white")
        table.add_row(
            pred["service_key"],
            f"[{style}]{pred['risk_level']}[/]",
            f"{pred['breach_probability']:.3f}",
            f"{pred['latency_headroom']:.2f}",
            f"{pred['current_latency_us']:.0f}",
            pred["recommended_action"],
        )

    return Panel(table, title="[bold]NetPulse AI — Real-Time SLA Predictor[/]")


def run_standalone_demo():
    """Run predictor in standalone mode with simulated data for demo."""
    import sys
    sys.path.insert(0, str(Path(__file__).parent))
    from oam_simulator import OamSimulator
    from config import TOPICS

    console.print("[bold green]NetPulse AI — SLA Predictor (Standalone Demo)[/]")
    console.print(f"  Model: {MODEL_DIR / 'model.pkl'}")
    console.print(f"  Threshold: loading...")

    predictor = SlaPredictor()
    console.print(f"  Threshold: {predictor.threshold:.3f}")
    console.print(f"  Window size: {WINDOW_SIZE} minutes")
    console.print()

    simulator = OamSimulator()
    tick = 0

    try:
        with Live(
            create_prediction_display(predictor), refresh_per_second=1, console=console
        ) as live:
            for topic, record in simulator.stream():
                if topic == "__TICK__":
                    tick += 1
                    live.update(create_prediction_display(predictor))
                    time.sleep(0.5)
                    continue

                if topic == TOPICS.y1564_results:
                    predictor.ingest_measurement(record)

    except KeyboardInterrupt:
        console.print("\n[yellow]Predictor stopped.[/]")

        # Print final summary
        console.print("\n[bold]Final Prediction Summary:[/]")
        for key, pred in sorted(predictor.predictions.items()):
            if pred["risk_level"] != "NORMAL":
                console.print(
                    f"  {key}: {pred['risk_level']} "
                    f"(p={pred['breach_probability']:.3f})"
                )


if __name__ == "__main__":
    run_standalone_demo()
