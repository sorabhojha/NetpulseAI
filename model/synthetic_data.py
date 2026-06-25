"""
Generate synthetic OAM time-series data for training the SLA prediction model.

Creates labeled datasets where:
- Features: windowed OAM metrics (last 10 minutes of 1-min aggregates)
- Label: whether an SLA breach occurs in the next 15 minutes

Patterns modeled:
1. Normal operation (steady state with natural variance)
2. Gradual degradation leading to breach
3. Sudden spike causing breach
4. Near-miss (degradation followed by recovery)
"""

import numpy as np
import pandas as pd
from pathlib import Path


def generate_normal_series(n_windows: int = 60) -> dict:
    """Generate a normal, healthy service time-series."""
    base_latency = np.random.uniform(200, 1500)
    base_jitter = np.random.uniform(10, 80)
    sla_limit = base_latency * 3

    latency = base_latency + np.random.normal(0, base_latency * 0.05, n_windows)
    jitter = base_jitter + np.random.normal(0, base_jitter * 0.1, n_windows)
    loss = np.abs(np.random.normal(0, 0.0005, n_windows))
    throughput = np.random.uniform(90000, 100000, n_windows)

    return {
        "latency_us": latency,
        "jitter_us": jitter,
        "frame_loss_ratio": loss,
        "throughput_kbps": throughput,
        "sla_max_latency_us": np.full(n_windows, sla_limit),
        "breach_in_15min": np.zeros(n_windows, dtype=int),
    }


def generate_gradual_degradation(n_windows: int = 60, breach_at: int = 45) -> dict:
    """Generate a gradual degradation pattern leading to SLA breach."""
    base_latency = np.random.uniform(300, 1000)
    base_jitter = np.random.uniform(20, 60)
    sla_limit = base_latency * 2.5

    latency = np.zeros(n_windows)
    for i in range(n_windows):
        if i < breach_at - 20:
            factor = 1.0
        else:
            progress = (i - (breach_at - 20)) / 20
            factor = 1.0 + progress * 2.0
        latency[i] = base_latency * factor + np.random.normal(0, base_latency * 0.05)

    jitter = base_jitter * (latency / base_latency) + np.random.normal(0, 5, n_windows)
    loss = np.clip(0.0001 * (latency / base_latency) ** 2, 0, 0.5)
    throughput = 95000 / (latency / base_latency)

    breach_label = np.zeros(n_windows, dtype=int)
    for i in range(max(0, breach_at - 15), breach_at):
        breach_label[i] = 1

    return {
        "latency_us": latency,
        "jitter_us": np.abs(jitter),
        "frame_loss_ratio": loss,
        "throughput_kbps": throughput,
        "sla_max_latency_us": np.full(n_windows, sla_limit),
        "breach_in_15min": breach_label,
    }


def generate_sudden_spike(n_windows: int = 60, spike_at: int = 40) -> dict:
    """Generate a sudden spike pattern (route flap, micro-loop)."""
    base_latency = np.random.uniform(400, 1200)
    sla_limit = base_latency * 2.5

    latency = base_latency + np.random.normal(0, base_latency * 0.03, n_windows)
    spike_magnitude = np.random.uniform(3, 8)
    latency[spike_at:spike_at + 5] *= spike_magnitude

    jitter = np.abs(np.diff(np.concatenate([[latency[0]], latency]))) + 10
    loss = np.where(latency > sla_limit, np.random.uniform(0.01, 0.05), 0.0001)
    throughput = 95000 / np.clip(latency / base_latency, 1, 10)

    breach_label = np.zeros(n_windows, dtype=int)
    breach_label[max(0, spike_at - 2):spike_at] = 1

    return {
        "latency_us": latency,
        "jitter_us": jitter,
        "frame_loss_ratio": loss,
        "throughput_kbps": throughput,
        "sla_max_latency_us": np.full(n_windows, sla_limit),
        "breach_in_15min": breach_label,
    }


def generate_near_miss(n_windows: int = 60) -> dict:
    """Generate degradation that recovers before breach (near-miss)."""
    base_latency = np.random.uniform(300, 1000)
    sla_limit = base_latency * 3.0

    latency = np.zeros(n_windows)
    peak = random_peak = np.random.randint(25, 40)
    for i in range(n_windows):
        if i < peak - 10:
            factor = 1.0 + (i / (peak - 10)) * 1.5
        elif i < peak:
            factor = 2.5 - ((i - (peak - 10)) / 10) * 0.5
        else:
            factor = max(1.0, 2.0 * np.exp(-0.1 * (i - peak)))
        latency[i] = base_latency * factor + np.random.normal(0, base_latency * 0.03)

    jitter = np.abs(np.random.normal(30, 10, n_windows)) * (latency / base_latency)
    loss = np.clip(0.0001 * (latency / base_latency), 0, 0.008)
    throughput = 95000 / np.clip(latency / base_latency, 1, 5)

    return {
        "latency_us": latency,
        "jitter_us": jitter,
        "frame_loss_ratio": loss,
        "throughput_kbps": throughput,
        "sla_max_latency_us": np.full(n_windows, sla_limit),
        "breach_in_15min": np.zeros(n_windows, dtype=int),
    }


def create_features_from_window(series: dict, window_size: int = 10) -> pd.DataFrame:
    """
    Create feature vectors from sliding windows over the time-series.

    Each sample uses the last `window_size` minutes of data to predict
    whether an SLA breach occurs in the next 15 minutes.
    """
    n = len(series["latency_us"])
    records = []

    for i in range(window_size, n):
        window_latency = series["latency_us"][i - window_size:i]
        window_jitter = series["jitter_us"][i - window_size:i]
        window_loss = series["frame_loss_ratio"][i - window_size:i]
        window_throughput = series["throughput_kbps"][i - window_size:i]
        sla_limit = series["sla_max_latency_us"][i]

        features = {
            "avg_latency_us": np.mean(window_latency),
            "max_latency_us": np.max(window_latency),
            "min_latency_us": np.min(window_latency),
            "std_latency_us": np.std(window_latency),
            "trend_latency": np.polyfit(range(window_size), window_latency, 1)[0],
            "avg_jitter_us": np.mean(window_jitter),
            "max_jitter_us": np.max(window_jitter),
            "std_jitter_us": np.std(window_jitter),
            "avg_loss_ratio": np.mean(window_loss),
            "max_loss_ratio": np.max(window_loss),
            "avg_throughput_kbps": np.mean(window_throughput),
            "min_throughput_kbps": np.min(window_throughput),
            "throughput_drop_pct": 1.0 - (np.min(window_throughput) / np.max(window_throughput)),
            "latency_headroom": 1.0 - (np.mean(window_latency) / sla_limit),
            "latency_acceleration": (
                np.mean(window_latency[-3:]) - np.mean(window_latency[:3])
            ) / np.mean(window_latency[:3]),
            "breach_in_15min": series["breach_in_15min"][i],
        }
        records.append(features)

    return pd.DataFrame(records)


def generate_training_dataset(n_scenarios: int = 500) -> pd.DataFrame:
    """Generate a full training dataset with balanced classes."""
    all_dfs = []
    generators = [
        (generate_normal_series, 0.35),
        (generate_gradual_degradation, 0.30),
        (generate_sudden_spike, 0.20),
        (generate_near_miss, 0.15),
    ]

    for gen_func, weight in generators:
        n = int(n_scenarios * weight)
        for _ in range(n):
            series = gen_func()
            df = create_features_from_window(series)
            all_dfs.append(df)

    dataset = pd.concat(all_dfs, ignore_index=True)
    dataset = dataset.sample(frac=1, random_state=42).reset_index(drop=True)
    return dataset


if __name__ == "__main__":
    print("Generating synthetic OAM training data...")
    dataset = generate_training_dataset(n_scenarios=1000)
    output_path = Path(__file__).parent / "training_data.csv"
    dataset.to_csv(output_path, index=False)
    print(f"Dataset shape: {dataset.shape}")
    print(f"Breach ratio: {dataset['breach_in_15min'].mean():.3f}")
    print(f"Saved to: {output_path}")
