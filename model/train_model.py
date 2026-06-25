"""
Train the SLA Violation Prediction Model.

Uses a Gradient Boosted Classifier (lightweight, fast inference) trained on
synthetic OAM time-series features to predict SLA breaches 15 minutes ahead.

Model outputs: probability of SLA breach in next 15 minutes.
"""

import json
from pathlib import Path

import joblib
import numpy as np
import pandas as pd
from sklearn.ensemble import GradientBoostingClassifier
from sklearn.metrics import (
    classification_report,
    precision_recall_curve,
    roc_auc_score,
)
from sklearn.model_selection import StratifiedKFold, cross_val_score, train_test_split
from sklearn.preprocessing import StandardScaler

from synthetic_data import generate_training_dataset

MODEL_DIR = Path(__file__).parent
FEATURE_COLUMNS = [
    "avg_latency_us",
    "max_latency_us",
    "min_latency_us",
    "std_latency_us",
    "trend_latency",
    "avg_jitter_us",
    "max_jitter_us",
    "std_jitter_us",
    "avg_loss_ratio",
    "max_loss_ratio",
    "avg_throughput_kbps",
    "min_throughput_kbps",
    "throughput_drop_pct",
    "latency_headroom",
    "latency_acceleration",
]


def train():
    """Train and save the SLA prediction model."""
    print("=" * 60)
    print("NetPulse AI — SLA Prediction Model Training")
    print("=" * 60)

    # Generate or load training data
    data_path = MODEL_DIR / "training_data.csv"
    if data_path.exists():
        print(f"\nLoading existing data from {data_path}")
        df = pd.read_csv(data_path)
    else:
        print("\nGenerating synthetic training data (1000 scenarios)...")
        df = generate_training_dataset(n_scenarios=1000)
        df.to_csv(data_path, index=False)

    print(f"Dataset: {len(df)} samples, breach_ratio={df['breach_in_15min'].mean():.3f}")

    X = df[FEATURE_COLUMNS].values
    y = df["breach_in_15min"].values

    # Train/test split
    X_train, X_test, y_train, y_test = train_test_split(
        X, y, test_size=0.2, random_state=42, stratify=y
    )

    # Scale features
    scaler = StandardScaler()
    X_train_scaled = scaler.fit_transform(X_train)
    X_test_scaled = scaler.transform(X_test)

    # Train Gradient Boosted Classifier
    print("\nTraining GradientBoostingClassifier...")
    model = GradientBoostingClassifier(
        n_estimators=200,
        max_depth=5,
        learning_rate=0.1,
        subsample=0.8,
        min_samples_leaf=10,
        random_state=42,
    )
    model.fit(X_train_scaled, y_train)

    # Evaluate
    y_pred = model.predict(X_test_scaled)
    y_prob = model.predict_proba(X_test_scaled)[:, 1]

    print("\n" + "=" * 60)
    print("EVALUATION RESULTS")
    print("=" * 60)
    print(classification_report(y_test, y_pred, target_names=["NO_BREACH", "BREACH"]))
    print(f"ROC AUC: {roc_auc_score(y_test, y_prob):.4f}")

    # Cross-validation
    cv = StratifiedKFold(n_splits=5, shuffle=True, random_state=42)
    cv_scores = cross_val_score(model, X_train_scaled, y_train, cv=cv, scoring="roc_auc")
    print(f"5-Fold CV AUC: {cv_scores.mean():.4f} (+/- {cv_scores.std():.4f})")

    # Feature importance
    print("\nFeature Importance (top 10):")
    importance = sorted(
        zip(FEATURE_COLUMNS, model.feature_importances_), key=lambda x: -x[1]
    )
    for feat, imp in importance[:10]:
        bar = "█" * int(imp * 50)
        print(f"  {feat:30s} {imp:.4f} {bar}")

    # Find optimal threshold for alerting
    precision, recall, thresholds = precision_recall_curve(y_test, y_prob)
    f1_scores = 2 * precision * recall / (precision + recall + 1e-8)
    optimal_idx = np.argmax(f1_scores)
    optimal_threshold = thresholds[optimal_idx] if optimal_idx < len(thresholds) else 0.5
    print(f"\nOptimal alert threshold: {optimal_threshold:.3f}")
    print(f"  Precision at threshold: {precision[optimal_idx]:.3f}")
    print(f"  Recall at threshold: {recall[optimal_idx]:.3f}")

    # Save artifacts
    joblib.dump(model, MODEL_DIR / "model.pkl")
    joblib.dump(scaler, MODEL_DIR / "scaler.pkl")

    metadata = {
        "model_type": "GradientBoostingClassifier",
        "features": FEATURE_COLUMNS,
        "optimal_threshold": float(optimal_threshold),
        "roc_auc": float(roc_auc_score(y_test, y_prob)),
        "cv_auc_mean": float(cv_scores.mean()),
        "training_samples": int(len(X_train)),
        "test_samples": int(len(X_test)),
        "breach_ratio": float(df["breach_in_15min"].mean()),
    }
    with open(MODEL_DIR / "model_metadata.json", "w") as f:
        json.dump(metadata, f, indent=2)

    print(f"\nModel saved to: {MODEL_DIR / 'model.pkl'}")
    print(f"Scaler saved to: {MODEL_DIR / 'scaler.pkl'}")
    print(f"Metadata saved to: {MODEL_DIR / 'model_metadata.json'}")
    print("\n✓ Training complete!")


if __name__ == "__main__":
    train()
