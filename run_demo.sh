#!/bin/bash
# =============================================================================
# NetPulse AI — Quick Demo Launcher
# Runs the full pipeline locally (without Kafka) for hackathon presentation
# =============================================================================

set -e

SCRIPT_DIR="$(cd "$(dirname "$0")" && pwd)"
cd "$SCRIPT_DIR"

echo "========================================"
echo "  NetPulse AI — Quick Demo"
echo "  AI Day 2026 Bangalore"
echo "========================================"
echo ""

# Check Python
if ! command -v python3 &> /dev/null; then
    echo "ERROR: Python 3 not found. Install Python 3.10+"
    exit 1
fi

# Install dependencies
echo "[1/4] Installing dependencies..."
python3 -m pip install -q -r requirements.txt 2>/dev/null || pip3 install -q -r requirements.txt 2>/dev/null || echo "  [WARN] pip not available, trying standalone demo (no deps needed)"

# Generate training data & train model
echo "[2/4] Training AI model on synthetic data..."
cd model
if python3 -c "import sklearn" 2>/dev/null; then
    python3 synthetic_data.py
    python3 train_model.py
    cd ..
    echo ""
    echo "[3/4] Model trained successfully!"
    echo ""
else
    cd ..
    echo "  [INFO] scikit-learn not installed. Falling back to standalone demo."
    echo ""
    echo "[3/4] Running standalone demo (no ML dependencies needed)..."
    echo ""
    python3 demo_standalone.py
    exit 0
fi

# Offer options
echo "Choose demo mode:"
echo "  1) Terminal UI (OAM Simulator + AI Predictor)"
echo "  2) Streamlit Dashboard (web browser)"
echo "  3) Both (requires tmux)"
echo ""
read -p "Selection [1/2/3]: " choice

case $choice in
    1)
        echo "[4/4] Starting terminal demo..."
        cd src
        python3 sla_predictor.py
        ;;
    2)
        echo "[4/4] Starting Streamlit dashboard..."
        streamlit run dashboard/app.py --server.port 8501 --server.headless true
        ;;
    3)
        if ! command -v tmux &> /dev/null; then
            echo "ERROR: tmux not found. Run options 1 or 2 separately."
            exit 1
        fi
        echo "[4/4] Starting both in tmux..."
        tmux new-session -d -s netpulse "cd $SCRIPT_DIR/src && python3 sla_predictor.py"
        tmux split-window -h "cd $SCRIPT_DIR && streamlit run dashboard/app.py --server.port 8501 --server.headless true"
        tmux attach -t netpulse
        ;;
    *)
        echo "Invalid choice. Starting terminal demo..."
        cd src
        python3 sla_predictor.py
        ;;
esac
