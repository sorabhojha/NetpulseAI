# NetPulse AI — Hackathon Pitch Deck Outline

## Slide 1: Title
**NetPulse AI — Predict SLA Breaches Before They Happen**
- Real-time network quality intelligence powered by streaming OAM data
- Team: Bhadrinath
- AI Day 2026 Bangalore

---

## Slide 2: The Problem (30 seconds)

### Telecom SLA Monitoring is Broken

| Today's Reality | Impact |
|---|---|
| Threshold alerts fire AFTER the breach | Penalties already incurred |
| Manual correlation of 1000s of metrics | NOC teams overwhelmed |
| Post-mortem analysis only | No prevention, only reaction |
| Static thresholds miss gradual degradation | Silent failures compound |

**Cost:** Global telcos pay $X billion/year in SLA penalties
(cite: MEF, TM Forum reports on SLA compliance costs)

---

## Slide 3: Our Solution (30 seconds)

### NetPulse AI = Streaming OAM + Flink + AI

> "Predict SLA violations **15 minutes before** they happen"

Three innovations:
1. **Stream OAM results in real-time** (not batch polling) via Confluent Kafka
2. **Flink SQL anomaly detection** — z-score baseline comparison, zero code
3. **ML model forecasts breaches** using learned degradation patterns

**Result:** NOC gets 15-minute early warning → proactive rerouting → penalty avoided

---

## Slide 4: Architecture (60 seconds)

```
[OAM Probes] → [Kafka + Schema Registry] → [Flink SQL] → [AI Model] → [Dashboard + Alerts]
     ↓                    ↓                       ↓              ↓
  Y.1564            Avro schemas          Windowed aggs    Breach probability
  TWAMP           Stream Governance       Anomaly scores   Risk classification
  CFM                                     Trend detection  Recommended actions
```

### Confluent Features Used:
- **Kafka Producer** with Avro serialization
- **Schema Registry** for data contracts (Stream Governance)
- **Flink SQL** for real-time windowed aggregation + anomaly scoring
- **Flink AI Model Inference** for ML prediction (bonus!)

---

## Slide 5: Live Demo — Data Flowing (60 seconds)

Show terminal:
```bash
python src/oam_simulator.py --dry-run
```

Key points:
- 5 services × 3 streams = 15 Y.1564 measurements/second
- 10 TWAMP sessions with RTT measurements
- CFM connectivity events (CC, RDI, AIS)
- Notice: services transition NORMAL → DEGRADING → CRITICAL

---

## Slide 6: Live Demo — Flink SQL (60 seconds)

Show the Flink SQL statements running:
1. Source tables with Avro deserialization
2. 1-minute tumbling window aggregation
3. 10-minute sliding baseline
4. Z-score anomaly detection
5. SLA prediction with risk classification

**Key selling point:** Zero-code stream processing with SQL!

---

## Slide 7: Live Demo — AI Prediction (90 seconds)

Show the Streamlit dashboard:
- Risk gauges per service (green → yellow → red)
- Real-time latency chart showing degradation
- Alert feed: "SVC-003 HIGH_RISK — SLA breach likely in <15 min"
- Recommended action: "REROUTE_TRAFFIC"

**The money shot:** Watch a service go from NORMAL → prediction fires at ELEVATED → 
NOC acts → service recovers (breach PREVENTED)

---

## Slide 8: AI Model Details (30 seconds)

| Aspect | Detail |
|---|---|
| Algorithm | Gradient Boosted Classifier |
| Training Data | 1000 synthetic OAM scenarios |
| Features | 15 windowed metrics (latency stats, trends, headroom) |
| Target | SLA breach in next 15 minutes |
| Performance | ROC AUC > 0.95 |
| Inference | <5ms per prediction |
| Integration | Flink AI Model Inference (ONNX) |

---

## Slide 9: Business Impact (30 seconds)

### Why This Matters

| Metric | Without NetPulse | With NetPulse |
|---|---|---|
| SLA breach detection | After the fact | 15 min ahead |
| NOC alert noise | 1000s of threshold alarms | 5-10 smart predictions |
| Penalty costs | $X million/year | 60-80% reduction |
| MTTR | Hours (manual correlation) | Minutes (automated root-cause) |
| Customer satisfaction | Reactive | Proactive SLA assurance |

---

## Slide 10: Future Vision (20 seconds)

- **Closed-loop automation:** Prediction → automatic traffic rerouting (no human needed)
- **Multi-domain correlation:** Combine Y.1564 + TWAMP + CFM for root-cause AI
- **Edge AI:** Run inference at network edge for <1ms decision making
- **Digital Twin:** Simulate "what-if" scenarios before changes

---

## Slide 11: Summary

### NetPulse AI

✓ Real-time streaming of network OAM data via Confluent Kafka  
✓ Schema-governed data contracts (Avro + Schema Registry)  
✓ Zero-code Flink SQL for anomaly detection  
✓ AI-powered 15-minute SLA breach prediction  
✓ Actionable alerts with recommended remediation  

**One sentence:** "We turn reactive network monitoring into predictive SLA intelligence using Confluent streaming and AI."

---

## Demo Commands (for reference during presentation)

```bash
# Terminal 1: Start infrastructure
docker-compose up -d

# Terminal 2: Run OAM simulator
cd src && python oam_simulator.py

# Terminal 3: Run AI predictor
cd src && python sla_predictor.py

# Terminal 4: Launch dashboard
streamlit run dashboard/app.py

# Confluent Cloud Flink SQL
# Submit flink-sql/01_create_sources.sql through 04_sla_predictions.sql
```
