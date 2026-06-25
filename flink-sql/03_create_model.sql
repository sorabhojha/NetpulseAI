-- =============================================================================
-- NetPulse AI — AI Model Registration (Flink AI Model Inference)
-- Registers a managed LLM for SLA risk assessment
-- This gives BONUS POINTS for Prize 2 (Most Flink-Driven)
-- =============================================================================

-- Register a managed AI model for SLA breach risk classification.
-- The model takes anomaly context as input and returns a risk assessment
-- with recommended action.

CREATE MODEL sla_risk_model
INPUT (anomaly_context STRING)
OUTPUT (risk_assessment STRING)
WITH (
    'provider' = 'confluent',
    'task' = 'text_generation',
    'confluent.model' = 'microsoft/Phi-3.5-mini-instruct'
);


-- Run the model on detected anomalies to classify risk level
-- and generate human-readable recommendations

CREATE TABLE sla_predictions WITH (
    'connector' = 'kafka',
    'topic' = 'quality.sla.predictions',
    'value.format' = 'json'
) AS
SELECT
    service_id,
    stream_id,
    `timestamp` AS prediction_time,
    delay_ms,
    delay_anomaly.is_anomaly AS is_anomaly,
    delay_anomaly.upper_bound AS expected_max_delay,
    delay_anomaly.lower_bound AS expected_min_delay,
    -- SLA headroom calculation
    1.0 - (delay_ms / max_allowed_delay_ms) AS delay_headroom,
    -- AI Model Inference for risk classification
    risk_assessment
FROM anomaly_detected,
LATERAL TABLE(ML_PREDICT(
    'sla_risk_model',
    CONCAT(
        'Customer service ', service_id, ' quality report: ',
        'Current delay: ', CAST(delay_ms AS STRING), 'ms (limit: ', CAST(max_allowed_delay_ms AS STRING), 'ms). ',
        'Current speed: ', CAST(speed_mbps AS STRING), 'Mbps (promised: ', CAST(promised_speed_mbps AS STRING), 'Mbps). ',
        'Packet loss: ', CAST(packet_loss_pct AS STRING), '% (limit: ', CAST(max_allowed_loss_pct AS STRING), '%). ',
        'Anomaly detected: ', CAST(delay_anomaly.is_anomaly AS STRING), '. ',
        'Expected delay range: ', CAST(delay_anomaly.lower_bound AS STRING), '-', CAST(delay_anomaly.upper_bound AS STRING), 'ms. ',
        'Classify risk as CRITICAL/HIGH/MEDIUM/LOW and recommend ONE action: REROUTE, SCALE_UP, ALERT_OPS, or MONITOR.'
    )
)) AS prediction(risk_assessment)
WHERE delay_anomaly.is_anomaly = true;
