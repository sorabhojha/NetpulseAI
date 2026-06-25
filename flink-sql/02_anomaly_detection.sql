-- =============================================================================
-- NetPulse AI — Native Anomaly Detection
-- Uses Confluent's built-in ML_DETECT_ANOMALIES (ARIMA-based)
-- Replaces custom Z-score logic with production-grade native ML
-- =============================================================================

-- Detect anomalies in network delay using built-in ARIMA model.
-- The function learns "normal" patterns from historical data and flags
-- data points that fall outside the expected confidence interval.

CREATE TABLE anomaly_detected AS
SELECT
    service_id,
    service_type,
    stream_id,
    delay_ms,
    speed_mbps,
    packet_loss_pct,
    jitter_ms,
    sla_pass,
    promised_speed_mbps,
    max_allowed_delay_ms,
    max_allowed_loss_pct,
    `timestamp`,
    -- Built-in ARIMA anomaly detection on delay
    ML_DETECT_ANOMALIES(
        delay_ms,
        `timestamp`,
        JSON_OBJECT(
            'minTrainingSize' VALUE 10,
            'maxTrainingSize' VALUE 100,
            'confidencePercentage' VALUE 95.0,
            'enableStl' VALUE FALSE
        )
    ) OVER (
        PARTITION BY service_id
        ORDER BY `timestamp`
        RANGE BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW
    ) AS delay_anomaly
FROM quality_measurements;


-- Additionally detect multivariate anomalies across delay + speed + loss
-- using Median Absolute Deviation (robust to outliers)

CREATE TABLE multi_anomaly_detected AS
SELECT
    service_id,
    stream_id,
    `timestamp`,
    delay_ms,
    speed_mbps,
    packet_loss_pct,
    ML_DETECT_ANOMALIES_ROBUST(
        ROW(delay_ms, speed_mbps, packet_loss_pct),
        `timestamp`,
        JSON_OBJECT(
            'window' VALUE 60,
            'threshold' VALUE 3.0,
            'imputeOutliers' VALUE TRUE
        )
    ) OVER (
        PARTITION BY service_id
        ORDER BY `timestamp`
        RANGE BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW
    ) AS multi_anomaly
FROM quality_measurements;
