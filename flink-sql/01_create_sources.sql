-- =============================================================================
-- NetPulse AI — Source Table (Confluent Cloud Native)
-- Creates Kafka-backed source table for quality measurements
-- =============================================================================

CREATE TABLE quality_measurements (
    measurement_id STRING,
    `timestamp` TIMESTAMP(3),
    service_id STRING,
    service_type STRING,
    stream_id INT,
    speed_mbps DOUBLE,
    packet_loss_pct DOUBLE,
    delay_ms DOUBLE,
    jitter_ms DOUBLE,
    sla_pass STRING,
    promised_speed_mbps DOUBLE,
    max_allowed_delay_ms DOUBLE,
    max_allowed_jitter_ms DOUBLE,
    max_allowed_loss_pct DOUBLE,
    service_health STRING,
    WATERMARK FOR `timestamp` AS `timestamp` - INTERVAL '5' SECOND
) WITH (
    'connector' = 'kafka',
    'topic' = 'quality.measurements',
    'scan.startup.mode' = 'earliest-offset',
    'value.format' = 'json'
);
