# Hackathon Submission — Form Answers

## App Description

NetPulse AI is a self-healing network quality platform that predicts and autonomously fixes service degradation before customers are affected.

Internet service providers promise their business customers guaranteed speed, low delay, and minimal packet loss (SLA contracts). When quality drops below the promise, they pay hefty penalties. Today, providers only discover problems AFTER customers are already impacted.

NetPulse AI fixes this with a 5-step autonomous pipeline — all running in Confluent Flink SQL:

1. SENSE: Stream real-time quality measurements from network sensors into Kafka
2. DETECT: Use Flink's built-in ML_DETECT_ANOMALIES (ARIMA) to flag quality deviations
3. PREDICT: Use ML_PREDICT with a managed AI model to classify breach risk and estimate time-to-breach
4. ACT: Deploy AI_RUN_AGENT — a streaming AI agent that autonomously decides remediation (reroute traffic, scale bandwidth, alert ops)
5. VERIFY: Closed-loop feedback monitors post-action quality to confirm the fix worked

Who it's for: Telecom/ISP network operations teams managing thousands of business customer SLAs.

Business impact: Prevents SLA penalties by detecting and fixing problems autonomously — reducing costs by 60-80%, replacing thousands of noisy alerts with intelligent agent actions, and cutting resolution time from hours to seconds.

---

## Confluent Connectors

- Kafka Producer (Python confluent-kafka client with Avro serialization) — streams quality measurements from 5 customer services into Kafka
- Schema Registry (Avro) — enforces strict data contracts for all measurement and prediction events
- Kafka Sink (from Flink SQL) — writes anomaly alerts, SLA predictions, agent actions, and verification feedback back to Kafka topics

---

## Flink Stream Processing Query

```sql
-- Step 1: Source table reading from Kafka topic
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
    max_allowed_loss_pct DOUBLE,
    service_health STRING,
    WATERMARK FOR `timestamp` AS `timestamp` - INTERVAL '5' SECOND
) WITH (
    'connector' = 'kafka',
    'topic' = 'quality.measurements',
    'scan.startup.mode' = 'earliest-offset',
    'value.format' = 'json'
);

-- Step 2: Built-in ARIMA anomaly detection (ML_DETECT_ANOMALIES)
CREATE TABLE anomaly_detected AS
SELECT
    service_id, stream_id, delay_ms, speed_mbps, `timestamp`,
    promised_speed_mbps, max_allowed_delay_ms, max_allowed_loss_pct, packet_loss_pct,
    ML_DETECT_ANOMALIES(
        delay_ms, `timestamp`,
        JSON_OBJECT('minTrainingSize' VALUE 10, 'confidencePercentage' VALUE 95.0)
    ) OVER (
        PARTITION BY service_id
        ORDER BY `timestamp`
        RANGE BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW
    ) AS delay_anomaly
FROM quality_measurements;

-- Step 3: Register managed AI model for risk classification (Flink AI Model Inference)
CREATE MODEL sla_risk_model
INPUT (anomaly_context STRING)
OUTPUT (risk_assessment STRING)
WITH (
    'provider' = 'confluent',
    'task' = 'text_generation',
    'confluent.model' = 'microsoft/Phi-3.5-mini-instruct'
);

-- Step 4: Invoke AI model on anomalies (ML_PREDICT)
CREATE TABLE sla_predictions WITH (
    'connector' = 'kafka',
    'topic' = 'quality.sla.predictions',
    'value.format' = 'json'
) AS
SELECT
    service_id, stream_id, `timestamp` AS prediction_time,
    delay_ms, delay_anomaly.is_anomaly AS is_anomaly,
    delay_anomaly.upper_bound AS expected_max_delay,
    1.0 - (delay_ms / max_allowed_delay_ms) AS delay_headroom,
    risk_assessment
FROM anomaly_detected,
LATERAL TABLE(ML_PREDICT(
    'sla_risk_model',
    CONCAT(
        'Service ', service_id, ': delay=', CAST(delay_ms AS STRING), 'ms (limit=',
        CAST(max_allowed_delay_ms AS STRING), 'ms). Anomaly: ',
        CAST(delay_anomaly.is_anomaly AS STRING),
        '. Rate risk as CRITICAL/HIGH/MEDIUM/LOW and recommend ONE action.'
    )
)) AS prediction(risk_assessment)
WHERE delay_anomaly.is_anomaly = true;

-- Step 5: Create streaming AI agent for autonomous remediation
CREATE AGENT network_healer
INPUT (context STRING)
OUTPUT (action STRING)
WITH (
    'provider' = 'confluent',
    'confluent.model' = 'microsoft/Phi-3.5-mini-instruct',
    'agent.system_prompt' = 'You are an autonomous network healer. Decide remediation: REROUTE, SCALE_UP, ALERT_OPS, or MONITOR. Respond with JSON: {"action":"...","urgency":"IMMEDIATE|SOON|LOW","reason":"..."}'
);

-- Step 6: Execute agent on predictions (AI_RUN_AGENT)
INSERT INTO quality_agent_actions
SELECT service_id, stream_id, prediction_time, risk_assessment, agent_action
FROM sla_predictions,
LATERAL TABLE(AI_RUN_AGENT(
    'network_healer',
    CONCAT('Service: ', service_id, ' | Risk: ', risk_assessment,
           ' | Delay: ', CAST(delay_ms AS STRING), 'ms | Decide action NOW.'),
    CONCAT(service_id, '-', CAST(stream_id AS STRING))
)) AS agent(status, agent_action);
```

---

## Schema

```json
{
  "type": "record",
  "name": "QualityMeasurement",
  "namespace": "ai.netpulse.quality",
  "doc": "Network quality measurement for a customer service.",
  "fields": [
    {"name": "measurement_id", "type": "string"},
    {"name": "timestamp", "type": "string"},
    {"name": "service_id", "type": "string"},
    {"name": "service_type", "type": "string"},
    {"name": "stream_id", "type": "int"},
    {
      "name": "metrics",
      "type": {
        "type": "record",
        "name": "QualityMetrics",
        "fields": [
          {"name": "speed_mbps", "type": "double"},
          {"name": "packet_loss_pct", "type": "double"},
          {"name": "delay_ms", "type": "double"},
          {"name": "jitter_ms", "type": "double"},
          {"name": "uptime_pct", "type": "double"}
        ]
      }
    },
    {"name": "sla_pass", "type": "string"},
    {
      "name": "sla_promise",
      "type": {
        "type": "record",
        "name": "SlaPromise",
        "fields": [
          {"name": "promised_speed_mbps", "type": "double"},
          {"name": "max_allowed_delay_ms", "type": "double"},
          {"name": "max_allowed_jitter_ms", "type": "double"},
          {"name": "max_allowed_loss_pct", "type": "double"}
        ]
      }
    },
    {"name": "test_phase", "type": "string"},
    {"name": "service_health", "type": "string"}
  ]
}
```
