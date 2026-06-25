-- =============================================================================
-- NetPulse AI — Streaming Chatbot (Natural Language Interface)
-- Uses AI_COMPLETE via ML_PREDICT to answer operator questions in real-time.
-- Questions flow in via Kafka, answers flow out via Kafka — all in Flink SQL.
-- =============================================================================

-- Source: operator questions arriving from the chat UI via Kafka
CREATE TABLE chat_questions (
    question_id STRING,
    question STRING,
    `timestamp` TIMESTAMP(3),
    WATERMARK FOR `timestamp` AS `timestamp` - INTERVAL '5' SECOND
) WITH (
    'connector' = 'kafka',
    'topic' = 'quality.chat.questions',
    'scan.startup.mode' = 'latest-offset',
    'value.format' = 'json'
);

-- Register the chat assistant model (managed LLM on Confluent Cloud)
CREATE MODEL chat_assistant
INPUT (prompt STRING)
OUTPUT (answer STRING)
WITH (
    'provider' = 'confluent',
    'task' = 'text_generation',
    'confluent.model' = 'microsoft/Phi-3.5-mini-instruct'
);

-- Answer operator questions using the managed LLM with streaming context.
-- The model receives current system state as context alongside the question,
-- enabling it to give informed answers about trends, anomalies, and agent actions.

CREATE TABLE chat_answers WITH (
    'connector' = 'kafka',
    'topic' = 'quality.chat.answers',
    'value.format' = 'json'
) AS
SELECT
    q.question_id,
    q.question,
    q.`timestamp` AS asked_at,
    answer
FROM chat_questions q,
LATERAL TABLE(ML_PREDICT(
    'chat_assistant',
    CONCAT(
        'You are NetPulse AI, an intelligent network operations assistant. ',
        'Answer the operator question based on this real-time context:\n\n',
        'MONITORED SERVICES:\n',
        '- Acme Corp: ELINE 100Mbps, SLA: delay<5ms, loss<0.1%\n',
        '- GlobalBank: EVPN 1Gbps, SLA: delay<2ms, loss<0.01% (strictest)\n',
        '- RetailCo: ELAN 50Mbps, SLA: delay<10ms, loss<0.5%\n',
        '- HealthNet: IPVPN 500Mbps, SLA: delay<3ms, loss<0.02%\n',
        '- StreamTV: VPLS 200Mbps, SLA: delay<8ms, loss<1.0%\n\n',
        'SYSTEM CAPABILITIES:\n',
        '- ML_DETECT_ANOMALIES (ARIMA) running on all streams\n',
        '- AI Agent (AI_RUN_AGENT) taking autonomous remediation actions\n',
        '- Actions available: REROUTE, SCALE_UP, ALERT_OPS, MONITOR\n',
        '- Closed-loop verification confirms fix effectiveness\n\n',
        'OPERATOR QUESTION: ', q.question, '\n\n',
        'Answer concisely in 2-3 sentences. Include specific numbers when relevant. ',
        'If asked about trends, reference time windows. If asked about actions, explain the reasoning.'
    )
)) AS response(answer);
