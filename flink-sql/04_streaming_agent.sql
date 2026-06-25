-- =============================================================================
-- NetPulse AI — Streaming AI Agent (Autonomous Remediation)
-- Uses Confluent's AI_RUN_AGENT for autonomous network self-healing
-- This is the "wow factor" differentiator — the network fixes itself
-- =============================================================================

-- Create the autonomous remediation agent.
-- This agent receives SLA predictions and decides what action to take
-- without human intervention.

CREATE AGENT network_healer
INPUT (context STRING)
OUTPUT (action STRING)
WITH (
    'provider' = 'confluent',
    'confluent.model' = 'microsoft/Phi-3.5-mini-instruct',
    'agent.system_prompt' = 'You are NetPulse AI, an autonomous network operations agent. You receive real-time quality alerts about customer services and must decide the best remediation action instantly.

Rules:
- If delay exceeds 80% of SLA limit → REROUTE traffic to backup path
- If speed drops below 90% of promised → SCALE_UP bandwidth temporarily  
- If multiple metrics degrade together → ALERT_OPS for shared infrastructure issue
- If degradation is mild → MONITOR with increased frequency

Always respond with ONLY a JSON object:
{"action": "REROUTE|SCALE_UP|ALERT_OPS|MONITOR", "target": "<service_id>", "urgency": "IMMEDIATE|SOON|LOW", "reason": "<brief explanation>", "estimated_fix_time_sec": <number>}'
);


-- Execute the agent on every SLA prediction that indicates risk.
-- The agent autonomously decides and logs its remediation action.

CREATE TABLE agent_actions WITH (
    'connector' = 'kafka',
    'topic' = 'quality.agent.actions',
    'value.format' = 'json'
) AS
SELECT
    service_id,
    stream_id,
    prediction_time,
    delay_ms,
    delay_headroom,
    risk_assessment,
    agent_action
FROM sla_predictions,
LATERAL TABLE(AI_RUN_AGENT(
    'network_healer',
    CONCAT(
        'ALERT: Service ', service_id, ' needs attention. ',
        'Risk assessment: ', risk_assessment, '. ',
        'Current delay: ', CAST(delay_ms AS STRING), 'ms. ',
        'SLA headroom remaining: ', CAST(CAST(delay_headroom * 100 AS INT) AS STRING), '%. ',
        'Decide the remediation action NOW.'
    ),
    CONCAT(service_id, '-', CAST(stream_id AS STRING), '-', CAST(prediction_time AS STRING))
)) AS agent(status, agent_action);


-- =============================================================================
-- Verification Loop — Check if agent action improved quality
-- =============================================================================

-- After an action is taken, monitor whether quality improved
-- within the next 2 minutes. This closes the feedback loop.

CREATE TABLE agent_verification WITH (
    'connector' = 'kafka',
    'topic' = 'quality.agent.feedback',
    'value.format' = 'json'
) AS
SELECT
    a.service_id,
    a.agent_action AS action_taken,
    a.prediction_time AS action_time,
    m.delay_ms AS post_action_delay,
    m.speed_mbps AS post_action_speed,
    m.max_allowed_delay_ms,
    1.0 - (m.delay_ms / m.max_allowed_delay_ms) AS post_action_headroom,
    CASE
        WHEN (1.0 - (m.delay_ms / m.max_allowed_delay_ms)) > 0.5 THEN 'RESOLVED'
        WHEN (1.0 - (m.delay_ms / m.max_allowed_delay_ms)) > 0.2 THEN 'IMPROVING'
        ELSE 'STILL_DEGRADED'
    END AS verification_status
FROM agent_actions a
JOIN quality_measurements m
    ON a.service_id = m.service_id
    AND m.`timestamp` > a.prediction_time
    AND m.`timestamp` < a.prediction_time + INTERVAL '2' MINUTE;
