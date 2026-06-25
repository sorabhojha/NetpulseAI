# Confluent Cloud Setup — Detailed Step-by-Step Guide

## What We're Building

A real-time data pipeline that:
1. Sends network quality measurements into Kafka topics
2. Processes them with Flink SQL (windowing, anomaly detection)
3. Outputs SLA breach predictions to another Kafka topic
4. Shows up as a visual "Stream Lineage" graph for the submission

---

## STEP 1: Log In to Confluent Cloud

1. Open your browser and go to: **https://confluent.cloud/login**
2. Enter your email and password
3. You should land on the **Home** page or **Environments** page

---

## STEP 2: Create an Environment

1. On the left sidebar, click **Environments**
2. Click the **+ Add cloud environment** button (top right)
3. Enter name: `NetPulse-AI`
4. For Stream Governance package: select **Essentials** (free, includes Schema Registry)
5. Click **Create**
6. Wait ~30 seconds for it to provision

You should now see your environment page with "Schema Registry" and "Flink" listed.

---

## STEP 3: Create a Kafka Cluster

1. Inside your `NetPulse-AI` environment, click **Add cluster**
2. Choose cluster type: **Basic** (free tier, perfect for hackathon)
3. Choose cloud provider: **AWS** (or whichever is available)
4. Choose region: **ap-south-1 (Mumbai)** — closest to Bangalore
5. Click **Continue**
6. Cluster name: `netpulse-cluster`
7. Click **Launch cluster**
8. Wait ~1-2 minutes for the cluster to be ready (status turns green)

---

## STEP 4: Create Kafka Topics

Once your cluster is ready:

1. Click on your cluster name (`netpulse-cluster`) to enter it
2. On the left sidebar, click **Topics**
3. Click **Create topic** button

### Topic 1: quality.measurements
- Topic name: `quality.measurements`
- Number of partitions: `3`
- Click **Create with defaults**

### Topic 2: quality.twamp
- Click **Create topic** again
- Topic name: `quality.twamp`
- Number of partitions: `3`
- Click **Create with defaults**

### Topic 3: quality.connectivity
- Click **Create topic** again
- Topic name: `quality.connectivity`
- Number of partitions: `3`
- Click **Create with defaults**

### Topic 4: quality.anomaly.alerts
- Click **Create topic** again
- Topic name: `quality.anomaly.alerts`
- Number of partitions: `1`
- Click **Create with defaults**

### Topic 5: quality.sla.predictions
- Click **Create topic** again
- Topic name: `quality.sla.predictions`
- Number of partitions: `1`
- Click **Create with defaults**

You should now see all 5 topics listed.

---

## STEP 5: Register a Schema (Schema Registry / Stream Governance)

1. In the Topics list, click on **quality.measurements**
2. Click the **Schema** tab (next to Messages, Configuration, etc.)
3. You'll see "Value" and "Key" — click on **Value**
4. Click **Set a schema**
5. Select format: **Avro**
6. Delete the default content and paste this schema:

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

7. Click **Create**
8. You should see "Schema ID: 1" or similar confirmation

---

## STEP 6: Create API Keys

You need two sets of keys: one for Kafka, one for Schema Registry.

### Kafka API Key:
1. Go to your cluster > left sidebar > **API Keys**
2. Click **Create key**
3. Select **Global access**
4. Click **Next**
5. **IMPORTANT:** Copy and save both the **Key** and **Secret** somewhere safe (you won't see the secret again)
6. Click **Download and continue** (saves a .txt file)

### Schema Registry API Key:
1. Go back to **Environment** level (click "NetPulse-AI" in breadcrumb at top)
2. On the right side, find **Stream Governance API** section
3. Click on the **Credentials** or the endpoint link
4. Click **Add key** or **Create credentials**
5. Copy and save the **Key** and **Secret**

### Get Bootstrap Server URL:
1. Go to your cluster > left sidebar > **Cluster settings** (or **Cluster overview**)
2. Find **Bootstrap server** — it looks like: `pkc-xxxxx.ap-south-1.aws.confluent.cloud:9092`
3. Copy this

### Get Schema Registry URL:
1. Go to Environment level > find Schema Registry section
2. Copy the **Endpoint URL** — it looks like: `https://psrc-xxxxx.ap-south-1.aws.confluent.cloud`

---

## STEP 7: Produce Data (Send Messages to Kafka)

You have two options here:

### Option A: Use Confluent Cloud's built-in producer (fastest, no code)

1. Go to your cluster > **Topics** > click on `quality.measurements`
2. Click the **Messages** tab
3. Click **Produce a new message to this topic**
4. In the Value field, paste this sample JSON:

```json
{
  "measurement_id": "test-001",
  "timestamp": "2026-06-25T09:00:00Z",
  "service_id": "ACME-100M",
  "service_type": "Premium",
  "stream_id": 1,
  "metrics": {
    "speed_mbps": 95.2,
    "packet_loss_pct": 0.01,
    "delay_ms": 2.5,
    "jitter_ms": 0.3,
    "uptime_pct": 99.99
  },
  "sla_pass": "PASS",
  "sla_promise": {
    "promised_speed_mbps": 100.0,
    "max_allowed_delay_ms": 5.0,
    "max_allowed_jitter_ms": 1.0,
    "max_allowed_loss_pct": 0.1
  },
  "test_phase": "PERFORMANCE",
  "service_health": "NORMAL"
}
```

5. Click **Produce**
6. Repeat 5-10 times with slightly different values (change speed, delay, etc.)
7. For a degrading scenario, produce messages with higher delay values:

```json
{
  "measurement_id": "test-002",
  "timestamp": "2026-06-25T09:01:00Z",
  "service_id": "ACME-100M",
  "service_type": "Premium",
  "stream_id": 1,
  "metrics": {
    "speed_mbps": 72.1,
    "packet_loss_pct": 0.5,
    "delay_ms": 4.2,
    "jitter_ms": 0.8,
    "uptime_pct": 99.5
  },
  "sla_pass": "FAIL",
  "sla_promise": {
    "promised_speed_mbps": 100.0,
    "max_allowed_delay_ms": 5.0,
    "max_allowed_jitter_ms": 1.0,
    "max_allowed_loss_pct": 0.1
  },
  "test_phase": "PERFORMANCE",
  "service_health": "DEGRADING"
}
```

### Option B: Use Python script from your laptop

Open a terminal on your laptop and run:

```bash
cd hackathon-netpulse-ai

# Set these with YOUR values from Step 6
export CONFLUENT_BOOTSTRAP_SERVERS="pkc-xxxxx.ap-south-1.aws.confluent.cloud:9092"
export CONFLUENT_API_KEY="XXXXXXXXXX"
export CONFLUENT_API_SECRET="YYYYYYYYYYYYYYYYYYYY"
export SCHEMA_REGISTRY_URL="https://psrc-xxxxx.ap-south-1.aws.confluent.cloud"
export SCHEMA_REGISTRY_API_KEY="AAAAAAAAAA"
export SCHEMA_REGISTRY_API_SECRET="BBBBBBBBBBBBBBBBBBBB"

# Install the Kafka Python library
pip install confluent-kafka[avro]

# Run the simulator
python src/oam_simulator.py --cloud
```

Let it run for 2-3 minutes.

---

## STEP 8: Set Up Flink SQL (Stream Processing)

### 8a: Create a Flink Compute Pool

1. Go to **Environment** level (click "NetPulse-AI" in breadcrumb)
2. On the left sidebar, click **Flink** (or **Stream Processing**)
3. If you see "Create compute pool" — click it
   - Name: `netpulse-flink`
   - Cloud provider: same as your cluster (AWS)
   - Region: same as your cluster (ap-south-1)
   - Max CFUs: `4` (smallest, cheapest)
4. Click **Create**
5. Wait 1-2 minutes for status to become "Running"

### 8b: Open Flink SQL Workspace

1. Once the compute pool is running, click **Open SQL workspace**
2. You'll see a SQL editor (like a database query tool)
3. Make sure the correct environment and compute pool are selected in the dropdowns at the top

### 8c: Run Query 1 — Create Source Table

Paste this into the SQL editor and click **Run**:

```sql
CREATE TABLE quality_measurements (
    measurement_id STRING,
    `timestamp` STRING,
    service_id STRING,
    service_type STRING,
    stream_id INT,
    speed_mbps DOUBLE,
    packet_loss_pct DOUBLE,
    delay_ms DOUBLE,
    jitter_ms DOUBLE,
    uptime_pct DOUBLE,
    sla_pass STRING,
    promised_speed_mbps DOUBLE,
    max_allowed_delay_ms DOUBLE,
    max_allowed_jitter_ms DOUBLE,
    max_allowed_loss_pct DOUBLE,
    test_phase STRING,
    service_health STRING
) WITH (
    'connector' = 'kafka',
    'topic' = 'quality.measurements',
    'scan.startup.mode' = 'earliest-offset',
    'value.format' = 'json'
);
```

**Expected result:** "Table created successfully" or similar.

**If you get an error** about connector/format, try changing `'value.format' = 'json'` — Confluent Cloud Flink auto-detects topics in the same environment so you might just need:

```sql
CREATE TABLE quality_measurements (
    measurement_id STRING,
    `timestamp` STRING,
    service_id STRING,
    service_type STRING,
    stream_id INT,
    speed_mbps DOUBLE,
    packet_loss_pct DOUBLE,
    delay_ms DOUBLE,
    jitter_ms DOUBLE,
    uptime_pct DOUBLE,
    sla_pass STRING,
    promised_speed_mbps DOUBLE,
    max_allowed_delay_ms DOUBLE,
    max_allowed_jitter_ms DOUBLE,
    max_allowed_loss_pct DOUBLE,
    test_phase STRING,
    service_health STRING
);
```

(Confluent Cloud may auto-map to the Kafka topic with the same name.)

### 8d: Verify Data is Flowing

Run a quick SELECT to confirm data:

```sql
SELECT * FROM quality_measurements LIMIT 5;
```

You should see rows. If empty, go back to Step 7 and produce more messages.

### 8e: Run Query 2 — 1-Minute Aggregation

```sql
CREATE TABLE quality_1min_summary AS
SELECT
    service_id,
    service_type,
    stream_id,
    COUNT(*) AS sample_count,
    AVG(delay_ms) AS avg_delay_ms,
    MAX(delay_ms) AS max_delay_ms,
    AVG(speed_mbps) AS avg_speed_mbps,
    MIN(speed_mbps) AS min_speed_mbps,
    AVG(packet_loss_pct) AS avg_packet_loss_pct,
    1.0 - (AVG(delay_ms) / AVG(max_allowed_delay_ms)) AS delay_headroom,
    1.0 - (AVG(packet_loss_pct) / AVG(max_allowed_loss_pct)) AS loss_headroom,
    CAST(SUM(CASE WHEN sla_pass = 'FAIL' THEN 1 ELSE 0 END) AS DOUBLE) / COUNT(*) AS fail_ratio
FROM quality_measurements
GROUP BY service_id, service_type, stream_id;
```

**Expected result:** "Statement submitted successfully" — it creates a running Flink job.

### 8f: Run Query 3 — SLA Prediction Output

```sql
CREATE TABLE sla_breach_predictions WITH (
    'connector' = 'kafka',
    'topic' = 'quality.sla.predictions',
    'value.format' = 'json'
) AS
SELECT
    service_id,
    stream_id,
    avg_delay_ms,
    delay_headroom AS quality_headroom,
    fail_ratio,
    CASE
        WHEN delay_headroom <= 0 THEN 'BREACHED'
        WHEN delay_headroom < 0.2 THEN 'CRITICAL'
        WHEN delay_headroom < 0.4 THEN 'HIGH_RISK'
        WHEN delay_headroom < 0.6 THEN 'MEDIUM_RISK'
        ELSE 'NORMAL'
    END AS risk_level,
    CASE
        WHEN delay_headroom <= 0 THEN 'ESCALATE_NOW'
        WHEN delay_headroom < 0.2 THEN 'REROUTE_TRAFFIC'
        WHEN delay_headroom < 0.4 THEN 'ALERT_OPERATIONS'
        ELSE 'MONITOR'
    END AS recommended_action
FROM quality_1min_summary;
```

**Expected result:** Another running Flink job that writes predictions to `quality.sla.predictions`.

### 8g: Verify Predictions are Being Written

1. Go to **Topics** > `quality.sla.predictions` > **Messages** tab
2. You should see JSON messages appearing with risk_level and recommended_action

---

## STEP 9: Capture Stream Lineage Screenshot

1. Go to **Environment** level (click "NetPulse-AI" breadcrumb)
2. On the left sidebar, click **Stream Lineage**
3. Wait 1-2 minutes if it's empty (takes time to discover connections)
4. You should see a flow diagram like:

```
[quality.measurements] ---> [quality_1min_summary] ---> [sla_breach_predictions] ---> [quality.sla.predictions]
```

5. **Take a full-page screenshot** (Windows: Win+Shift+S, or use Snipping Tool)
6. Save it — this goes in the submission form

---

## STEP 10: Take App Demo Screenshot

1. Open `demo.html` in Chrome/Edge on your laptop
2. Wait 10 seconds for the simulation to start and gauges to fill
3. Take a screenshot when you see:
   - Risk gauges showing percentages
   - Latency chart with colored lines
   - At least one alert in the feed
4. Save it — this also goes in the submission form

---

## Troubleshooting

### "Table already exists" error in Flink SQL
- Run `DROP TABLE <table_name>;` first, then re-create

### "No data" in SELECT query
- Make sure you produced messages in Step 7
- Check the topic name matches exactly (case-sensitive)

### Stream Lineage shows nothing
- Wait 2-3 minutes after Flink jobs start
- Make sure at least one Flink job is in "Running" state
- Try refreshing the page

### Flink SQL syntax error
- Confluent Cloud Flink may use slightly different syntax
- Try removing the `WITH (...)` clause from CREATE TABLE AS queries
- Check if `TUMBLE` needs the new syntax: `TUMBLE(TABLE t, DESCRIPTOR(ts), INTERVAL '1' MINUTE)`

### Compute pool won't create
- Check you have billing set up (even free tier needs payment method on file)
- Try a different region if your current one has no capacity

---

## Quick Reference — All Your Credentials in One Place

Fill these in as you create them:

```
Bootstrap Server: ________________________________
Kafka API Key:    ________________________________
Kafka API Secret: ________________________________
Schema Reg URL:   ________________________________
SR API Key:       ________________________________
SR API Secret:    ________________________________
```

---

## Done!

Once you have both screenshots (Stream Lineage + App), you have everything needed for the submission form.
